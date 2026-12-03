//! Changes a table has accepted that DynamoDB would still be applying.
//!
//! DynamoDB answers some control-plane requests before the work is done. A new
//! table reports `CREATING` and can't be used until it is `ACTIVE`, a deleted
//! one lingers as `DELETING`, and an index added through `UpdateTable` reports
//! `CREATING` and holds its table at `UPDATING` while it is built. Dynoxide
//! does the work inside the request, so by default every one of these is
//! finished before the request returns: nothing is refused, delayed or
//! reported as in progress, which is what local test code that creates a table
//! and uses it at once wants.
//!
//! With strict timing switched on ([`Database::with_strict_timing`](crate::Database::with_strict_timing))
//! this module holds each such change as pending instead, so code that uses a
//! table or an index before it is ready fails here as it would against
//! DynamoDB. With it off nothing is ever armed, every reading below comes back
//! empty, and each handler gives the answer it gives when nothing is pending.
//!
//! A change is held as pending until whichever of these comes first:
//!
//! - its table has been described a set number of times: twice for a new
//!   table, a deleted table and an index build, once for a change of
//!   provisioned throughput. A `DescribeStream` of a new table's stream
//!   counts as a describe of the table;
//! - [`OTHER_REQUESTS`] other requests about the table have arrived, whether
//!   they were refused for the change or not;
//! - a request has been answered as though the change were over: for a new
//!   table, a request served as it would be on an active one (a tag, time to
//!   live or stream read request); for a deleted table, any request answered
//!   as though the table is not there (everything but `DescribeTable` and
//!   `DeleteTable`, including a `ListStreams` that names it, and a
//!   `ListTables` that leaves it out).
//!
//! The request that uses up the last count is answered as though the change
//! were finished, and so is everything after it, so answers never go
//! backwards. A new table or index is seen `CREATING` by the first describe
//! after it, as it is on DynamoDB, and `ACTIVE` by the second, so an SDK
//! waiter returns on its second poll. A client that waits by sending the
//! refused request again, or by polling the table's stream, gets through in
//! the end as it would on DynamoDB, and nothing waits on a clock.
//! [`vector_lifecycle`](super::vector_lifecycle) times its window instead,
//! because DynamoDB's answers during a vector index's creation are captured
//! phase by phase.
//!
//! A request counts once against a table however many of its items name it,
//! and the request that arms a change does not count against it.
//!
//! A change belongs to the table it was armed on, known by its table id, and
//! an index build to the index's key schema, key attribute types and
//! projection as well as its name. Another engine on the same file can delete the table and make a new
//! one of the same name, or replace the index. When a request finds a table
//! that isn't the one a change was armed on, the change is dropped, and a
//! deleted name is let go once a lookup finds a table under it. Switching
//! strict timing off makes every reading come back empty at once, and an arm
//! that was waiting on the lock checks the setting again before it holds
//! anything.
//!
//! An index build and a vector index's creation are held apart. A vector
//! index can be created or deleted while a global secondary index is being
//! built, and the reverse, which DynamoDB was not asked about. Either holds a
//! DeleteTable off.
//!
//! The registry only decides what is reported and what is refused. The data is
//! already in its final state when a change is armed, so settling one is a
//! decrement and nothing else, and a restart, which loses the registry,
//! settles everything.
//!
//! Handlers reach the registry of the engine they are running for through
//! [`scope`], which each route into the engine sets around a request. A
//! handler run outside one sees nothing pending and arms nothing, so its
//! changes are finished at once.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use super::TableDescription;
use crate::storage::TableMetadata;
use crate::types::{AttributeDefinition, GlobalSecondaryIndex};

/// How many describes of its table an index added through `UpdateTable` stays
/// pending for. Two, because DynamoDB shows the index `CREATING` to a describe
/// sent straight after the request (eu-west-2, 29 November 2026): the first
/// describe here sees it so, and the second ends the build.
pub(crate) const INDEX_BUILD_DESCRIBES: u32 = 2;

/// How many describes of a table a change to its provisioned throughput stays
/// pending for.
pub(crate) const THROUGHPUT_CHANGE_DESCRIBES: u32 = 1;

/// How many describes a new table stays `CREATING` for. Two, as for an index:
/// the first describe after `CreateTable` sees it `CREATING`, which is what a
/// client checks before it asks anything of a table in that state, and the
/// second sees it `ACTIVE`.
pub(crate) const TABLE_CREATION_DESCRIBES: u32 = 2;

/// How many describes a deleted table's name is held for. The first reports
/// the table `DELETING` and the second no longer finds it. One would not do:
/// DynamoDB was seen to report `DELETING` and then refuse a second
/// `DeleteTable` (eu-west-2, 29 November 2026), so the state has to outlast
/// the describe that reads it.
pub(crate) const TABLE_DELETION_DESCRIBES: u32 = 2;

/// How many requests about a table, other than the describes counted above,
/// a change stays pending for. The seven before the last see the change in
/// progress and the last finds it finished. DynamoDB was seen answering four
/// requests about an index build straight after it was asked for, before any
/// describe: a Query and a Scan of the index, the same index asked for again,
/// and a write of a key of the wrong type (eu-west-2, 29 November 2026).
/// Seven leaves room over that, and a client that retries a refused request
/// still gets through after a few tries.
pub(crate) const OTHER_REQUESTS: u32 = 8;

/// What a pending change is being made to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Subject {
    /// The table itself: a change to its provisioned throughput.
    Table,
    /// The table itself, still being created.
    Creation,
    /// One of the table's global secondary indexes, by name.
    Index(String),
}

/// How much longer one pending change lasts. Neither count is ever stored at
/// zero: the change is forgotten when either runs out.
#[derive(Debug, Clone, Copy)]
struct Left {
    describes: u32,
    requests: u32,
}

/// What is pending on one table.
#[derive(Default)]
struct OnTable {
    subjects: HashMap<Subject, Left>,
    /// The id of the table the changes were made to. Another engine on the
    /// same file can delete the table and make a new one of the same name,
    /// which has an id of its own, and nothing pending here applies to it.
    table_id: Option<String>,
    /// For each index being built, its key schema, key attribute types and
    /// projection as they were when it was armed. Another engine can drop the
    /// index and add one of the same name, and an index that differs from
    /// these is not the one being built. An index given back exactly the same
    /// key schema, types and projection can't be told apart.
    index_shapes: HashMap<String, Option<String>>,
    /// What a table being created is being restored from (the backup's ARN,
    /// or the source table's), when the table is a restore's. Read only
    /// while the creation is pending.
    restored_from: Option<String>,
    /// The last request counted against the table, so a request that names
    /// it more than once counts once.
    last_request: u64,
}

/// The key schema, the declared type of each key attribute and the
/// projection of one global secondary index, as stored, or `None` when the
/// table doesn't define it.
fn index_shape(meta: &TableMetadata, index_name: &str) -> Option<String> {
    let gsis: Vec<GlobalSecondaryIndex> = meta
        .gsi_definitions
        .as_deref()
        .and_then(|json| serde_json::from_str(json).ok())
        .unwrap_or_default();
    let gsi = gsis.into_iter().find(|gsi| gsi.index_name == index_name)?;
    let defined: Vec<AttributeDefinition> =
        serde_json::from_str(&meta.attribute_definitions).unwrap_or_default();
    let key_types: Vec<_> = gsi
        .key_schema
        .iter()
        .map(|key| {
            defined
                .iter()
                .find(|d| d.attribute_name == key.attribute_name)
                .map(|d| &d.attribute_type)
        })
        .collect();
    serde_json::to_string(&(&gsi.key_schema, key_types, &gsi.projection)).ok()
}

/// Bring what is held in step with a table that has just been looked up.
///
/// The table is there, so a deleted table of its name is no longer held.
/// Entries armed for another table of the name, or for another index of an
/// index's name, are made by this engine for something that has gone, and
/// are dropped.
fn settle_for(held: &mut Held, meta: &TableMetadata) {
    held.deleted.remove(&meta.table_name);
    let Some(table) = held.entries.get_mut(&meta.table_name) else {
        return;
    };
    if table.table_id != meta.table_id {
        held.entries.remove(&meta.table_name);
        return;
    }
    if table.index_shapes.is_empty() {
        return;
    }
    let shapes = &table.index_shapes;
    table.subjects.retain(|subject, _| match subject {
        Subject::Index(name) => shapes.get(name).cloned().flatten() == index_shape(meta, name),
        _ => true,
    });
}

/// Table name to what is pending on it.
type Entries = HashMap<String, OnTable>;

/// A table that has been deleted and whose name is still held.
struct Deleted {
    /// What `DeleteTable` answered, which is what a describe of the table
    /// reports until the name is let go. The table and its data are gone.
    description: TableDescription,
    describes_left: u32,
    /// How many more `DeleteTable` requests the name is held for. Every other
    /// request answers as though the table is not there, and lets it go.
    deletes_left: u32,
}

/// What a request about a table is, for counting it against what is pending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Request {
    /// A request a change can refuse or answer differently (an item
    /// operation, `UpdateTable`, `DeleteTable`), or a `ListStreams` naming
    /// the table.
    Other,
    /// A `DescribeStream` of the table's stream: a describe for a new table,
    /// and another request for everything else.
    StreamDescribe,
    /// A request served as it would be on an active table whatever is
    /// pending, so a new table has been served as ready.
    Served,
}

/// Everything held for one engine, under one lock.
#[derive(Default)]
struct Held {
    entries: Entries,
    /// Deleted tables by name. A count is never stored at zero.
    deleted: HashMap<String, Deleted>,
}

/// The pending changes of one engine instance.
///
/// Held on [`Database`](crate::Database) and shared by every clone of it, so
/// the wire, MCP and wasm surfaces of one engine agree. Session scoped: it
/// does not survive a restart, and a second `Database` opened on the same
/// file has a registry of its own with nothing in it.
#[derive(Default)]
pub struct PendingChanges {
    held: Mutex<Held>,
    /// How many entries and deleted tables there are, kept beside the maps so
    /// a write, which asks on every item, can tell that nothing is pending
    /// without taking the lock.
    armed: AtomicUsize,
    /// Whether strict timing is on. Off, nothing is armed and nothing is held.
    strict: AtomicBool,
    /// The last request number handed out by [`scope`] or [`scope_async`].
    requests: AtomicU64,
}

impl PendingChanges {
    /// An engine instance with nothing pending and strict timing off.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether strict timing is on for this engine.
    pub(crate) fn strict_timing(&self) -> bool {
        self.strict.load(Ordering::Acquire)
    }

    /// Switch strict timing on or off. Switching it off settles everything
    /// that was pending, so nothing armed earlier can affect a later answer.
    pub(crate) fn set_strict_timing(&self, on: bool) {
        self.strict.store(on, Ordering::Release);
        if !on {
            self.forget_everything();
        }
    }

    /// Run `change` on what is held and bring the count back in step.
    ///
    /// A poisoned lock is recovered rather than propagated: the maps hold only
    /// names, counts and a description, so nothing under the lock can leave
    /// them inconsistent.
    fn change_held<T>(&self, change: impl FnOnce(&mut Held) -> T) -> T {
        let mut held = self.held.lock().unwrap_or_else(|e| e.into_inner());
        let result = change(&mut held);
        held.entries.retain(|_, table| {
            let subjects = &table.subjects;
            table
                .index_shapes
                .retain(|name, _| subjects.contains_key(&Subject::Index(name.clone())));
            !table.subjects.is_empty()
        });
        self.armed.store(
            held.entries
                .values()
                .map(|table| table.subjects.len())
                .sum::<usize>()
                + held.deleted.len(),
            Ordering::Release,
        );
        result
    }

    /// Run `change` on the entries and bring the count back in step.
    fn change<T>(&self, change: impl FnOnce(&mut Entries) -> T) -> T {
        self.change_held(|held| change(&mut held.entries))
    }

    /// Whether nothing held can affect an answer: nothing is armed, or strict
    /// timing is off. A request that read the setting as on just before
    /// another clone switched it off can still arm something after the switch
    /// cleared everything, and with the setting off that is never read.
    fn nothing_armed(&self) -> bool {
        !self.strict_timing() || self.armed.load(Ordering::Acquire) == 0
    }

    fn forget_everything(&self) {
        self.change_held(|held| {
            held.entries.clear();
            held.deleted.clear();
        });
    }

    /// A number for a request that has not had one, never zero.
    fn next_request(&self) -> u64 {
        self.requests.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Hold a change to `subject` pending until the table `meta` describes has
    /// been described `describes` times, or has been asked about
    /// [`OTHER_REQUESTS`] times by other requests. `request` is the one arming
    /// it, which does not count against it. Arming a subject again restarts
    /// its counts. A deleted table of the same name is let go. Does nothing
    /// unless strict timing is on, which is asked under the lock, so nothing
    /// is armed after a switch to off has cleared what was held.
    pub(crate) fn arm(&self, meta: &TableMetadata, subject: Subject, describes: u32, request: u64) {
        self.change_held(|held| {
            if !self.strict_timing() {
                return;
            }
            settle_for(held, meta);
            let table = held.entries.entry(meta.table_name.clone()).or_default();
            table.table_id = meta.table_id.clone();
            if let Subject::Index(name) = &subject {
                table
                    .index_shapes
                    .insert(name.clone(), index_shape(meta, name));
            }
            if subject == Subject::Creation {
                table.restored_from = None;
            }
            if describes == 0 {
                table.subjects.remove(&subject);
            } else {
                table.subjects.insert(
                    subject,
                    Left {
                        describes,
                        requests: OTHER_REQUESTS,
                    },
                );
            }
            table.last_request = request;
        });
    }

    /// Mark the creation armed on `table_name` as a restore from `source`.
    fn mark_restore(&self, table_name: &str, source: &str) {
        self.change(|entries| {
            if let Some(table) = entries.get_mut(table_name)
                && table.subjects.contains_key(&Subject::Creation)
            {
                table.restored_from = Some(source.to_string());
            }
        });
    }

    /// The table still being restored from `source`, if one is.
    fn restoring_from(&self, source: &str) -> Option<String> {
        if self.nothing_armed() {
            return None;
        }
        let held = self.held.lock().unwrap_or_else(|e| e.into_inner());
        held.entries
            .iter()
            .find(|(_, table)| {
                table.subjects.contains_key(&Subject::Creation)
                    && table.restored_from.as_deref() == Some(source)
            })
            .map(|(name, _)| name.clone())
    }

    /// Forget one pending change, for the request that undoes it.
    pub(crate) fn forget(&self, table_name: &str, subject: &Subject) {
        if self.nothing_armed() {
            return;
        }
        self.change(|entries| {
            if let Some(table) = entries.get_mut(table_name) {
                table.subjects.remove(subject);
            }
        });
    }

    /// Forget everything pending on a table, for the path that drops it.
    pub(crate) fn forget_table(&self, table_name: &str) {
        if self.nothing_armed() {
            return;
        }
        self.change(|entries| {
            entries.remove(table_name);
        });
    }

    /// Forget everything, for a restore that replaces the tables the changes
    /// were made to.
    #[cfg(any(feature = "native-sqlite", feature = "_has-encryption", test))]
    pub(crate) fn forget_all(&self) {
        self.forget_everything();
    }

    /// Hold the name of a table that has just been deleted, with what
    /// `DeleteTable` answered, until it has been described
    /// [`TABLE_DELETION_DESCRIBES`] times or deleted again
    /// [`OTHER_REQUESTS`] times, or until any other request about it. Does
    /// nothing unless strict timing is on, which is asked under the lock.
    pub(crate) fn hold_deleted(&self, table_name: &str, description: TableDescription) {
        self.change_held(|held| {
            if !self.strict_timing() {
                return;
            }
            held.deleted.insert(
                table_name.to_string(),
                Deleted {
                    description,
                    describes_left: TABLE_DELETION_DESCRIBES,
                    deletes_left: OTHER_REQUESTS,
                },
            );
        });
    }

    /// Let every deleted table's name go, for a `ListTables` that has just
    /// left them all out.
    pub(crate) fn release_all_deleted(&self) {
        if self.nothing_armed() {
            return;
        }
        self.change_held(|held| held.deleted.clear());
    }

    /// Whether nothing at all is held, whatever the setting.
    #[cfg(test)]
    pub(crate) fn holds_nothing(&self) -> bool {
        self.armed.load(Ordering::Acquire) == 0
    }

    /// Whether this table has been deleted and its name is still held,
    /// without counting anything against it.
    fn is_deleting(&self, table_name: &str) -> bool {
        if self.nothing_armed() {
            return false;
        }
        self.change_held(|held| held.deleted.contains_key(table_name))
    }

    /// Count one `DeleteTable` against a deleted table, and return whether
    /// the name is still held, so this delete is refused as one of a table
    /// being deleted. The last delete the name is held for lets it go and
    /// finds no table.
    pub(crate) fn count_delete_of_deleted(&self, table_name: &str) -> bool {
        if self.nothing_armed() {
            return false;
        }
        self.change_held(|held| {
            let Some(deleted) = held.deleted.get_mut(table_name) else {
                return false;
            };
            deleted.deletes_left -= 1;
            if deleted.deletes_left == 0 {
                held.deleted.remove(table_name);
                return false;
            }
            true
        })
    }

    /// Count one describe against a deleted table, and return what it reports:
    /// the table as `DeleteTable` answered it, or nothing once this describe
    /// was the last the name is held for.
    pub(crate) fn count_describe_of_deleted(&self, table_name: &str) -> Option<TableDescription> {
        if self.nothing_armed() {
            return None;
        }
        self.change_held(|held| {
            let deleted = held.deleted.get_mut(table_name)?;
            deleted.describes_left -= 1;
            if deleted.describes_left == 0 {
                held.deleted.remove(table_name);
                return None;
            }
            Some(deleted.description.clone())
        })
    }

    /// What is pending on the table `meta` describes, without counting
    /// anything against it.
    pub(crate) fn on_table(&self, meta: &TableMetadata) -> PendingOn {
        if self.nothing_armed() {
            return PendingOn::default();
        }
        self.change_held(|held| {
            settle_for(held, meta);
            held.entries.get(&meta.table_name).map(PendingOn::of)
        })
        .unwrap_or_default()
    }

    /// Count one describe of the table `meta` describes against everything
    /// pending on it, and return what is still pending afterwards. A change
    /// this describe was the last for is not in the answer: the describe
    /// reports it finished.
    pub(crate) fn count_describe(&self, meta: &TableMetadata) -> PendingOn {
        if self.nothing_armed() {
            return PendingOn::default();
        }
        self.change_held(|held| {
            settle_for(held, meta);
            let table = held.entries.get_mut(&meta.table_name)?;
            table.subjects.retain(|_, left| {
                left.describes -= 1;
                left.describes > 0
            });
            Some(PendingOn::of(table))
        })
        .unwrap_or_default()
    }

    /// Count `request`, a request about `table_name` that is not a
    /// `DescribeTable` and, for a deleted table, not a `DeleteTable`, and
    /// return what is still pending afterwards.
    ///
    /// `found` is the table the request looked up, when it found one. A
    /// deleted table's name is let go either way: the request finds another
    /// table or none, and after that nothing reports the deleted one. A
    /// request already counted against this table is not counted again, so
    /// one that names the table for each of its items counts once. Request
    /// `0` stands for one outside any scope and is always counted.
    pub(crate) fn count_request(
        &self,
        table_name: &str,
        found: Option<&TableMetadata>,
        request: u64,
        kind: Request,
    ) -> PendingOn {
        if self.nothing_armed() {
            return PendingOn::default();
        }
        self.change_held(|held| {
            if let Some(meta) = found {
                settle_for(held, meta);
            }
            held.deleted.remove(table_name);
            let table = held.entries.get_mut(table_name)?;
            let counted = request != 0 && table.last_request == request;
            table.last_request = request;
            table.subjects.retain(|subject, left| {
                let creation = *subject == Subject::Creation;
                if creation && kind == Request::Served {
                    return false;
                }
                if counted {
                    return true;
                }
                let count = if creation && kind == Request::StreamDescribe {
                    &mut left.describes
                } else {
                    &mut left.requests
                };
                *count -= 1;
                *count > 0
            });
            Some(PendingOn::of(table))
        })
        .unwrap_or_default()
    }
}

/// What is pending on one table, as read at one moment.
///
/// Taken as an input by [`build_table_description`](super::build_table_description)
/// beside the vector index phases, so the status of a table and of each of its
/// indexes is derived in one place from one reading of each.
#[derive(Debug, Clone, Default)]
pub(crate) struct PendingOn {
    table: bool,
    creating: bool,
    indexes: HashSet<String>,
    restored_from: Option<String>,
}

impl PendingOn {
    fn of(table: &OnTable) -> Self {
        let mut pending = Self::default();
        for subject in table.subjects.keys() {
            match subject {
                Subject::Table => pending.table = true,
                Subject::Creation => pending.creating = true,
                Subject::Index(name) => {
                    pending.indexes.insert(name.clone());
                }
            }
        }
        if pending.creating {
            pending.restored_from = table.restored_from.clone();
        }
        pending
    }

    /// Whether a change to the table itself is pending.
    pub(crate) fn table(&self) -> bool {
        self.table
    }

    /// Whether the table itself is still being created.
    pub(crate) fn creating(&self) -> bool {
        self.creating
    }

    /// What the table is being restored from, while it is still being
    /// created by a restore.
    pub(crate) fn restoring_from(&self) -> Option<&str> {
        self.restored_from.as_deref()
    }

    /// Whether the index of this name is still being created.
    ///
    /// Ask only about an index the table defines. An entry can outlive its
    /// index if the index was dropped by something that doesn't come through
    /// here, and asking by defined name is what keeps such an entry from
    /// affecting any answer.
    pub(crate) fn index(&self, index_name: &str) -> bool {
        self.indexes.contains(index_name)
    }

    /// Whether no index is being created.
    pub(crate) fn no_index(&self) -> bool {
        self.indexes.is_empty()
    }
}

/// The registry in force for a request, and the number it was given there.
type InForce = (Arc<PendingChanges>, u64);

thread_local! {
    /// The registry of the engine the request on this thread is running for,
    /// and the request's number.
    static IN_FORCE: RefCell<Option<InForce>> = const { RefCell::new(None) };
}

/// Puts back the registry that was in force before, however the scope ends.
struct Restore(Option<InForce>);

impl Drop for Restore {
    fn drop(&mut self) {
        IN_FORCE.with(|cell| *cell.borrow_mut() = self.0.take());
    }
}

fn enter(in_force: Option<InForce>) -> Restore {
    Restore(IN_FORCE.with(|cell| std::mem::replace(&mut *cell.borrow_mut(), in_force)))
}

/// Run `request` with `registry` as the one its handlers read and arm, as one
/// request about whatever tables it names. `request` must not await: the
/// registry belongs to the thread.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption", test))]
pub(crate) fn scope<T>(registry: &Arc<PendingChanges>, request: impl FnOnce() -> T) -> T {
    let _restore = enter(Some((Arc::clone(registry), registry.next_request())));
    request()
}

/// Run `future` with `registry` in force, set around each of its polls and
/// restored after, so it holds across the future's awaits without reaching
/// anything polled in between. The wasm engine's single thread runs other
/// requests between those polls. The future is one request, numbered once.
#[cfg(any(feature = "wasm-sqlite", test))]
pub(crate) async fn scope_async<F: std::future::Future>(
    registry: Option<Arc<PendingChanges>>,
    future: F,
) -> F::Output {
    struct Scoped<F> {
        in_force: Option<InForce>,
        future: std::pin::Pin<Box<F>>,
    }
    impl<F: std::future::Future> std::future::Future for Scoped<F> {
        type Output = F::Output;
        fn poll(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<F::Output> {
            let _restore = enter(self.in_force.clone());
            self.future.as_mut().poll(cx)
        }
    }
    Scoped {
        in_force: registry.map(|registry| {
            let request = registry.next_request();
            (registry, request)
        }),
        future: Box::pin(future),
    }
    .await
}

/// Read the registry in force, or `None` outside any scope.
fn in_force<T>(read: impl FnOnce(&PendingChanges) -> T) -> Option<T> {
    in_force_for_request(|registry, _| read(registry))
}

/// Read the registry in force with the number of the request it is in force
/// for, or `None` outside any scope.
fn in_force_for_request<T>(read: impl FnOnce(&PendingChanges, u64) -> T) -> Option<T> {
    IN_FORCE.with(|cell| {
        cell.borrow()
            .as_ref()
            .map(|(registry, request)| read(registry, *request))
    })
}

/// Whether strict timing is on for the engine this request is running for.
///
/// The one question a handler asks before it refuses, delays or reports
/// something as in progress for a reason of timing alone. Off by default and
/// outside any scope.
pub(crate) fn strict_timing() -> bool {
    in_force(PendingChanges::strict_timing).unwrap_or(false)
}

/// Hold the table `CreateTable` has just made as still being created until it
/// has been described twice. Call it once the create has committed, with the
/// table as it was then stored. A deleted table of the same name is let go.
pub(crate) fn arm_table_creation(meta: &TableMetadata) {
    in_force_for_request(|registry, request| {
        registry.arm(meta, Subject::Creation, TABLE_CREATION_DESCRIBES, request);
    });
}

/// Hold the table a restore has just made as being created, as
/// [`arm_table_creation`] holds a new table, and record what it is being
/// restored from, so a second restore to its name and a delete of the source
/// backup can be refused while the hold lasts.
pub(crate) fn arm_restore(meta: &TableMetadata, source: &str) {
    in_force_for_request(|registry, request| {
        registry.arm(meta, Subject::Creation, TABLE_CREATION_DESCRIBES, request);
        registry.mark_restore(&meta.table_name, source);
    });
}

/// The table still being restored from `source`, a backup's ARN or a source
/// table's, if one is. Asking counts nothing.
pub(crate) fn table_restoring_from(source: &str) -> Option<String> {
    in_force(|registry| registry.restoring_from(source)).flatten()
}

/// The table still being restored from `source`, once this request has been
/// counted against it as a request about it, if one is. A request refused
/// because the restore is running is a request about the restored table, so
/// it counts as any other does, and the one that uses up the count finds
/// the restore over. A client that only resends the refused request gets
/// through in the end.
pub(crate) fn count_request_about_restore_from(source: &str) -> Option<String> {
    let table = table_restoring_from(source)?;
    request_about(&table, None)
        .restoring_from()
        .is_some()
        .then_some(table)
}

/// Whether the table is still being created: `CreateTable` has answered and
/// the table has not yet been described as `ACTIVE`.
pub(crate) fn table_is_creating(meta: &TableMetadata) -> bool {
    on_table(meta).creating()
}

/// Hold the name of the table `DeleteTable` has just dropped, with the answer
/// it gave, until the name has been described twice, deleted eight more times
/// or asked about by any other request.
pub(crate) fn hold_deleted_table(table_name: &str, description: &TableDescription) {
    // Asked first so the answer is only copied when it will be kept.
    if strict_timing() {
        in_force(|registry| registry.hold_deleted(table_name, description.clone()));
    }
}

/// Whether the table has been deleted and its name is still held. Asking
/// counts nothing against it, so the name stays held.
pub(crate) fn table_is_deleting(table_name: &str) -> bool {
    in_force(|registry| registry.is_deleting(table_name)).unwrap_or(false)
}

/// Count this `DeleteTable`, which found no table, against a table that has
/// been deleted, and return whether its name is still held, so the delete is
/// refused as one of a table being deleted.
pub(crate) fn count_delete_of_deleted(table_name: &str) -> bool {
    in_force(|registry| registry.count_delete_of_deleted(table_name)).unwrap_or(false)
}

/// What a describe that found no table reports of a deleted one, counting
/// this describe against it: the table as `DeleteTable` answered it, or
/// nothing once the name has been let go.
pub(crate) fn count_describe_of_deleted(table_name: &str) -> Option<TableDescription> {
    in_force(|registry| registry.count_describe_of_deleted(table_name)).flatten()
}

/// Let go of every deleted table's name, for a `ListTables` that leaves them
/// out.
pub(crate) fn tables_listed() {
    in_force(PendingChanges::release_all_deleted);
}

/// Hold the index just built by `UpdateTable` as still being created until its
/// table has been described twice or asked about eight times. Call it once
/// the build has committed, with the table as it was then stored, so a failed
/// update leaves nothing claiming to be creating.
pub(crate) fn arm_index_build(meta: &TableMetadata, index_name: &str) {
    in_force_for_request(|registry, request| {
        registry.arm(
            meta,
            Subject::Index(index_name.to_string()),
            INDEX_BUILD_DESCRIBES,
            request,
        );
    });
}

/// Hold a table whose provisioned throughput `UpdateTable` just changed as
/// still applying the change until it is next described, or asked about eight
/// times.
pub(crate) fn arm_throughput_change(meta: &TableMetadata) {
    in_force_for_request(|registry, request| {
        registry.arm(meta, Subject::Table, THROUGHPUT_CHANGE_DESCRIBES, request);
    });
}

/// Forget an index, whether or not it had finished being created.
pub(crate) fn forget_index(table_name: &str, index_name: &str) {
    in_force(|registry| {
        registry.forget(table_name, &Subject::Index(index_name.to_string()));
    });
}

/// Forget everything pending on a table that is being dropped.
pub(crate) fn forget_table(table_name: &str) {
    in_force(|registry| registry.forget_table(table_name));
}

/// What is pending on the table `meta` describes, for a request that reports
/// or enforces it without being a describe. Count the request first, with
/// [`request_about`].
pub(crate) fn on_table(meta: &TableMetadata) -> PendingOn {
    in_force(|registry| registry.on_table(meta)).unwrap_or_default()
}

/// What is still pending on the table `meta` describes once this describe of
/// it is counted.
pub(crate) fn count_describe(meta: &TableMetadata) -> PendingOn {
    in_force(|registry| registry.count_describe(meta)).unwrap_or_default()
}

/// Count this request against what is pending on a table it names, and
/// return what is still pending afterwards. Every route that looks a table up
/// for an item operation, `UpdateTable` or `DeleteTable` calls it once the
/// lookup is done, with what the lookup found, and so does a `ListStreams`
/// that names a table. A deleted table's name is let
/// go whether or not a table was found.
pub(crate) fn request_about(table_name: &str, found: Option<&TableMetadata>) -> PendingOn {
    counted(table_name, found, Request::Other)
}

/// Count a `DescribeStream` of a table's stream, and return what is still
/// pending on the table afterwards.
pub(crate) fn stream_described(table_name: &str, found: Option<&TableMetadata>) -> PendingOn {
    counted(table_name, found, Request::StreamDescribe)
}

/// Count a request that is served as it would be on an active table, which
/// ends the table's creation if it is still being created.
pub(crate) fn served(table_name: &str) {
    counted(table_name, None, Request::Served);
}

fn counted(table_name: &str, found: Option<&TableMetadata>, kind: Request) -> PendingOn {
    if BACKGROUND.with(Cell::get) {
        // Work the engine does by itself is not a request: it answers with
        // what is pending and moves nothing on.
        return found
            .and_then(|meta| in_force(|registry| registry.on_table(meta)))
            .unwrap_or_default();
    }
    in_force_for_request(|registry, request| {
        registry.count_request(table_name, found, request, kind)
    })
    .unwrap_or_default()
}

thread_local! {
    /// Whether the work on this thread is the engine's own, which counts as
    /// no request about the tables it touches.
    static BACKGROUND: Cell<bool> = const { Cell::new(false) };
}

/// Run `work` as the engine's own work rather than a caller's request, so
/// what it does to a table doesn't move on what strict timing holds pending
/// there. A bulk put's worker writes its items this way: a load running in
/// the background shouldn't end a table's creation for the caller.
#[cfg(feature = "bulk-put")]
pub(crate) fn as_background<T>(work: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            BACKGROUND.with(|cell| cell.set(self.0));
        }
    }
    let _restore = Restore(BACKGROUND.with(|cell| cell.replace(true)));
    work()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn index(name: &str) -> Subject {
        Subject::Index(name.to_string())
    }

    /// A table of this name as stored, with an id made from the name and no
    /// indexes.
    fn meta(name: &str) -> TableMetadata {
        TableMetadata {
            table_name: name.to_string(),
            key_schema: "[]".to_string(),
            attribute_definitions: "[]".to_string(),
            gsi_definitions: None,
            lsi_definitions: None,
            stream_enabled: false,
            stream_view_type: None,
            stream_label: None,
            ttl_attribute: None,
            ttl_enabled: false,
            created_at: 0,
            table_status: "ACTIVE".to_string(),
            billing_mode: None,
            provisioned_throughput: None,
            sse_specification: None,
            table_class: None,
            deletion_protection_enabled: false,
            on_demand_throughput: None,
            table_id: Some(format!("{name}-id")),
            vector_index_definitions: None,
            physical_name: None,
            index_tables: None,
        }
    }

    /// A registry with strict timing on, which is what arms anything.
    fn strict() -> PendingChanges {
        let registry = PendingChanges::new();
        registry.set_strict_timing(true);
        registry
    }

    #[test]
    fn an_entry_armed_for_one_describe_is_settled_by_the_first() {
        let registry = strict();
        registry.arm(&meta("t"), index("g"), 1, 0);
        assert!(registry.on_table(&meta("t")).index("g"));
        // Reading it is not a describe, however often it is read.
        assert!(registry.on_table(&meta("t")).index("g"));

        let described = registry.count_describe(&meta("t"));
        assert!(!described.index("g"), "the describe reports it finished");
        assert!(described.no_index());
        assert!(!registry.on_table(&meta("t")).index("g"));
        assert!(registry.nothing_armed());
    }

    #[test]
    fn an_entry_armed_for_two_describes_outlasts_the_first() {
        let registry = strict();
        registry.arm(&meta("t"), Subject::Table, 2, 0);

        assert!(registry.count_describe(&meta("t")).table());
        assert!(registry.on_table(&meta("t")).table());
        assert!(!registry.count_describe(&meta("t")).table());
        assert!(!registry.on_table(&meta("t")).table());
        assert!(registry.nothing_armed());
    }

    #[test]
    fn a_describe_counts_only_against_its_own_table() {
        let registry = strict();
        registry.arm(&meta("t"), index("g"), 1, 0);
        registry.arm(&meta("other"), index("g"), 1, 0);

        registry.count_describe(&meta("other"));
        assert!(registry.on_table(&meta("t")).index("g"));
        assert!(!registry.on_table(&meta("other")).index("g"));
    }

    #[test]
    fn each_entry_on_a_table_keeps_its_own_count() {
        let registry = strict();
        registry.arm(&meta("t"), index("one"), 1, 0);
        registry.arm(&meta("t"), Subject::Table, 2, 0);

        let described = registry.count_describe(&meta("t"));
        assert!(!described.index("one"));
        assert!(described.table());
        assert!(!registry.count_describe(&meta("t")).table());
    }

    #[test]
    fn arming_again_restarts_the_count() {
        let registry = strict();
        registry.arm(&meta("t"), index("g"), 2, 0);
        registry.count_describe(&meta("t"));
        registry.arm(&meta("t"), index("g"), 2, 0);
        assert!(registry.count_describe(&meta("t")).index("g"));
    }

    #[test]
    fn forgetting_removes_what_was_pending() {
        let registry = strict();
        registry.arm(&meta("t"), index("one"), 1, 0);
        registry.arm(&meta("t"), index("two"), 1, 0);
        registry.arm(&meta("other"), index("one"), 1, 0);

        registry.forget("t", &index("one"));
        let pending = registry.on_table(&meta("t"));
        assert!(!pending.index("one"));
        assert!(pending.index("two"));

        registry.forget_table("t");
        assert!(registry.on_table(&meta("t")).no_index());
        assert!(registry.on_table(&meta("other")).index("one"));

        registry.forget_all();
        assert!(registry.nothing_armed());
        assert!(registry.on_table(&meta("other")).no_index());
    }

    #[test]
    fn nothing_is_armed_or_held_with_strict_timing_off() {
        let registry = Arc::new(PendingChanges::new());
        assert!(!registry.strict_timing());
        registry.arm(&meta("t"), index("g"), 2, 0);
        registry.arm(&meta("t"), Subject::Creation, 2, 0);
        registry.hold_deleted("gone", TableDescription::default());
        assert!(registry.nothing_armed());
        assert!(registry.on_table(&meta("t")).no_index());
        assert!(!registry.on_table(&meta("t")).creating());
        assert!(!registry.is_deleting("gone"));
        scope(&registry, || {
            assert!(!strict_timing());
            arm_table_creation(&meta("t"));
            arm_index_build(&meta("t"), "g");
            arm_throughput_change(&meta("t"));
            assert!(!table_is_creating(&meta("t")));
            assert!(!on_table(&meta("t")).index("g"));
            assert!(!on_table(&meta("t")).table());
        });
        assert!(registry.nothing_armed());
    }

    #[test]
    fn switching_strict_timing_off_settles_what_was_pending() {
        let registry = strict();
        registry.arm(&meta("t"), index("g"), 2, 0);
        registry.arm(&meta("t"), Subject::Creation, 2, 0);
        registry.hold_deleted("gone", TableDescription::default());
        assert!(registry.on_table(&meta("t")).creating());
        assert!(registry.is_deleting("gone"));

        registry.set_strict_timing(false);
        assert!(registry.nothing_armed());
        assert!(!registry.on_table(&meta("t")).creating());
        assert!(!registry.on_table(&meta("t")).index("g"));
        assert!(!registry.is_deleting("gone"));
        assert!(registry.count_describe_of_deleted("gone").is_none());
    }

    #[test]
    fn a_new_table_is_creating_until_its_second_describe() {
        let registry = Arc::new(strict());
        scope(&registry, || {
            assert!(strict_timing());
            arm_table_creation(&meta("t"));
            assert!(table_is_creating(&meta("t")));
            assert!(count_describe(&meta("t")).creating(), "the first describe");
            assert!(table_is_creating(&meta("t")));
            assert!(
                !count_describe(&meta("t")).creating(),
                "the second describe"
            );
            assert!(!table_is_creating(&meta("t")));
        });
        assert!(registry.nothing_armed());
    }

    #[test]
    fn a_change_ends_at_its_last_other_request() {
        let registry = strict();
        registry.arm(&meta("t"), index("g"), 2, 0);
        for n in 1..OTHER_REQUESTS {
            assert!(
                registry
                    .count_request("t", None, 0, Request::Other)
                    .index("g"),
                "request {n}"
            );
        }
        assert!(
            !registry
                .count_request("t", None, 0, Request::Other)
                .index("g")
        );
        assert!(registry.nothing_armed());
    }

    #[test]
    fn a_request_counts_once_against_a_table_and_not_against_what_it_armed() {
        let registry = Arc::new(strict());
        registry.arm(&meta("t"), Subject::Table, 1, 0);
        registry.arm(&meta("other"), Subject::Table, 1, 0);
        scope(&registry, || {
            for _ in 0..OTHER_REQUESTS {
                request_about("t", None);
            }
            // Counted once against each table it names.
            request_about("other", None);
            arm_index_build(&meta("t"), "g");
            request_about("t", None);
        });
        let left = |table: &str, subject: &Subject| {
            registry.change(|entries| entries[table].subjects[subject].requests)
        };
        assert_eq!(left("t", &Subject::Table), OTHER_REQUESTS - 1);
        assert_eq!(left("other", &Subject::Table), OTHER_REQUESTS - 1);
        assert_eq!(left("t", &index("g")), OTHER_REQUESTS);

        // The next request counts against both.
        scope(&registry, || request_about("t", None));
        assert_eq!(left("t", &Subject::Table), OTHER_REQUESTS - 2);
        assert_eq!(left("t", &index("g")), OTHER_REQUESTS - 1);
    }

    #[test]
    fn describing_the_stream_is_a_describe_only_for_a_new_table() {
        let registry = strict();
        registry.arm(&meta("t"), Subject::Creation, 2, 0);
        registry.arm(&meta("t"), index("g"), 2, 0);
        let pending = registry.count_request("t", None, 0, Request::StreamDescribe);
        assert!(pending.creating());
        assert!(pending.index("g"));
        let pending = registry.count_request("t", None, 0, Request::StreamDescribe);
        assert!(!pending.creating(), "the second describe");
        assert!(pending.index("g"));
        registry.change(|entries| {
            assert_eq!(
                entries["t"].subjects[&index("g")].requests,
                OTHER_REQUESTS - 2
            );
        });
    }

    #[test]
    fn a_served_request_ends_a_creation_and_counts_against_the_rest() {
        let registry = strict();
        registry.arm(&meta("t"), Subject::Creation, 2, 0);
        registry.arm(&meta("t"), Subject::Table, 1, 0);
        let pending = registry.count_request("t", None, 0, Request::Served);
        assert!(!pending.creating());
        assert!(pending.table());
    }

    #[test]
    fn any_request_but_a_describe_or_a_delete_lets_a_deleted_name_go() {
        let registry = strict();
        for kind in [Request::Other, Request::StreamDescribe, Request::Served] {
            registry.hold_deleted("gone", TableDescription::default());
            registry.count_request("gone", None, 0, kind);
            assert!(!registry.is_deleting("gone"), "{kind:?}");
        }

        registry.hold_deleted("gone", TableDescription::default());
        registry.hold_deleted("also", TableDescription::default());
        registry.release_all_deleted();
        assert!(registry.nothing_armed());

        registry.hold_deleted("gone", TableDescription::default());
        for n in 1..OTHER_REQUESTS {
            assert!(registry.count_delete_of_deleted("gone"), "delete {n}");
        }
        assert!(!registry.count_delete_of_deleted("gone"));
        assert!(registry.nothing_armed());
    }

    #[test]
    fn a_deleted_table_is_described_once_more_and_then_not_found() {
        let registry = Arc::new(strict());
        let answered = TableDescription {
            table_name: "t".to_string(),
            table_status: "DELETING".to_string(),
            ..Default::default()
        };
        scope(&registry, || {
            hold_deleted_table("t", &answered);
            assert!(table_is_deleting("t"));
            assert!(!table_is_deleting("other"));

            let described = count_describe_of_deleted("t").expect("the first describe");
            assert_eq!(described.table_status, "DELETING");
            assert!(
                table_is_deleting("t"),
                "the state outlasts the first describe"
            );

            assert!(
                count_describe_of_deleted("t").is_none(),
                "the second describe"
            );
            assert!(!table_is_deleting("t"));
        });
        assert!(registry.nothing_armed());
    }

    #[test]
    fn creating_a_table_again_lets_its_deleted_name_go() {
        let registry = Arc::new(strict());
        scope(&registry, || {
            hold_deleted_table("t", &TableDescription::default());
            arm_table_creation(&meta("t"));
            assert!(!table_is_deleting("t"));
            assert!(table_is_creating(&meta("t")));
        });
        registry.forget_all();
        assert!(registry.nothing_armed());
    }

    /// `meta("t")` with another id, as another engine on the same file would
    /// make it after deleting the first.
    fn remade(name: &str) -> TableMetadata {
        TableMetadata {
            table_id: Some(format!("{name}-remade")),
            ..meta(name)
        }
    }

    /// `meta(name)` defining one index, `g`, keyed on `attribute`.
    fn with_index(name: &str, attribute: &str) -> TableMetadata {
        TableMetadata {
            gsi_definitions: Some(
                serde_json::json!([{
                    "IndexName": "g",
                    "KeySchema": [{"AttributeName": attribute, "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"}
                }])
                .to_string(),
            ),
            ..meta(name)
        }
    }

    #[test]
    fn nothing_armed_for_one_table_applies_to_another_of_the_same_name() {
        for read in [
            |r: &PendingChanges, m: &TableMetadata| r.on_table(m),
            |r: &PendingChanges, m: &TableMetadata| r.count_describe(m),
            |r: &PendingChanges, m: &TableMetadata| {
                r.count_request(&m.table_name, Some(m), 0, Request::Other)
            },
        ] {
            let registry = strict();
            registry.arm(&meta("t"), Subject::Creation, 2, 0);
            registry.arm(&meta("t"), Subject::Table, 1, 0);
            registry.arm(&meta("t"), index("g"), 2, 0);
            let pending = read(&registry, &remade("t"));
            assert!(!pending.creating());
            assert!(!pending.table());
            assert!(pending.no_index());
            assert!(registry.nothing_armed(), "the entries are dropped");
        }
    }

    #[test]
    fn an_index_build_does_not_apply_to_another_index_of_the_same_name() {
        let registry = strict();
        registry.arm(&with_index("t", "gk"), index("g"), 2, 0);
        assert!(registry.on_table(&with_index("t", "gk")).index("g"));
        assert!(!registry.on_table(&with_index("t", "other")).index("g"));
        assert!(registry.nothing_armed());
    }

    /// `with_index(name, attribute)` with the attribute declared as `kind`.
    fn with_typed_index(name: &str, attribute: &str, kind: &str) -> TableMetadata {
        TableMetadata {
            attribute_definitions: serde_json::json!([
                {"AttributeName": attribute, "AttributeType": kind}
            ])
            .to_string(),
            ..with_index(name, attribute)
        }
    }

    #[test]
    fn an_index_build_does_not_apply_to_an_index_keyed_on_the_same_attribute_as_another_type() {
        let registry = strict();
        registry.arm(&with_typed_index("t", "gk", "S"), index("g"), 2, 0);
        assert!(
            registry
                .on_table(&with_typed_index("t", "gk", "S"))
                .index("g")
        );
        assert!(
            !registry
                .on_table(&with_typed_index("t", "gk", "N"))
                .index("g")
        );
        assert!(registry.nothing_armed());
    }

    #[test]
    fn a_table_found_under_a_deleted_name_lets_the_name_go() {
        let registry = strict();
        for read in [
            |r: &PendingChanges, m: &TableMetadata| {
                r.on_table(m);
            },
            |r: &PendingChanges, m: &TableMetadata| {
                r.count_describe(m);
            },
            |r: &PendingChanges, m: &TableMetadata| {
                r.arm(m, Subject::Table, 1, 0);
                r.forget_table(&m.table_name);
            },
        ] {
            registry.hold_deleted("t", TableDescription::default());
            read(&registry, &remade("t"));
            assert!(!registry.is_deleting("t"));
        }
    }

    #[test]
    fn with_strict_timing_off_nothing_held_is_read() {
        let registry = strict();
        registry.arm(&meta("t"), Subject::Creation, 2, 0);
        registry.arm(&meta("t"), index("g"), 2, 0);
        registry.hold_deleted("gone", TableDescription::default());
        // Switched off without the clear that follows the switch, as a reader
        // on another clone can find it.
        registry.strict.store(false, Ordering::Release);

        let pending = registry.on_table(&meta("t"));
        assert!(!pending.creating() && pending.no_index());
        assert!(registry.count_describe(&meta("t")).no_index());
        assert!(
            !registry
                .count_request("t", None, 0, Request::Other)
                .creating()
        );
        assert!(!registry.count_delete_of_deleted("gone"));
        assert!(registry.count_describe_of_deleted("gone").is_none());
    }

    // A request on one clone reads the setting as on, and before it can arm,
    // another clone switches it off and clears what was held. The arm must
    // not land after the clear.
    #[test]
    fn an_arm_that_waits_out_a_switch_to_off_arms_nothing() {
        let registry = Arc::new(strict());
        let held = registry.held.lock().unwrap();
        let arming = {
            let registry = Arc::clone(&registry);
            std::thread::spawn(move || registry.arm(&meta("t"), Subject::Creation, 2, 0))
        };
        let holding = {
            let registry = Arc::clone(&registry);
            std::thread::spawn(move || registry.hold_deleted("gone", TableDescription::default()))
        };
        // Long enough for both to be waiting on the lock.
        std::thread::sleep(std::time::Duration::from_millis(200));
        registry.strict.store(false, Ordering::Release);
        drop(held);
        arming.join().unwrap();
        holding.join().unwrap();

        // Switched back on, anything that landed would be read again.
        registry.strict.store(true, Ordering::Release);
        assert!(!registry.on_table(&meta("t")).creating());
        assert!(!registry.is_deleting("gone"));
        assert!(registry.nothing_armed());
    }

    #[test]
    fn nothing_is_pending_or_armed_outside_a_scope() {
        arm_index_build(&meta("t"), "g");
        assert!(!on_table(&meta("t")).index("g"));
        assert!(!count_describe(&meta("t")).index("g"));
    }

    #[test]
    fn a_scope_reaches_its_own_registry_and_puts_the_last_one_back() {
        let outer = Arc::new(strict());
        let inner = Arc::new(strict());
        scope(&outer, || {
            arm_index_build(&meta("t"), "g");
            scope(&inner, || {
                assert!(
                    !on_table(&meta("t")).index("g"),
                    "another engine's registry"
                );
                arm_index_build(&meta("t"), "h");
            });
            let pending = on_table(&meta("t"));
            assert!(pending.index("g"));
            assert!(!pending.index("h"));

            forget_index("t", "g");
            assert!(!on_table(&meta("t")).index("g"));
        });
        assert!(
            !on_table(&meta("t")).index("h"),
            "nothing in force afterwards"
        );
        assert!(inner.on_table(&meta("t")).index("h"));

        scope(&inner, || forget_table("t"));
        assert!(inner.nothing_armed());
    }

    #[test]
    fn a_scope_ends_when_its_request_panics() {
        let registry = Arc::new(strict());
        registry.arm(&meta("t"), index("g"), 1, 0);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            scope(&registry, || panic!("a request that panics"))
        }));
        assert!(result.is_err());
        assert!(!on_table(&meta("t")).index("g"));
    }

    #[test]
    fn an_async_scope_holds_across_awaits_and_not_between_polls() {
        use std::future::Future;
        use std::pin::{Pin, pin};
        use std::task::{Context, Poll, Waker};

        /// Pending once, then ready.
        struct YieldOnce(bool);
        impl Future for YieldOnce {
            type Output = ();
            fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
                if self.0 {
                    Poll::Ready(())
                } else {
                    self.0 = true;
                    Poll::Pending
                }
            }
        }

        let registry = Arc::new(strict());
        registry.arm(&meta("t"), index("g"), 1, 0);
        let mut scoped = pin!(scope_async(Some(Arc::clone(&registry)), async {
            let before = on_table(&meta("t")).index("g");
            YieldOnce(false).await;
            before && on_table(&meta("t")).index("g")
        }));
        let mut unscoped = pin!(scope_async(None, async {
            YieldOnce(false).await;
            on_table(&meta("t")).index("g")
        }));

        let mut cx = Context::from_waker(Waker::noop());
        assert!(scoped.as_mut().poll(&mut cx).is_pending());
        assert!(unscoped.as_mut().poll(&mut cx).is_pending());
        assert!(!on_table(&meta("t")).index("g"), "nothing between polls");
        assert_eq!(unscoped.as_mut().poll(&mut cx), Poll::Ready(false));
        assert_eq!(scoped.as_mut().poll(&mut cx), Poll::Ready(true));
        assert!(!on_table(&meta("t")).index("g"));
    }
}
