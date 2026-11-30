//! Changes a table has accepted that DynamoDB would still be applying.
//!
//! DynamoDB answers some control-plane requests before the work is done. An
//! index added through `UpdateTable` reports `CREATING` and holds its table at
//! `UPDATING` while it is built, and until then it can't be read. Dynoxide does
//! the work inside the request, so without this module the change would be
//! finished before the request returned, and code that reads a new index
//! straight after asking for it would pass here and fail against DynamoDB.
//!
//! A change is held here as pending until its table has been described a set
//! number of times: twice for an index build, once for a change of
//! provisioned throughput. The describe that uses up the last of them reports
//! the change finished, and so does everything after it. An index build is
//! seen `CREATING` by the first describe after it, as it is on DynamoDB, and
//! `ACTIVE` by the second, so an SDK waiter returns on its second poll and
//! nothing waits on a clock.
//! [`vector_lifecycle`](super::vector_lifecycle) times its window instead,
//! because DynamoDB's answers during a vector index's creation are captured
//! phase by phase.
//!
//! Only a `DescribeTable` of the table moves a change on. On DynamoDB the
//! work finishes by itself, so a client that answers a refusal by sending
//! the same request again gets through in the end. Here it never does: it
//! has to describe the table, which the SDK waiters do and a bare retry loop
//! does not. That is the price of having no clock, and the changelog says so.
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

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// How many describes of its table an index added through `UpdateTable` stays
/// pending for. Two, because DynamoDB shows the index `CREATING` to a describe
/// sent straight after the request (eu-west-2, 29 November 2026): the first
/// describe here sees it so, and the second ends the build.
pub(crate) const INDEX_BUILD_DESCRIBES: u32 = 2;

/// How many describes of a table a change to its provisioned throughput stays
/// pending for.
pub(crate) const THROUGHPUT_CHANGE_DESCRIBES: u32 = 1;

/// What a pending change is being made to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Subject {
    /// The table itself: a change to its provisioned throughput.
    Table,
    /// One of the table's global secondary indexes, by name.
    Index(String),
}

/// Table name to what is pending on it, to how many more describes of the
/// table each stays pending for. A count is never stored at zero.
type Entries = HashMap<String, HashMap<Subject, u32>>;

/// The pending changes of one engine instance.
///
/// Held on [`Database`](crate::Database) and shared by every clone of it, so
/// the wire, MCP and wasm surfaces of one engine agree. Session scoped: it
/// does not survive a restart.
#[derive(Default)]
pub struct PendingChanges {
    entries: Mutex<Entries>,
    /// How many entries there are, kept beside the map so a write, which asks
    /// on every item, can tell that nothing is pending without taking the lock.
    armed: AtomicUsize,
}

impl PendingChanges {
    /// An engine instance with nothing pending.
    pub fn new() -> Self {
        Self::default()
    }

    /// Run `change` on the entries and bring the count back in step.
    ///
    /// A poisoned lock is recovered rather than propagated: the map holds only
    /// names and counts, so nothing under the lock can leave it inconsistent.
    fn change<T>(&self, change: impl FnOnce(&mut Entries) -> T) -> T {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let result = change(&mut entries);
        entries.retain(|_, table| !table.is_empty());
        self.armed
            .store(entries.values().map(HashMap::len).sum(), Ordering::Release);
        result
    }

    fn nothing_armed(&self) -> bool {
        self.armed.load(Ordering::Acquire) == 0
    }

    /// Hold a change to `subject` pending until `table_name` has been described
    /// `describes` times. Arming a subject again restarts its count.
    pub(crate) fn arm(&self, table_name: &str, subject: Subject, describes: u32) {
        self.change(|entries| {
            let table = entries.entry(table_name.to_string()).or_default();
            if describes == 0 {
                table.remove(&subject);
            } else {
                table.insert(subject, describes);
            }
        });
    }

    /// Forget one pending change, for the request that undoes it.
    pub(crate) fn forget(&self, table_name: &str, subject: &Subject) {
        if self.nothing_armed() {
            return;
        }
        self.change(|entries| {
            if let Some(table) = entries.get_mut(table_name) {
                table.remove(subject);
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
        self.change(Entries::clear);
    }

    /// What is pending on a table, without counting a describe against it.
    pub(crate) fn on_table(&self, table_name: &str) -> PendingOn {
        if self.nothing_armed() {
            return PendingOn::default();
        }
        self.change(|entries| entries.get(table_name).map(PendingOn::of))
            .unwrap_or_default()
    }

    /// Count one describe of a table against everything pending on it, and
    /// return what is still pending afterwards. A change this describe was the
    /// last for is not in the answer: the describe reports it finished.
    pub(crate) fn count_describe(&self, table_name: &str) -> PendingOn {
        if self.nothing_armed() {
            return PendingOn::default();
        }
        self.change(|entries| {
            let table = entries.get_mut(table_name)?;
            table.retain(|_, describes_left| {
                *describes_left -= 1;
                *describes_left > 0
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
    indexes: HashSet<String>,
}

impl PendingOn {
    fn of(subjects: &HashMap<Subject, u32>) -> Self {
        let mut pending = Self::default();
        for subject in subjects.keys() {
            match subject {
                Subject::Table => pending.table = true,
                Subject::Index(name) => {
                    pending.indexes.insert(name.clone());
                }
            }
        }
        pending
    }

    /// Whether a change to the table itself is pending.
    pub(crate) fn table(&self) -> bool {
        self.table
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

thread_local! {
    /// The registry of the engine the request on this thread is running for.
    static IN_FORCE: RefCell<Option<Arc<PendingChanges>>> = const { RefCell::new(None) };
}

/// Puts back the registry that was in force before, however the scope ends.
struct Restore(Option<Arc<PendingChanges>>);

impl Drop for Restore {
    fn drop(&mut self) {
        IN_FORCE.with(|cell| *cell.borrow_mut() = self.0.take());
    }
}

fn enter(registry: Option<Arc<PendingChanges>>) -> Restore {
    Restore(IN_FORCE.with(|cell| std::mem::replace(&mut *cell.borrow_mut(), registry)))
}

/// Run `request` with `registry` as the one its handlers read and arm.
/// `request` must not await: the registry belongs to the thread.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption", test))]
pub(crate) fn scope<T>(registry: &Arc<PendingChanges>, request: impl FnOnce() -> T) -> T {
    let _restore = enter(Some(Arc::clone(registry)));
    request()
}

/// Run `future` with `registry` in force, set around each of its polls and
/// restored after, so it holds across the future's awaits without reaching
/// anything polled in between. The wasm engine's single thread runs other
/// requests between those polls.
#[cfg(any(feature = "wasm-sqlite", test))]
pub(crate) async fn scope_async<F: std::future::Future>(
    registry: Option<Arc<PendingChanges>>,
    future: F,
) -> F::Output {
    struct Scoped<F> {
        registry: Option<Arc<PendingChanges>>,
        future: std::pin::Pin<Box<F>>,
    }
    impl<F: std::future::Future> std::future::Future for Scoped<F> {
        type Output = F::Output;
        fn poll(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<F::Output> {
            let _restore = enter(self.registry.clone());
            self.future.as_mut().poll(cx)
        }
    }
    Scoped {
        registry,
        future: Box::pin(future),
    }
    .await
}

/// Read the registry in force, or `None` outside any scope.
fn in_force<T>(read: impl FnOnce(&PendingChanges) -> T) -> Option<T> {
    IN_FORCE.with(|cell| cell.borrow().as_deref().map(read))
}

/// Hold the index just built by `UpdateTable` as still being created until its
/// table is next described. Call it once the build has committed, so a failed
/// update leaves nothing claiming to be creating.
pub(crate) fn arm_index_build(table_name: &str, index_name: &str) {
    in_force(|registry| {
        registry.arm(
            table_name,
            Subject::Index(index_name.to_string()),
            INDEX_BUILD_DESCRIBES,
        );
    });
}

/// Hold a table whose provisioned throughput `UpdateTable` just changed as
/// still applying the change until it is next described.
pub(crate) fn arm_throughput_change(table_name: &str) {
    in_force(|registry| {
        registry.arm(table_name, Subject::Table, THROUGHPUT_CHANGE_DESCRIBES);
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

/// What is pending on a table, for a request that reports or enforces it
/// without being a describe.
pub(crate) fn on_table(table_name: &str) -> PendingOn {
    in_force(|registry| registry.on_table(table_name)).unwrap_or_default()
}

/// What is still pending on a table once this describe of it is counted.
pub(crate) fn count_describe(table_name: &str) -> PendingOn {
    in_force(|registry| registry.count_describe(table_name)).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn index(name: &str) -> Subject {
        Subject::Index(name.to_string())
    }

    #[test]
    fn an_entry_armed_for_one_describe_is_settled_by_the_first() {
        let registry = PendingChanges::new();
        registry.arm("t", index("g"), 1);
        assert!(registry.on_table("t").index("g"));
        // Reading it is not a describe, however often it is read.
        assert!(registry.on_table("t").index("g"));

        let described = registry.count_describe("t");
        assert!(!described.index("g"), "the describe reports it finished");
        assert!(described.no_index());
        assert!(!registry.on_table("t").index("g"));
        assert!(registry.nothing_armed());
    }

    #[test]
    fn an_entry_armed_for_two_describes_outlasts_the_first() {
        let registry = PendingChanges::new();
        registry.arm("t", Subject::Table, 2);

        assert!(registry.count_describe("t").table());
        assert!(registry.on_table("t").table());
        assert!(!registry.count_describe("t").table());
        assert!(!registry.on_table("t").table());
        assert!(registry.nothing_armed());
    }

    #[test]
    fn a_describe_counts_only_against_its_own_table() {
        let registry = PendingChanges::new();
        registry.arm("t", index("g"), 1);
        registry.arm("other", index("g"), 1);

        registry.count_describe("other");
        assert!(registry.on_table("t").index("g"));
        assert!(!registry.on_table("other").index("g"));
    }

    #[test]
    fn each_entry_on_a_table_keeps_its_own_count() {
        let registry = PendingChanges::new();
        registry.arm("t", index("one"), 1);
        registry.arm("t", Subject::Table, 2);

        let described = registry.count_describe("t");
        assert!(!described.index("one"));
        assert!(described.table());
        assert!(!registry.count_describe("t").table());
    }

    #[test]
    fn arming_again_restarts_the_count() {
        let registry = PendingChanges::new();
        registry.arm("t", index("g"), 2);
        registry.count_describe("t");
        registry.arm("t", index("g"), 2);
        assert!(registry.count_describe("t").index("g"));
    }

    #[test]
    fn forgetting_removes_what_was_pending() {
        let registry = PendingChanges::new();
        registry.arm("t", index("one"), 1);
        registry.arm("t", index("two"), 1);
        registry.arm("other", index("one"), 1);

        registry.forget("t", &index("one"));
        let pending = registry.on_table("t");
        assert!(!pending.index("one"));
        assert!(pending.index("two"));

        registry.forget_table("t");
        assert!(registry.on_table("t").no_index());
        assert!(registry.on_table("other").index("one"));

        registry.forget_all();
        assert!(registry.nothing_armed());
        assert!(registry.on_table("other").no_index());
    }

    #[test]
    fn nothing_is_pending_or_armed_outside_a_scope() {
        arm_index_build("t", "g");
        assert!(!on_table("t").index("g"));
        assert!(!count_describe("t").index("g"));
    }

    #[test]
    fn a_scope_reaches_its_own_registry_and_puts_the_last_one_back() {
        let outer = Arc::new(PendingChanges::new());
        let inner = Arc::new(PendingChanges::new());
        scope(&outer, || {
            arm_index_build("t", "g");
            scope(&inner, || {
                assert!(!on_table("t").index("g"), "another engine's registry");
                arm_index_build("t", "h");
            });
            let pending = on_table("t");
            assert!(pending.index("g"));
            assert!(!pending.index("h"));

            forget_index("t", "g");
            assert!(!on_table("t").index("g"));
        });
        assert!(!on_table("t").index("h"), "nothing in force afterwards");
        assert!(inner.on_table("t").index("h"));

        scope(&inner, || forget_table("t"));
        assert!(inner.nothing_armed());
    }

    #[test]
    fn a_scope_ends_when_its_request_panics() {
        let registry = Arc::new(PendingChanges::new());
        registry.arm("t", index("g"), 1);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            scope(&registry, || panic!("a request that panics"))
        }));
        assert!(result.is_err());
        assert!(!on_table("t").index("g"));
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

        let registry = Arc::new(PendingChanges::new());
        registry.arm("t", index("g"), 1);
        let mut scoped = pin!(scope_async(Some(Arc::clone(&registry)), async {
            let before = on_table("t").index("g");
            YieldOnce(false).await;
            before && on_table("t").index("g")
        }));
        let mut unscoped = pin!(scope_async(None, async {
            YieldOnce(false).await;
            on_table("t").index("g")
        }));

        let mut cx = Context::from_waker(Waker::noop());
        assert!(scoped.as_mut().poll(&mut cx).is_pending());
        assert!(unscoped.as_mut().poll(&mut cx).is_pending());
        assert!(!on_table("t").index("g"), "nothing between polls");
        assert_eq!(unscoped.as_mut().poll(&mut cx), Poll::Ready(false));
        assert_eq!(scoped.as_mut().poll(&mut cx), Poll::Ready(true));
        assert!(!on_table("t").index("g"));
    }
}
