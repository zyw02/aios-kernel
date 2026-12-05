use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::error::Error;
use std::fmt;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};

use crate::service::{Bindings, Started};
use crate::{
    AssemblyError, CallContext, CallError, Catalog, CommitEvent, EventBatch, EventCursor,
    EventError, Manifest, Plan, ScopeChange, Service, ServiceHandle, StartContext, StartResult,
    Suspension,
};

type Start = Box<dyn for<'a> Fn(&mut StartContext<'a>) -> StartResult + Send + Sync>;

#[derive(Default)]
pub struct KernelBuilder {
    catalog: Catalog,
    startup: BTreeMap<&'static str, Start>,
    event_capacity: Option<NonZeroUsize>,
    task_limit: Option<NonZeroUsize>,
    retirement_limit: Option<NonZeroUsize>,
}

impl KernelBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(
        &mut self,
        manifest: Manifest,
        start: impl for<'a> Fn(&mut StartContext<'a>) -> StartResult + Send + Sync + 'static,
    ) -> Result<(), AssemblyError> {
        let id = manifest.id;
        self.catalog.register(manifest)?;
        self.startup.insert(id, Box::new(start));
        Ok(())
    }

    /// Number of recent commit events retained for each scope. Defaults to 32.
    pub fn event_capacity(&mut self, capacity: NonZeroUsize) -> &mut Self {
        self.event_capacity = Some(capacity);
        self
    }

    /// Maximum number of live background tasks per assembly. Defaults to 64.
    pub fn task_limit(&mut self, limit: NonZeroUsize) -> &mut Self {
        self.task_limit = Some(limit);
        self
    }

    /// Maximum number of assemblies waiting for cleanup per scope. Defaults to 8.
    pub fn retirement_limit(&mut self, limit: NonZeroUsize) -> &mut Self {
        self.retirement_limit = Some(limit);
        self
    }

    pub fn build(self) -> Kernel {
        Kernel {
            catalog: self.catalog,
            startup: self.startup,
            identity: Arc::new(()),
            event_capacity: self.event_capacity.map_or(32, NonZeroUsize::get),
            task_limit: self.task_limit.map_or(64, NonZeroUsize::get),
            retirement_limit: self.retirement_limit.map_or(8, NonZeroUsize::get),
            state: Mutex::new(State::default()),
        }
    }
}

/// A native component runtime with an independent committed assembly per scope.
pub struct Kernel {
    catalog: Catalog,
    startup: BTreeMap<&'static str, Start>,
    identity: Arc<()>,
    event_capacity: usize,
    task_limit: usize,
    retirement_limit: usize,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    active: BTreeMap<String, Arc<Generation>>,
    retired: Vec<Arc<Generation>>,
    events: BTreeMap<String, VecDeque<CommitEvent>>,
    availability: BTreeMap<String, BTreeSet<&'static str>>,
}

impl State {
    fn revision(&self, scope: &str) -> u64 {
        self.events
            .get(scope)
            .and_then(VecDeque::back)
            .map_or(0, |event| event.revision)
    }

    fn status(&self, scope: &str) -> ScopeStatus {
        let components = self.active.get(scope).map_or_else(Vec::new, |generation| {
            let activity = generation.gate.state.lock().expect("call gate");
            generation
                .plan
                .startup_order()
                .iter()
                .copied()
                .filter(|component| !activity.withdrawn.contains(component))
                .collect()
        });
        ScopeStatus {
            revision: self.revision(scope),
            components,
        }
    }

    fn record(&mut self, event: CommitEvent, capacity: usize) {
        let journal = self.events.entry(event.scope.clone()).or_default();
        if journal.len() == capacity {
            journal.pop_front();
        }
        journal.push_back(event);
    }

    fn unavailable(&self, scope: &str, plan: &Plan) -> Option<&'static str> {
        let available = self.availability.get(scope)?;
        plan.startup_order()
            .iter()
            .copied()
            .find(|id| !available.contains(id))
    }

    fn observe(
        &mut self,
        scope: &str,
        available: BTreeSet<&'static str>,
        capacity: usize,
    ) -> Result<(), PrepareError> {
        let withdrawn = if let Some(generation) = self.active.get(scope) {
            let mut activity = generation.gate.state.lock().expect("call gate");
            let withdrawn = generation.new_withdrawals(&available, &activity);
            if !withdrawn.is_empty() {
                self.revision(scope)
                    .checked_add(1)
                    .ok_or(PrepareError::RevisionExhausted)?;
                activity.withdrawn.extend(withdrawn.iter().copied());
                generation.gate.idle.notify_all();
            }
            withdrawn
        } else {
            Vec::new()
        };
        for generation in self
            .retired
            .iter()
            .filter(|generation| generation.scope == scope)
        {
            let mut activity = generation.gate.state.lock().expect("call gate");
            let withdrawn = generation.new_withdrawals(&available, &activity);
            activity.withdrawn.extend(withdrawn);
        }
        self.availability.insert(scope.to_owned(), available);
        if withdrawn.is_empty() {
            return Ok(());
        }
        let revision = self.revision(scope) + 1;
        let components = self.status(scope).components;
        self.record(
            CommitEvent {
                scope: scope.to_owned(),
                revision,
                components,
                change: ScopeChange::Withdrawal(withdrawn),
            },
            capacity,
        );
        Ok(())
    }
}

impl Kernel {
    pub fn plan(&self, selected: &[&str]) -> Result<Plan, AssemblyError> {
        self.catalog.plan(selected)
    }

    /// Validate and start a candidate privately. A failed candidate leaves the
    /// active assembly alone. Start callbacks and cleanup run outside state locks.
    pub fn prepare(&self, scope: &str, selected: &[&str]) -> Result<Prepared, PrepareError> {
        let plan = self.plan(selected).map_err(PrepareError::Plan)?;
        let base_revision = {
            let state = self.state.lock().expect("kernel state");
            if let Some(id) = state.unavailable(scope, &plan) {
                return Err(PrepareError::Unavailable(id));
            }
            state.revision(scope)
        };
        self.prepare_plan(scope, plan, base_revision)
    }

    /// Apply the transitive subset of a valid configuration that can currently run.
    /// `available` is the complete set of component IDs currently usable in this
    /// scope. The latest report also constrains manual preparations and commits.
    /// Withdrawals take effect before preparing replacements, including when the
    /// new configuration is invalid or preparation fails.
    pub fn reconcile(
        &self,
        scope: &str,
        configured: &[&str],
        available: &[&str],
    ) -> Result<ReconcileReport, ReconcileError> {
        let available: BTreeSet<_> = available
            .iter()
            .filter_map(|id| self.catalog.manifest(id).map(|manifest| manifest.id))
            .collect();
        let target = self
            .plan(configured)
            .map(|plan| plan.resolve_available(&available));
        let (target, suspended, revision, unchanged) = {
            let mut state = self.state.lock().expect("kernel state");
            state
                .observe(scope, available, self.event_capacity)
                .map_err(ReconcileError::Prepare)?;
            let (target, suspended) =
                target.map_err(|error| ReconcileError::Prepare(PrepareError::Plan(error)))?;
            let unchanged =
                state
                    .active
                    .get(scope)
                    .map_or(target.startup_order().is_empty(), |current| {
                        let activity = current.gate.state.lock().expect("call gate");
                        activity.withdrawn.is_empty()
                            && current.plan.startup_order() == target.startup_order()
                    });
            (target, suspended, state.revision(scope), unchanged)
        };
        if unchanged {
            return Ok(ReconcileReport {
                revision,
                suspended,
            });
        }
        let prepared = self
            .prepare_plan(scope, target, revision)
            .map_err(ReconcileError::Prepare)?;
        let revision = self.commit(prepared).map_err(ReconcileError::Commit)?;
        Ok(ReconcileReport {
            revision,
            suspended,
        })
    }

    fn prepare_plan(
        &self,
        scope: &str,
        plan: Plan,
        base_revision: u64,
    ) -> Result<Prepared, PrepareError> {
        let revision = base_revision
            .checked_add(1)
            .ok_or(PrepareError::RevisionExhausted)?;
        let mut started = Vec::with_capacity(plan.startup_order().len());
        let mut bindings = Bindings::new();
        for &id in plan.startup_order() {
            let manifest = self.catalog.manifest(id).expect("registered component");
            let mut component = Started::new(Arc::new(manifest.clone()));
            let start = &self.startup[id];
            let result = run_component(|| {
                start(&mut StartContext {
                    bindings: &bindings,
                    component: &mut component,
                })
            });
            let result = result.and_then(|()| {
                for export in &manifest.exports {
                    let service = export.id();
                    if !component.bindings.contains_key(&service) {
                        return Err(format!("declared service {service} was not published"));
                    }
                }
                Ok(())
            });
            bindings.extend(
                component
                    .bindings
                    .iter()
                    .map(|(&id, binding)| (id, Arc::downgrade(binding))),
            );
            started.push(component);
            if let Err(reason) = result {
                return Err(PrepareError::Component {
                    id,
                    reason,
                    cleanup: stop(&bindings, started),
                });
            }
        }

        Ok(Prepared {
            owner: Arc::downgrade(&self.identity),
            base_revision,
            generation: Arc::new(Generation {
                scope: scope.to_owned(),
                revision,
                plan,
                bindings,
                started: Mutex::new(Some(started)),
                gate: Gate::new(self.task_limit),
            }),
        })
    }

    /// Atomically publish a candidate prepared against the current scope revision.
    ///
    /// The same prepared value cannot be submitted twice.
    ///
    /// ```compile_fail
    /// use aios_kernel::KernelBuilder;
    /// let kernel = KernelBuilder::new().build();
    /// let candidate = kernel.prepare("scope", &[]).unwrap();
    /// kernel.commit(candidate).unwrap();
    /// kernel.commit(candidate).unwrap();
    /// ```
    pub fn commit(&self, prepared: Prepared) -> Result<u64, CommitError> {
        let Prepared {
            owner,
            base_revision,
            generation,
        } = prepared;
        if !owner
            .upgrade()
            .is_some_and(|candidate| Arc::ptr_eq(&self.identity, &candidate))
        {
            return Err(CommitError::ForeignKernel);
        }
        let mut state = self.state.lock().expect("kernel state");
        let current = state.revision(&generation.scope);
        if current != base_revision {
            return Err(CommitError::Stale {
                expected: base_revision,
                current,
            });
        }
        if let Some(id) = state.unavailable(&generation.scope, &generation.plan) {
            return Err(CommitError::Unavailable(id));
        }
        if let Some(previous) = state.active.get(&generation.scope) {
            let pending = state
                .retired
                .iter()
                .filter(|retired| retired.scope == generation.scope)
                .count();
            if pending >= self.retirement_limit {
                return Err(CommitError::RetirementBacklog {
                    pending,
                    limit: self.retirement_limit,
                });
            }
            previous.gate.close();
        }
        let scope = generation.scope.clone();
        let revision = generation.revision;
        let components = generation.plan.startup_order().to_vec();
        if let Some(previous) = state.active.insert(generation.scope.clone(), generation) {
            state.retired.push(previous);
        }
        state.record(
            CommitEvent {
                scope,
                revision,
                components,
                change: ScopeChange::Assembly,
            },
            self.event_capacity,
        );
        Ok(revision)
    }

    pub fn status(&self, scope: &str) -> ScopeStatus {
        self.state.lock().expect("kernel state").status(scope)
    }

    /// Start from the current committed snapshot and observe later revisions.
    pub fn subscribe(&self, scope: &str) -> (ScopeStatus, EventCursor) {
        let status = self.status(scope);
        let cursor = EventCursor {
            owner: Arc::downgrade(&self.identity),
            scope: scope.to_owned(),
            revision: status.revision,
        };
        (status, cursor)
    }

    /// Read pending commit notifications without running subscriber code in the kernel.
    pub fn poll_events(&self, cursor: &mut EventCursor) -> Result<EventBatch, EventError> {
        if !cursor
            .owner
            .upgrade()
            .is_some_and(|owner| Arc::ptr_eq(&self.identity, &owner))
        {
            return Err(EventError);
        }
        let state = self.state.lock().expect("kernel state");
        let Some(journal) = state.events.get(&cursor.scope) else {
            return Ok(EventBatch::Events(Vec::new()));
        };
        if journal
            .front()
            .is_some_and(|first| cursor.revision < first.revision - 1)
        {
            let status = state.status(&cursor.scope);
            cursor.revision = status.revision;
            return Ok(EventBatch::Resync(status));
        }
        let events: Vec<_> = journal
            .iter()
            .filter(|event| event.revision > cursor.revision)
            .cloned()
            .collect();
        if let Some(last) = events.last() {
            cursor.revision = last.revision;
        }
        Ok(EventBatch::Events(events))
    }

    pub fn service<S: Service>(&self, scope: &str) -> Option<ServiceHandle<S>> {
        let state = self.state.lock().expect("kernel state");
        let generation = state.active.get(scope)?;
        let binding = generation.bindings.get(&S::ID)?.upgrade()?;
        let component = binding.component();
        (binding.matches::<S>() && generation.provider_available(component).is_ok()).then(|| {
            ServiceHandle {
                generation: Arc::downgrade(generation),
                component,
                marker: std::marker::PhantomData,
            }
        })
    }

    /// Wait up to `budget` for retired calls to drain, then run ready cleanups.
    /// The budget applies to waiting for calls. Synchronous cleanup runs to completion.
    pub fn collect_retired(&self, budget: Duration) -> ReapReport {
        let retired = self.state.lock().expect("kernel state").retired.clone();
        let start = Instant::now();
        let mut cleaned = Vec::new();
        for generation in &retired {
            if generation
                .gate
                .wait_for_idle(budget.saturating_sub(start.elapsed()))
                && let Some(failures) = generation.finish()
            {
                let (task_failures, omitted_task_failures) = generation.gate.take_task_failures();
                cleaned.push(RetiredAssembly {
                    scope: generation.scope.clone(),
                    revision: generation.revision,
                    failures,
                    task_failures,
                    omitted_task_failures,
                });
                self.state
                    .lock()
                    .expect("kernel state")
                    .retired
                    .retain(|candidate| !Arc::ptr_eq(candidate, generation));
            }
        }
        let pending_retirements: Vec<_> = self
            .state
            .lock()
            .expect("kernel state")
            .retired
            .iter()
            .map(|generation| {
                let activity = generation.gate.state.lock().expect("call gate");
                PendingRetirement {
                    scope: generation.scope.clone(),
                    revision: generation.revision,
                    active_calls: activity.calls,
                    tasks: activity.tasks.values().cloned().collect(),
                }
            })
            .collect();
        ReapReport {
            cleaned,
            pending: pending_retirements.len(),
            pending_retirements,
        }
    }
}

impl Drop for Kernel {
    fn drop(&mut self) {
        let state = self.state.get_mut().expect("kernel state");
        for generation in state.active.values() {
            generation.gate.close();
        }
    }
}

/// A prepared assembly tied to a single runtime and base revision.
#[must_use = "drop the prepared assembly to discard it, or submit it to the kernel"]
pub struct Prepared {
    owner: Weak<()>,
    base_revision: u64,
    generation: Arc<Generation>,
}

pub(crate) struct Generation {
    scope: String,
    revision: u64,
    plan: Plan,
    pub(crate) bindings: Bindings,
    started: Mutex<Option<Vec<Started>>>,
    gate: Gate,
}

impl Generation {
    fn new_withdrawals(
        &self,
        available: &BTreeSet<&str>,
        activity: &Activity,
    ) -> Vec<&'static str> {
        self.plan
            .suspensions(available)
            .into_iter()
            .map(|item| item.component)
            .filter(|component| !activity.withdrawn.contains(component))
            .collect()
    }

    pub(crate) fn admit(&self, component: &'static str) -> Result<Admission<'_>, CallError> {
        self.gate.admit(component)
    }

    pub(crate) fn provider_available(&self, component: &'static str) -> Result<(), CallError> {
        self.gate
            .state
            .lock()
            .expect("call gate")
            .provider_available(component)
    }

    pub(crate) fn spawn_task(
        self: &Arc<Self>,
        component: &'static str,
        name: &str,
        task: impl for<'scope> FnOnce(TaskCancellation<'scope>) -> StartResult + Send + 'static,
    ) -> Result<(), CallError> {
        let id = {
            let mut state = self.gate.state.lock().expect("call gate");
            if state.closed {
                return Err(CallError::Retired);
            }
            state.provider_available(component)?;
            if state.tasks.len() == self.gate.task_limit {
                return Err(CallError::TaskLimit(self.gate.task_limit));
            }
            let id = state
                .next_task
                .checked_add(1)
                .ok_or_else(|| CallError::TaskStart("task identifiers exhausted".into()))?;
            state.next_task = id;
            state.tasks.insert(
                id,
                TaskInfo {
                    id,
                    component,
                    name: name.to_owned(),
                },
            );
            id
        };
        let lease = TaskLease {
            generation: self.clone(),
            id,
            component,
            failure: None,
        };
        std::thread::Builder::new()
            .spawn(move || lease.run(task))
            .map_err(|error| CallError::TaskStart(error.to_string()))?;
        Ok(())
    }

    fn finish(&self) -> Option<Vec<CleanupFailure>> {
        let started = self.started.lock().expect("started components").take()?;
        Some(stop(&self.bindings, started))
    }
}

impl Drop for Generation {
    fn drop(&mut self) {
        self.finish();
    }
}

fn stop(bindings: &Bindings, started: Vec<Started>) -> Vec<CleanupFailure> {
    let mut failures = Vec::new();
    for component in started.into_iter().rev() {
        let Started {
            manifest,
            bindings: published,
            cleanup,
        } = component;
        let id = manifest.id;
        for cleanup in cleanup.into_iter().rev() {
            if let Err(reason) = run_component(|| {
                cleanup(CallContext {
                    owner: &manifest,
                    bindings,
                    generation: None,
                })
            }) {
                failures.push(CleanupFailure {
                    component: id,
                    reason,
                });
            }
        }
        for service in published.into_values() {
            if let Err(reason) = run_component(|| {
                drop(service);
                Ok(())
            }) {
                failures.push(CleanupFailure {
                    component: id,
                    reason,
                });
            }
        }
    }
    failures
}

fn run_component(run: impl FnOnce() -> StartResult) -> Result<(), String> {
    match catch_unwind(AssertUnwindSafe(|| {
        run().map_err(|error| error.to_string())
    })) {
        Ok(result) => result,
        Err(payload) => {
            let panic_message = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("non-string panic");
            Err(format!("component panicked: {panic_message}"))
        }
    }
}

struct Gate {
    state: Mutex<Activity>,
    idle: Condvar,
    task_limit: usize,
}

#[derive(Default)]
struct Activity {
    closed: bool,
    calls: usize,
    withdrawn: BTreeSet<&'static str>,
    next_task: u64,
    tasks: BTreeMap<u64, TaskInfo>,
    task_failures: VecDeque<TaskFailure>,
    omitted_task_failures: usize,
}

impl Activity {
    fn busy(&self) -> bool {
        self.calls != 0 || !self.tasks.is_empty()
    }

    fn provider_available(&self, component: &'static str) -> Result<(), CallError> {
        if self.withdrawn.contains(component) {
            return Err(CallError::Withdrawn(component));
        }
        Ok(())
    }

    fn task_cancelled(&self, component: &'static str) -> bool {
        self.closed || self.withdrawn.contains(component)
    }
}

impl Gate {
    fn new(task_limit: usize) -> Self {
        Self {
            state: Mutex::new(Activity::default()),
            idle: Condvar::new(),
            task_limit,
        }
    }

    fn admit(&self, component: &'static str) -> Result<Admission<'_>, CallError> {
        let mut state = self.state.lock().expect("call gate");
        if state.closed {
            return Err(CallError::Retired);
        }
        state.provider_available(component)?;
        state.calls += 1;
        Ok(Admission(self))
    }

    fn close(&self) {
        self.state.lock().expect("call gate").closed = true;
        self.idle.notify_all();
    }

    fn wait_for_idle(&self, budget: Duration) -> bool {
        let state = self.state.lock().expect("call gate");
        let (state, _) = self
            .idle
            .wait_timeout_while(state, budget, |state| state.busy())
            .expect("call gate");
        !state.busy()
    }

    fn take_task_failures(&self) -> (Vec<TaskFailure>, usize) {
        let mut state = self.state.lock().expect("call gate");
        (
            state.task_failures.drain(..).collect(),
            state.omitted_task_failures,
        )
    }
}

pub(crate) struct Admission<'a>(&'a Gate);

impl Drop for Admission<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().expect("call gate");
        state.calls -= 1;
        if !state.busy() {
            self.0.idle.notify_all();
        }
    }
}

struct TaskLease {
    generation: Arc<Generation>,
    id: u64,
    component: &'static str,
    failure: Option<String>,
}

impl TaskLease {
    fn run(mut self, task: impl for<'scope> FnOnce(TaskCancellation<'scope>) -> StartResult) {
        self.failure = run_component(|| {
            task(TaskCancellation {
                gate: &self.generation.gate,
                component: self.component,
            })
        })
        .err();
    }
}

impl Drop for TaskLease {
    fn drop(&mut self) {
        let gate = &self.generation.gate;
        let mut state = gate.state.lock().expect("call gate");
        let task = state.tasks.remove(&self.id).expect("registered task");
        if let Some(reason) = self.failure.take() {
            if state.task_failures.len() == gate.task_limit {
                state.task_failures.pop_front();
                state.omitted_task_failures = state.omitted_task_failures.saturating_add(1);
            }
            state.task_failures.push_back(TaskFailure { task, reason });
        }
        if !state.busy() {
            gate.idle.notify_all();
        }
    }
}

/// A signal for cooperative cancellation when the owner is withdrawn or its assembly retires.
pub struct TaskCancellation<'a> {
    gate: &'a Gate,
    component: &'static str,
}

impl TaskCancellation<'_> {
    pub fn is_cancelled(&self) -> bool {
        self.gate
            .state
            .lock()
            .expect("call gate")
            .task_cancelled(self.component)
    }

    /// Return whether cancellation was requested before the waiting budget expired.
    pub fn wait(&self, budget: Duration) -> bool {
        let state = self.gate.state.lock().expect("call gate");
        let (state, _) = self
            .gate
            .idle
            .wait_timeout_while(state, budget, |state| !state.task_cancelled(self.component))
            .expect("call gate");
        state.task_cancelled(self.component)
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct ScopeStatus {
    pub revision: u64,
    pub components: Vec<&'static str>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct CleanupFailure {
    pub component: &'static str,
    pub reason: String,
}

#[derive(Debug, Eq, PartialEq)]
pub struct RetiredAssembly {
    pub scope: String,
    pub revision: u64,
    pub failures: Vec<CleanupFailure>,
    pub task_failures: Vec<TaskFailure>,
    pub omitted_task_failures: usize,
}

#[derive(Debug, Eq, PartialEq)]
pub struct ReapReport {
    pub cleaned: Vec<RetiredAssembly>,
    pub pending: usize,
    pub pending_retirements: Vec<PendingRetirement>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskInfo {
    pub id: u64,
    pub component: &'static str,
    pub name: String,
}

#[derive(Debug, Eq, PartialEq)]
pub struct TaskFailure {
    pub task: TaskInfo,
    pub reason: String,
}

#[derive(Debug, Eq, PartialEq)]
pub struct PendingRetirement {
    pub scope: String,
    pub revision: u64,
    pub active_calls: usize,
    pub tasks: Vec<TaskInfo>,
}

#[derive(Debug, Eq, PartialEq)]
pub enum PrepareError {
    Plan(AssemblyError),
    Unavailable(&'static str),
    Component {
        id: &'static str,
        reason: String,
        cleanup: Vec<CleanupFailure>,
    },
    RevisionExhausted,
}

impl fmt::Display for PrepareError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plan(error) => error.fmt(f),
            Self::Unavailable(id) => write!(f, "component {id} is currently unavailable"),
            Self::Component {
                id,
                reason,
                cleanup,
            } => {
                write!(
                    f,
                    "component {id} failed to start: {reason} ({} cleanup failures)",
                    cleanup.len()
                )
            }
            Self::RevisionExhausted => f.write_str("the scope has no remaining revision numbers"),
        }
    }
}

impl Error for PrepareError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Plan(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum CommitError {
    ForeignKernel,
    Stale { expected: u64, current: u64 },
    Unavailable(&'static str),
    RetirementBacklog { pending: usize, limit: usize },
}

impl fmt::Display for CommitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ForeignKernel => f.write_str("the assembly was prepared by a different kernel"),
            Self::Stale { expected, current } => write!(
                f,
                "expected revision {expected}, but the active revision is {current}"
            ),
            Self::Unavailable(id) => write!(f, "component {id} is currently unavailable"),
            Self::RetirementBacklog { pending, limit } => write!(
                f,
                "scope has {pending} retired assemblies waiting for cleanup (limit {limit})"
            ),
        }
    }
}

impl Error for CommitError {}

#[derive(Debug, Eq, PartialEq)]
pub struct ReconcileReport {
    pub revision: u64,
    pub suspended: Vec<Suspension>,
}

#[derive(Debug, Eq, PartialEq)]
pub enum ReconcileError {
    Prepare(PrepareError),
    Commit(CommitError),
}

impl fmt::Display for ReconcileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Prepare(error) => error.fmt(f),
            Self::Commit(error) => error.fmt(f),
        }
    }
}

impl Error for ReconcileError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Prepare(error) => Some(error),
            Self::Commit(error) => Some(error),
        }
    }
}
