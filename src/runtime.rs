use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::error::Error;
use std::fmt;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};

use crate::message::Messages;
use crate::resource::{Owners, Resources};
use crate::service::{Binding, Bindings, Started};
use crate::task::{InstanceId, TaskOwner, TaskPool};
use crate::{
    AssemblyError, CallError, Catalog, CommitEvent, ComponentEvents, EventBatch, EventCursor,
    EventError, Manifest, MessageError, Plan, ScopeChange, Service, ServiceHandle, ServiceId,
    StartContext, StartResult, Suspension, TaskCancellation,
};

type Start = Box<dyn for<'a> Fn(&mut StartContext<'a>) -> StartResult + Send + Sync>;

#[derive(Default)]
pub struct KernelBuilder {
    catalog: Catalog,
    startup: BTreeMap<&'static str, Start>,
    event_capacity: Option<NonZeroUsize>,
    message_capacity: Option<NonZeroUsize>,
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

    /// Number of messages retained per topic and scope. Defaults to 32.
    pub fn message_capacity(&mut self, capacity: NonZeroUsize) -> &mut Self {
        self.message_capacity = Some(capacity);
        self
    }

    /// Maximum number of live background tasks per scope. Defaults to 64.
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
            state: Arc::new(Mutex::new(State::new(
                self.message_capacity.map_or(32, NonZeroUsize::get),
            ))),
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
    state: Arc<Mutex<State>>,
}

pub(crate) struct State {
    active: BTreeMap<String, Arc<Generation>>,
    retired: Vec<Retirement>,
    events: BTreeMap<String, VecDeque<CommitEvent>>,
    availability: BTreeMap<String, BTreeSet<&'static str>>,
    pub(crate) messages: Messages,
    pub(crate) events_changed: Arc<Condvar>,
}

impl State {
    fn new(message_capacity: usize) -> Self {
        Self {
            active: BTreeMap::new(),
            retired: Vec::new(),
            events: BTreeMap::new(),
            availability: BTreeMap::new(),
            messages: Messages::new(message_capacity),
            events_changed: Arc::new(Condvar::new()),
        }
    }

    fn preparation(&self, scope: &str, plan: &Plan, task_limit: usize) -> Preparation {
        let mut resources = Resources::new(plan.startup_order().to_vec());
        let task_pool = if let Some(previous) = self.active.get(scope) {
            let activity = previous.gate.state.lock().expect("call gate");
            let previous_resources = previous.resources.lock().expect("assembly resources");
            resources.reuse(
                previous_resources.as_ref().expect("active resources"),
                plan,
                &previous.plan,
                &activity.withdrawn,
            );
            previous.task_pool.clone()
        } else {
            Arc::new(TaskPool::new(task_limit))
        };
        Preparation {
            base_revision: self.revision(scope),
            resources,
            task_pool,
        }
    }

    pub(crate) fn admit(
        &self,
        scope: &str,
        service: ServiceId,
        expected: &Weak<Binding>,
    ) -> Result<Admission, CallError> {
        let generation = self.active.get(scope).ok_or(CallError::Retired)?;
        let binding = generation
            .bindings
            .get(&service)
            .filter(|binding| binding.ptr_eq(expected))
            .and_then(Weak::upgrade)
            .ok_or(CallError::Retired)?;
        generation.admit(binding.component())
    }

    pub(crate) fn check_event_access(&self, events: &ComponentEvents) -> Result<u64, MessageError> {
        let id = events.manifest.id;
        let generation = self
            .active
            .get(events.scope.as_ref())
            .filter(|generation| {
                generation
                    .owners
                    .get(id)
                    .is_some_and(|owner| Arc::ptr_eq(owner, &events.owner))
            })
            .ok_or(MessageError::Inactive(id))?;
        generation
            .gate
            .state
            .lock()
            .expect("call gate")
            .check_open(id)
            .map_err(|error| match error {
                CallError::Withdrawn(_) => MessageError::Withdrawn(id),
                _ => MessageError::Inactive(id),
            })?;
        Ok(self.revision(&events.scope))
    }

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
        self.events_changed.notify_all();
    }

    pub(crate) fn poll_scope_events(&self, scope: &str, revision: &mut u64) -> EventBatch {
        let Some(journal) = self.events.get(scope) else {
            return EventBatch::Events(Vec::new());
        };
        if journal
            .front()
            .is_some_and(|first| *revision < first.revision - 1)
        {
            let status = self.status(scope);
            *revision = status.revision;
            return EventBatch::Resync(status);
        }
        let events: Vec<_> = journal
            .iter()
            .filter(|event| event.revision > *revision)
            .cloned()
            .collect();
        if let Some(last) = events.last() {
            *revision = last.revision;
        }
        EventBatch::Events(events)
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
                generation.withdraw(&mut activity, &withdrawn);
            }
            withdrawn
        } else {
            Vec::new()
        };
        for generation in self
            .retired
            .iter()
            .map(|retired| &retired.generation)
            .filter(|generation| generation.scope == scope)
        {
            let mut activity = generation.gate.state.lock().expect("call gate");
            let withdrawn = generation.new_withdrawals(&available, &activity);
            generation.withdraw(&mut activity, &withdrawn);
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
        let preparation = {
            let state = self.state.lock().expect("kernel state");
            if let Some(id) = state.unavailable(scope, &plan) {
                return Err(PrepareError::Unavailable(id));
            }
            state.preparation(scope, &plan, self.task_limit)
        };
        self.prepare_plan(scope, plan, preparation)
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
        let (target, suspended, preparation) = {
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
            if unchanged {
                return Ok(ReconcileReport {
                    revision: state.revision(scope),
                    suspended,
                });
            }
            let preparation = state.preparation(scope, &target, self.task_limit);
            (target, suspended, preparation)
        };
        let prepared = self
            .prepare_plan(scope, target, preparation)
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
        preparation: Preparation,
    ) -> Result<Prepared, PrepareError> {
        let Preparation {
            base_revision,
            mut resources,
            task_pool,
        } = preparation;
        let revision = base_revision
            .checked_add(1)
            .ok_or(PrepareError::RevisionExhausted)?;
        let event_scope: Arc<str> = Arc::from(scope);
        for &id in plan.startup_order() {
            if resources.contains(id) {
                continue;
            }
            let manifest = Arc::new(
                self.catalog
                    .manifest(id)
                    .expect("registered component")
                    .clone(),
            );
            let mut component = Started::new(manifest.clone());
            let events = ComponentEvents {
                state: Arc::downgrade(&self.state),
                scope: event_scope.clone(),
                owner: Arc::new(TaskOwner::new(id, revision)),
                manifest: manifest.clone(),
            };
            let start = &self.startup[id];
            let result = run_component(|| {
                start(&mut StartContext {
                    bindings: &resources.bindings,
                    component: &mut component,
                    events: &events,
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
            resources.start(component, events.owner);
            if let Err(reason) = result {
                return Err(PrepareError::Component {
                    id,
                    reason,
                    cleanup: resources.finish(),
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
                bindings: resources.bindings.clone(),
                owners: resources.owners(),
                resources: Mutex::new(Some(resources)),
                task_pool,
                gate: Gate::default(),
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
        if state.active.contains_key(&generation.scope) {
            let pending = state
                .retired
                .iter()
                .filter(|retired| retired.generation.scope == generation.scope)
                .count();
            if pending >= self.retirement_limit {
                return Err(CommitError::RetirementBacklog {
                    pending,
                    limit: self.retirement_limit,
                });
            }
        }
        let scope = generation.scope.clone();
        let revision = generation.revision;
        let components = generation.plan.startup_order().to_vec();
        if let Some(previous) = state
            .active
            .insert(generation.scope.clone(), generation.clone())
        {
            state.retired.push(Retirement::new(previous, &generation));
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
        Ok(self
            .state
            .lock()
            .expect("kernel state")
            .poll_scope_events(&cursor.scope, &mut cursor.revision))
    }

    pub fn service<S: Service>(&self, scope: &str) -> Option<ServiceHandle<S>> {
        let state = self.state.lock().expect("kernel state");
        let generation = state.active.get(scope)?;
        let expected = generation.bindings.get(&S::ID)?;
        let binding = expected.upgrade()?;
        (binding.matches::<S>() && generation.provider_available(binding.component()).is_ok()).then(
            || ServiceHandle {
                state: Arc::downgrade(&self.state),
                scope: scope.to_owned(),
                expected: expected.clone(),
                marker: std::marker::PhantomData,
            },
        )
    }

    /// Wait up to `budget` for retired calls to drain, then run ready cleanups.
    /// The budget applies to waiting for calls and tasks. Instances still held
    /// by another view remain pending. Synchronous cleanup runs to completion.
    pub fn collect_retired(&self, budget: Duration) -> ReapReport {
        let retired = self.state.lock().expect("kernel state").retired.clone();
        let start = Instant::now();
        let mut cleaned = Vec::new();
        for retired in &retired {
            let generation = &retired.generation;
            if generation
                .gate
                .wait_for_idle(budget.saturating_sub(start.elapsed()))
                && generation
                    .task_pool
                    .wait_for_idle(&retired.owners, budget.saturating_sub(start.elapsed()))
                && let Some(failures) = generation.finish(&retired.owners)
            {
                let (task_failures, omitted_task_failures) =
                    generation.task_pool.take_failures(&retired.owners);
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
                    .retain(|candidate| !Arc::ptr_eq(&candidate.generation, generation));
            }
        }
        let pending_retirements: Vec<_> = self
            .state
            .lock()
            .expect("kernel state")
            .retired
            .iter()
            .map(|retired| {
                let generation = &retired.generation;
                let activity = generation.gate.state.lock().expect("call gate");
                PendingRetirement {
                    scope: generation.scope.clone(),
                    revision: generation.revision,
                    active_calls: activity.calls,
                    tasks: generation.task_pool.pending(&retired.owners),
                    retained_components: generation.retained(&retired.owners),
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
        let state = self.state.lock().expect("kernel state");
        for generation in state.active.values() {
            generation.gate.close();
            generation
                .task_pool
                .cancel(generation.owners.values().map(Arc::as_ref));
        }
        state.events_changed.notify_all();
    }
}

/// A prepared assembly tied to a single runtime and base revision.
#[must_use = "drop the prepared assembly to discard it, or submit it to the kernel"]
pub struct Prepared {
    owner: Weak<()>,
    base_revision: u64,
    generation: Arc<Generation>,
}

struct Preparation {
    base_revision: u64,
    resources: Resources,
    task_pool: Arc<TaskPool>,
}

#[derive(Clone)]
struct Retirement {
    generation: Arc<Generation>,
    owners: BTreeSet<InstanceId>,
}

impl Retirement {
    fn new(generation: Arc<Generation>, replacement: &Generation) -> Self {
        generation.gate.close();
        let removed: Vec<_> = generation
            .owners
            .iter()
            .filter(|&(id, owner)| {
                replacement
                    .owners
                    .get(id)
                    .is_none_or(|new| !Arc::ptr_eq(owner, new))
            })
            .map(|(_, owner)| owner.as_ref())
            .collect();
        generation.task_pool.cancel(removed.iter().copied());
        let owners = removed.into_iter().map(|owner| owner.id).collect();
        Self { generation, owners }
    }
}

pub(crate) struct Generation {
    scope: String,
    revision: u64,
    plan: Plan,
    pub(crate) bindings: Bindings,
    resources: Mutex<Option<Resources>>,
    owners: Owners,
    task_pool: Arc<TaskPool>,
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

    fn withdraw(&self, activity: &mut Activity, components: &[&'static str]) {
        activity.withdrawn.extend(components.iter().copied());
        self.task_pool
            .cancel(components.iter().map(|id| self.owners[id].as_ref()));
    }

    fn admit(self: &Arc<Self>, component: &'static str) -> Result<Admission, CallError> {
        let mut activity = self.gate.state.lock().expect("call gate");
        activity.check_open(component)?;
        activity.calls += 1;
        Ok(Admission(self.clone()))
    }

    pub(crate) fn provider_available(&self, component: &'static str) -> Result<(), CallError> {
        self.gate
            .state
            .lock()
            .expect("call gate")
            .provider_available(component)
    }

    pub(crate) fn spawn_task(
        &self,
        component: &'static str,
        name: &str,
        task: impl for<'scope> FnOnce(TaskCancellation<'scope>) -> StartResult + Send + 'static,
    ) -> Result<(), CallError> {
        let (ticket, pinned) = {
            let activity = self.gate.state.lock().expect("call gate");
            activity.check_open(component)?;
            let ticket = self.task_pool.add(&self.owners[component], name)?;
            let resources = self.resources.lock().expect("assembly resources");
            (
                ticket,
                resources
                    .as_ref()
                    .expect("open resources")
                    .pin(&self.plan, component),
            )
        };
        ticket.spawn(pinned, task)
    }

    fn retained(&self, owners: &BTreeSet<InstanceId>) -> Vec<&'static str> {
        let resources = self.resources.lock().expect("assembly resources");
        resources
            .as_ref()
            .map_or_else(Vec::new, |resources| resources.retained(owners))
    }

    fn finish(&self, owners: &BTreeSet<InstanceId>) -> Option<Vec<CleanupFailure>> {
        let mut resources = {
            let mut slot = self.resources.lock().expect("assembly resources");
            // Retired instances cannot gain new owners. A private candidate
            // or an older view can still hold its original ownership pins.
            if !slot.as_ref()?.retained(owners).is_empty() {
                return None;
            }
            slot.take().expect("resources checked above")
        };
        Some(resources.finish())
    }
}

pub(crate) fn run_component(run: impl FnOnce() -> StartResult) -> Result<(), String> {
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

#[derive(Default)]
struct Gate {
    state: Mutex<Activity>,
    idle: Condvar,
}

#[derive(Default)]
struct Activity {
    closed: bool,
    calls: usize,
    withdrawn: BTreeSet<&'static str>,
}

impl Activity {
    fn check_open(&self, component: &'static str) -> Result<(), CallError> {
        if self.closed {
            return Err(CallError::Retired);
        }
        self.provider_available(component)
    }

    fn provider_available(&self, component: &'static str) -> Result<(), CallError> {
        if self.withdrawn.contains(component) {
            return Err(CallError::Withdrawn(component));
        }
        Ok(())
    }
}

impl Gate {
    fn close(&self) {
        self.state.lock().expect("call gate").closed = true;
        self.idle.notify_all();
    }

    fn wait_for_idle(&self, budget: Duration) -> bool {
        let state = self.state.lock().expect("call gate");
        let (state, _) = self
            .idle
            .wait_timeout_while(state, budget, |state| state.calls != 0)
            .expect("call gate");
        state.calls == 0
    }
}

pub(crate) struct Admission(Arc<Generation>);

impl Admission {
    pub(crate) fn generation(&self) -> &Arc<Generation> {
        &self.0
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        let gate = &self.0.gate;
        let mut state = gate.state.lock().expect("call gate");
        state.calls -= 1;
        if state.calls == 0 {
            gate.idle.notify_all();
        }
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
    pub retained_components: Vec<&'static str>,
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
