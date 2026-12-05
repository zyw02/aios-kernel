use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::error::Error;
use std::fmt;
use std::future::poll_fn;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex, RwLock, Weak};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use crate::availability::{Availability, AvailabilityBasis};
use crate::component_batch::{Factory, FactoryRegistration, FactoryStart};
use crate::configuration::{Configuration, Configurations};
use crate::exclusive::{ExclusiveLease, ExclusiveResources};
use crate::message::{
    EventInterest, EventWaits, MessageLimits, Messages, WaitRegistration, WakeBatch,
};
use crate::preparation_cancellation::PreparationAttempt;
use crate::quota::{InstancePermits, Permit, Quota, ScopeLimits};
use crate::resource::{Owners, Resources};
use crate::service::{Binding, Bindings, Started};
use crate::task::{
    AsyncTask, AsyncTaskExecutor, InstanceId, PendingTasks, TaskOwner, TaskPool, TaskTicket,
};
use crate::{
    AssemblyError, AvailabilityError, AvailabilityObservation, CallError, Catalog, CommitEvent,
    ComponentBatch, ComponentEvents, ComponentInstance, ComponentSelection, ComponentState,
    EventBatch, EventCursor, EventError, EventWaitError, ExclusiveResourceConflict,
    ExclusiveResourceFailure, Manifest, MessageError, Plan, PreparationCancellation,
    RegisteredService, RegistrySnapshot, ScopeChange, ScopePhase, Service, ServiceFuture,
    ServiceHandle, ServiceKey, StaleRegistry, StartContext, StartResult, Suspension, TaskContext,
    UnregisterError,
};

struct ResolvedSelection {
    plan: Plan,
    configurations: Arc<Configurations>,
    catalog: Arc<Catalog>,
    factories: BTreeMap<&'static str, Factory>,
}

impl ResolvedSelection {
    fn filter_available(self, availability: &Availability) -> (Self, Vec<Suspension>) {
        let Some(usable) = availability.usable() else {
            return (self, Vec::new());
        };
        let (plan, suspended) = self.plan.resolve_available(usable);
        (
            Self {
                plan,
                configurations: self.configurations,
                catalog: self.catalog,
                factories: self.factories,
            },
            suspended,
        )
    }
}

enum ReconcileAvailability<'a> {
    Report {
        scope: &'a str,
        available: &'a [&'a str],
    },
    Recorded(&'a RegistrySnapshot),
}

fn unconfigured<'a>(selected: &[&'a str]) -> Vec<ComponentSelection<'a>> {
    selected
        .iter()
        .copied()
        .map(ComponentSelection::new)
        .collect()
}

fn poll_synchronous<T>(operation: impl Future<Output = T>) -> T {
    let mut operation = std::pin::pin!(operation);
    match operation
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(result) => result,
        Poll::Pending => unreachable!("synchronous preparation suspended"),
    }
}

#[derive(Default)]
pub struct KernelBuilder {
    components: ComponentBatch,
    default_scope_limits: ScopeLimits,
    kernel_call_limit: Option<NonZeroUsize>,
    kernel_task_limit: Option<NonZeroUsize>,
    kernel_instance_limit: Option<NonZeroUsize>,
    async_task_executor: Option<Arc<AsyncTaskExecutor>>,
    scope_limit: Option<NonZeroUsize>,
    preparation_limit: Option<NonZeroUsize>,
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
        self.components.register(manifest, start)
    }

    /// Register a native component whose factory requires typed configuration.
    pub fn register_configured<C: Send + Sync + 'static>(
        &mut self,
        manifest: Manifest,
        start: impl for<'a> Fn(&mut StartContext<'a>, &C) -> StartResult + Send + Sync + 'static,
    ) -> Result<(), AssemblyError> {
        self.components.register_configured(manifest, start)
    }

    pub fn register_async(
        &mut self,
        manifest: Manifest,
        start: impl for<'call, 'context> Fn(
            &'call mut StartContext<'context>,
        ) -> ServiceFuture<'call, StartResult>
        + Send
        + Sync
        + 'static,
    ) -> Result<(), AssemblyError> {
        self.components.register_async(manifest, start)
    }

    pub fn register_configured_async<C: Send + Sync + 'static>(
        &mut self,
        manifest: Manifest,
        start: impl for<'call, 'context> Fn(
            &'call mut StartContext<'context>,
            &'call C,
        ) -> ServiceFuture<'call, StartResult>
        + Send
        + Sync
        + 'static,
    ) -> Result<(), AssemblyError> {
        self.components.register_configured_async(manifest, start)
    }

    /// Number of recent commit events retained for each scope. Defaults to 32.
    pub fn event_capacity(&mut self, capacity: NonZeroUsize) -> &mut Self {
        self.default_scope_limits.lifecycle_history = capacity;
        self
    }

    /// Number of messages retained per topic and scope. Defaults to 32.
    pub fn message_capacity(&mut self, capacity: NonZeroUsize) -> &mut Self {
        self.default_scope_limits.messages_per_topic = capacity;
        self
    }

    /// Total messages retained across topics in one scope. Defaults to 256.
    pub fn scope_message_limit(&mut self, limit: NonZeroUsize) -> &mut Self {
        self.default_scope_limits.message_history = limit;
        self
    }

    /// Limit the accounted payload size retained across topics in one scope.
    /// Subscriber-held payloads and journal metadata are outside this budget.
    pub fn scope_message_bytes(&mut self, limit: NonZeroUsize) -> &mut Self {
        self.default_scope_limits.message_history_bytes = Some(limit);
        self
    }

    /// Maximum registered asynchronous event waits per scope. Defaults to 64.
    pub fn async_event_wait_limit(&mut self, limit: NonZeroUsize) -> &mut Self {
        self.default_scope_limits.async_event_waits = limit;
        self
    }

    /// Limit concurrent top-level service calls across every scope.
    pub fn kernel_call_limit(&mut self, limit: NonZeroUsize) -> &mut Self {
        self.kernel_call_limit = Some(limit);
        self
    }

    /// Limit concurrent top-level service calls in each scope, across revisions.
    pub fn scope_call_limit(&mut self, limit: NonZeroUsize) -> &mut Self {
        self.default_scope_limits.concurrent_calls = Some(limit);
        self
    }

    /// Maximum number of reserved and running tasks per scope. Defaults to 64.
    pub fn task_limit(&mut self, limit: NonZeroUsize) -> &mut Self {
        self.default_scope_limits.background_tasks = limit;
        self
    }

    /// Limit reserved and running background tasks across all scopes.
    pub fn kernel_task_limit(&mut self, limit: NonZeroUsize) -> &mut Self {
        self.kernel_task_limit = Some(limit);
        self
    }

    /// Limit reserved and live component instances in implicitly opened scopes.
    pub fn scope_instance_limit(&mut self, limit: NonZeroUsize) -> &mut Self {
        self.default_scope_limits.component_instances = Some(limit);
        self
    }

    /// Limit reserved and live component instances across all product scopes.
    pub fn kernel_instance_limit(&mut self, limit: NonZeroUsize) -> &mut Self {
        self.kernel_instance_limit = Some(limit);
        self
    }

    /// Maximum number of assemblies waiting for cleanup per scope. Defaults to 8.
    pub fn retirement_limit(&mut self, limit: NonZeroUsize) -> &mut Self {
        self.default_scope_limits.retired_assemblies = limit;
        self
    }

    /// Maximum number of open or draining scopes. Defaults to 256.
    pub fn scope_limit(&mut self, limit: NonZeroUsize) -> &mut Self {
        self.scope_limit = Some(limit);
        self
    }

    /// Maximum number of private preparations across the kernel. Defaults to 32.
    pub fn preparation_limit(&mut self, limit: NonZeroUsize) -> &mut Self {
        self.preparation_limit = Some(limit);
        self
    }

    /// Maximum number of private preparations in one scope. Defaults to 4.
    pub fn scope_preparation_limit(&mut self, limit: NonZeroUsize) -> &mut Self {
        self.default_scope_limits.preparations = limit;
        self
    }

    /// Dispatch managed asynchronous work to the host's executor. Dispatch
    /// runs outside runtime locks and may immediately poll the task. Dispatch
    /// should return promptly and leave pending work to the executor. An
    /// executor that cannot keep the task must drop it to release its slot.
    pub fn async_task_executor(
        &mut self,
        dispatch: impl Fn(ServiceFuture<'static, ()>) + Send + Sync + 'static,
    ) -> &mut Self {
        self.async_task_executor = Some(Arc::new(dispatch));
        self
    }

    pub fn build(self) -> Kernel {
        Kernel {
            components: RwLock::new(Arc::new(self.components)),
            identity: Arc::new(()),
            exclusive: ExclusiveResources::default(),
            instance_quota: self.kernel_instance_limit.map(Quota::new),
            scope_limit: self.scope_limit.map_or(256, NonZeroUsize::get),
            preparation_limit: self.preparation_limit.map_or(32, NonZeroUsize::get),
            state: Arc::new(Mutex::new(State {
                default_scope_limits: self.default_scope_limits,
                task_quota: self.kernel_task_limit.map(Quota::new),
                async_task_executor: self.async_task_executor,
                call_quota: self.kernel_call_limit.map(Quota::new),
                scopes: BTreeMap::new(),
                preparing: 0,
                events_changed: Arc::new(Condvar::new()),
            })),
        }
    }
}

/// A native component runtime with an independent committed assembly per scope.
pub struct Kernel {
    components: RwLock<Arc<ComponentBatch>>,
    identity: Arc<()>,
    exclusive: ExclusiveResources,
    instance_quota: Option<Arc<Quota>>,
    scope_limit: usize,
    preparation_limit: usize,
    state: Arc<Mutex<State>>,
}

pub(crate) struct State {
    scopes: BTreeMap<String, Scope>,
    default_scope_limits: ScopeLimits,
    task_quota: Option<Arc<Quota>>,
    async_task_executor: Option<Arc<AsyncTaskExecutor>>,
    call_quota: Option<Arc<Quota>>,
    preparing: usize,
    pub(crate) events_changed: Arc<Condvar>,
}

impl State {
    fn scope_or_insert(&mut self, name: &str, limit: usize) -> Result<&mut Scope, PrepareError> {
        let full = self.scopes.len() == limit;
        let scope = match self.scopes.entry(name.to_owned()) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) if !full => entry.insert(Scope::new(
                self.default_scope_limits,
                self.task_quota.clone(),
                self.async_task_executor.clone(),
                false,
            )),
            std::collections::btree_map::Entry::Vacant(_) => {
                return Err(PrepareError::ScopeLimit(limit));
            }
        };
        Ok(scope)
    }

    pub(crate) fn admit(
        &self,
        scope: &str,
        service: ServiceKey,
        expected: &Weak<Binding>,
    ) -> Result<Admission, CallError> {
        let scope = self.scopes.get(scope).ok_or(CallError::Retired)?;
        let generation = scope.active.as_ref().ok_or(CallError::Retired)?;
        let binding = generation
            .bindings
            .services
            .get(&service)
            .filter(|binding| binding.ptr_eq(expected))
            .and_then(Weak::upgrade)
            .ok_or(CallError::Retired)?;
        generation.admit(
            binding.component(),
            scope.call_quota.as_ref(),
            self.call_quota.as_ref(),
        )
    }

    pub(crate) fn admit_task(&self, owner: &TaskOwner) -> Result<Admission, CallError> {
        let scope = self
            .scopes
            .get(owner.scope.as_ref())
            .ok_or(CallError::Retired)?;
        let generation = scope.generation_for(owner).ok_or(CallError::Retired)?;
        generation.admit(
            owner.id.component,
            scope.call_quota.as_ref(),
            self.call_quota.as_ref(),
        )
    }

    pub(crate) fn event_scope(&self, events: &ComponentEvents) -> Result<&Scope, MessageError> {
        let scope = self
            .scopes
            .get(events.owner.scope.as_ref())
            .ok_or(MessageError::Inactive(events.owner.id.component))?;
        scope.check_event_access(&events.owner)?;
        Ok(scope)
    }

    pub(crate) fn event_scope_mut(
        &mut self,
        events: &ComponentEvents,
    ) -> Result<&mut Scope, MessageError> {
        let scope = self
            .scopes
            .get_mut(events.owner.scope.as_ref())
            .ok_or(MessageError::Inactive(events.owner.id.component))?;
        scope.check_event_access(&events.owner)?;
        Ok(scope)
    }

    pub(crate) fn remove_event_wait(&mut self, scope: &str, identity: &Arc<()>) -> Option<Waker> {
        self.scopes.get_mut(scope)?.event_waits.remove(identity)
    }

    pub(crate) fn report_critical_task_failure(
        &mut self,
        name: &str,
        owner: &Arc<TaskOwner>,
        failure: TaskFailure,
        wakes: &mut WakeBatch,
    ) {
        if let Some(scope) = self.scopes.get_mut(name)
            && scope.withdraw_failed_instance(name, owner, failure, wakes)
        {
            scope.event_waits.wake_revision(wakes);
            self.events_changed.notify_all();
        }
    }
}

pub(crate) struct Scope {
    identity: Arc<()>,
    phase: ScopePhase,
    limits: ScopeLimits,
    explicitly_opened: bool,
    active: Option<Arc<Generation>>,
    retired: Vec<Retirement>,
    events: VecDeque<CommitEvent>,
    availability: Availability,
    observations_issued: u64,
    observations_applied: u64,
    preparing: usize,
    preparations_issued: u64,
    preparing_components: BTreeMap<&'static str, usize>,
    startup_waiters: Vec<StartupWaiter>,
    task_pool: Arc<TaskPool>,
    call_quota: Option<Arc<Quota>>,
    instance_quota: Arc<Quota>,
    pub(crate) messages: Messages,
    pub(crate) event_waits: EventWaits,
}

impl Scope {
    fn new(
        limits: ScopeLimits,
        kernel_task_quota: Option<Arc<Quota>>,
        async_task_executor: Option<Arc<AsyncTaskExecutor>>,
        explicitly_opened: bool,
    ) -> Self {
        Self {
            identity: Arc::new(()),
            phase: ScopePhase::Open,
            limits,
            explicitly_opened,
            active: None,
            retired: Vec::new(),
            events: VecDeque::new(),
            availability: Availability::default(),
            observations_issued: 0,
            observations_applied: 0,
            preparing: 0,
            preparations_issued: 0,
            preparing_components: BTreeMap::new(),
            startup_waiters: Vec::new(),
            task_pool: Arc::new(TaskPool::new(
                limits.background_tasks.get(),
                kernel_task_quota,
                async_task_executor,
            )),
            call_quota: limits.concurrent_calls.map(Quota::new),
            instance_quota: Quota::new(limits.component_instances.unwrap_or(NonZeroUsize::MAX)),
            messages: Messages::new(MessageLimits {
                per_topic: limits.messages_per_topic.get(),
                per_scope: limits.message_history.get(),
                payload_bytes: limits.message_history_bytes.map(NonZeroUsize::get),
            }),
            event_waits: EventWaits::new(limits.async_event_waits.get()),
        }
    }

    fn check_open(&self, name: &str) -> Result<(), PrepareError> {
        if self.phase != ScopePhase::Open {
            return Err(PrepareError::ScopeClosing(name.to_owned()));
        }
        Ok(())
    }

    fn check_preparation(
        &self,
        name: &str,
        base_revision: u64,
        availability: &AvailabilityBasis,
    ) -> Result<(), PrepareError> {
        self.check_open(name)?;
        if let Some(id) = self.availability.changed_component(availability) {
            return Err(PrepareError::AvailabilityChanged(id));
        }
        let current = self.revision();
        if current != base_revision {
            return Err(PrepareError::Stale {
                expected: base_revision,
                current,
            });
        }
        Ok(())
    }

    fn ready_to_purge(&self) -> bool {
        self.phase == ScopePhase::Closing && self.preparing == 0 && self.retired.is_empty()
    }

    fn has_event_identity(&self) -> bool {
        self.explicitly_opened || self.revision() != 0 || self.phase != ScopePhase::Open
    }

    fn bind_event_cursor(&self, expected: &mut Option<Weak<()>>) -> Result<(), EventError> {
        if expected.is_some() || self.has_event_identity() {
            let incarnation = Arc::downgrade(&self.identity);
            let expected = expected.get_or_insert_with(|| incarnation.clone());
            if !expected.ptr_eq(&incarnation) || self.phase != ScopePhase::Open {
                return Err(EventError::ScopeClosed);
            }
        }
        Ok(())
    }

    fn holds_component(&self, id: &str) -> bool {
        self.preparing_components.contains_key(id)
            || self
                .active
                .iter()
                .chain(self.retired.iter().map(|retired| &retired.generation))
                .any(|generation| generation.plan.dependencies(id).is_some())
    }

    fn matches_registry(&self, snapshot: &RegistrySnapshot) -> bool {
        self.matches_revision(snapshot.revision, &snapshot.incarnation)
    }

    fn matches_revision(&self, revision: u64, incarnation: &Weak<()>) -> bool {
        self.phase == ScopePhase::Open
            && self.revision() == revision
            && self.matches_incarnation(incarnation)
    }

    fn matches_observed_scope(&self, incarnation: &Weak<()>) -> bool {
        self.phase != ScopePhase::Purging && self.matches_incarnation(incarnation)
    }

    fn matches_incarnation(&self, incarnation: &Weak<()>) -> bool {
        incarnation.ptr_eq(&Arc::downgrade(&self.identity))
    }

    fn close(&mut self, wakes: &mut WakeBatch) -> ScopeClosure {
        if self.phase == ScopePhase::Open {
            self.phase = ScopePhase::Closing;
            self.wake_startups(wakes);
            if let Some(active) = self.active.take() {
                self.retired.push(Retirement::new(active, None, wakes));
            }
        }
        ScopeClosure::Draining {
            preparations: self.preparing,
            retirements: self.retired.len(),
        }
    }

    fn preparation(
        &self,
        selection: &ResolvedSelection,
        availability: AvailabilityBasis,
        permit: PreparationPermit,
    ) -> Preparation {
        let mut resources = Resources::new(
            selection.plan.startup_order().to_vec(),
            selection.plan.routes.clone(),
        );
        if let Some(previous) = &self.active {
            let activity = previous.gate.state.lock().expect("call gate");
            let previous_resources = previous.resources.lock().expect("assembly resources");
            resources.reuse(
                previous_resources.as_ref().expect("active resources"),
                &selection.plan,
                &previous.plan,
                &activity.withdrawn,
                &selection.configurations,
            );
        }
        Preparation {
            base_revision: self.revision(),
            availability,
            resources,
            task_pool: self.task_pool.clone(),
            instance_quota: self.instance_quota.clone(),
            permit,
        }
    }

    fn matches_selection(&self, selection: &ResolvedSelection) -> bool {
        self.active
            .as_ref()
            .map_or(selection.plan.startup_order().is_empty(), |current| {
                let activity = current.gate.state.lock().expect("call gate");
                activity.withdrawn.is_empty()
                    && current.plan == selection.plan
                    && current
                        .resources
                        .lock()
                        .expect("assembly resources")
                        .as_ref()
                        .expect("active resources")
                        .matches_configurations(&selection.configurations)
            })
    }

    fn changes(&self, selection: &ResolvedSelection) -> Vec<ComponentChange> {
        let Some(current) = &self.active else {
            return selection
                .plan
                .startup_order()
                .iter()
                .copied()
                .map(ComponentChange::Start)
                .collect();
        };
        let activity = current.gate.state.lock().expect("call gate");
        let resources = current.resources.lock().expect("assembly resources");
        resources
            .as_ref()
            .expect("active resources")
            .changes(
                &selection.plan,
                &current.plan,
                &activity.withdrawn,
                &selection.configurations,
            )
            .collect()
    }

    fn generation_for(&self, owner: &TaskOwner) -> Option<&Arc<Generation>> {
        self.active.as_ref().filter(|generation| {
            generation
                .owners
                .get(owner.id.component)
                .is_some_and(|active| std::ptr::eq(active.as_ref(), owner))
        })
    }

    fn check_event_access(&self, owner: &TaskOwner) -> Result<(), MessageError> {
        let id = owner.id.component;
        let generation = self
            .generation_for(owner)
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
            })
    }

    pub(crate) fn revision(&self) -> u64 {
        self.events.back().map_or(0, |event| event.revision)
    }

    fn status(&self) -> ScopeStatus {
        let components = self.active.as_ref().map_or_else(Vec::new, |generation| {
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
            revision: self.revision(),
            components,
        }
    }

    fn usage(&self) -> ScopeUsage {
        let in_flight_calls = self
            .active
            .iter()
            .chain(self.retired.iter().map(|retirement| &retirement.generation))
            .map(|generation| generation.gate.state.lock().expect("call gate").calls)
            .fold(0usize, usize::saturating_add);
        ScopeUsage {
            phase: self.phase,
            revision: self.revision(),
            preparations: self.preparing,
            retirements: self.retired.len(),
            in_flight_calls,
            managed_tasks: self.task_pool.in_use(),
            component_instances: self.instance_quota.in_use(),
            lifecycle_events: self.events.len(),
            topic_messages: self.messages.retained_messages(),
            accounted_payload_bytes: self.messages.accounted_payload_bytes(),
            async_event_waits: self.event_waits.len(),
        }
    }

    fn registry(&self, name: &str) -> Option<RegistrySnapshot> {
        let revision = self.revision();
        if revision == 0 && !self.explicitly_opened {
            return None;
        }
        let (components, services) = self.active.as_ref().map_or_else(
            || (Vec::new(), Vec::new()),
            |generation| {
                let activity = generation.gate.state.lock().expect("call gate");
                let components = generation
                    .plan
                    .startup_order()
                    .iter()
                    .map(|&component| {
                        let state = if activity.withdrawn.contains(component) {
                            ComponentState::Withdrawn
                        } else {
                            ComponentState::Active
                        };
                        ComponentInstance {
                            component,
                            activation_revision: generation.owners[component].id.revision,
                            state,
                        }
                    })
                    .collect();
                let services = generation
                    .plan
                    .bindings()
                    .map(|binding| RegisteredService {
                        binding: binding.clone(),
                        available: !activity.withdrawn.contains(binding.provider),
                    })
                    .collect();
                (components, services)
            },
        );
        Some(RegistrySnapshot {
            scope: name.to_owned(),
            revision,
            incarnation: Arc::downgrade(&self.identity),
            routes: self
                .active
                .as_ref()
                .map_or_else(Arc::default, |active| active.plan.routes.clone()),
            phase: self.phase,
            components,
            services,
        })
    }

    fn record(&mut self, event: CommitEvent, wakes: &mut WakeBatch) {
        if self.events.len() == self.limits.lifecycle_history.get() {
            self.events.pop_front();
        }
        self.events.push_back(event);
        self.wake_startups(wakes);
    }

    fn wake_startups(&mut self, wakes: &mut WakeBatch) {
        for waiter in self.startup_waiters.drain(..) {
            wakes.push(waiter.waker);
        }
    }

    pub(crate) fn poll_events(&self, revision: &mut u64) -> EventBatch {
        if self
            .events
            .front()
            .is_some_and(|first| *revision < first.revision - 1)
        {
            let status = self.status();
            *revision = status.revision;
            return EventBatch::Resync(status);
        }
        let events: Vec<_> = self
            .events
            .iter()
            .filter(|event| event.revision > *revision)
            .cloned()
            .collect();
        if let Some(last) = events.last() {
            *revision = last.revision;
        }
        EventBatch::Events(events)
    }

    fn unavailable(&self, plan: &Plan) -> Option<&'static str> {
        let available = self.availability.usable()?;
        plan.startup_order()
            .iter()
            .copied()
            .find(|id| !available.contains(id))
    }

    fn observe(
        &mut self,
        scope: &str,
        available: BTreeSet<&'static str>,
        catalog: &Catalog,
        wakes: &mut WakeBatch,
    ) -> Option<bool> {
        let withdrawn = if let Some(generation) = &self.active {
            let mut activity = generation.gate.state.lock().expect("call gate");
            let withdrawn = generation.new_withdrawals(|id| available.contains(id), &activity);
            if !withdrawn.is_empty() {
                self.revision().checked_add(1)?;
                generation.withdraw(&mut activity, &withdrawn, wakes);
            }
            withdrawn
        } else {
            Vec::new()
        };
        for generation in self.retired.iter().map(|retired| &retired.generation) {
            let mut activity = generation.gate.state.lock().expect("call gate");
            let withdrawn = generation.new_withdrawals(|id| available.contains(id), &activity);
            generation.withdraw(&mut activity, &withdrawn, wakes);
        }
        self.availability.record(available, catalog);
        if withdrawn.is_empty() {
            // A private target can change eligibility before any active
            // component is withdrawn or a lifecycle revision is issued.
            let availability = &self.availability;
            for waiter in self.startup_waiters.extract_if(.., |waiter| {
                availability
                    .changed_component(&waiter.availability)
                    .is_some()
            }) {
                wakes.push(waiter.waker);
            }
            return Some(false);
        }
        let revision = self.revision() + 1;
        let components = self.status().components;
        self.record(
            CommitEvent {
                scope: scope.to_owned(),
                revision,
                components,
                change: ScopeChange::Withdrawal(withdrawn),
            },
            wakes,
        );
        Some(true)
    }

    fn withdraw_failed_instance(
        &mut self,
        name: &str,
        owner: &Arc<TaskOwner>,
        failure: TaskFailure,
        wakes: &mut WakeBatch,
    ) -> bool {
        let withdrawn = self.active.as_ref().map_or_else(Vec::new, |generation| {
            generation.withdraw_failed_instance(owner, wakes)
        });
        for retirement in &self.retired {
            retirement.generation.withdraw_failed_instance(owner, wakes);
        }
        if withdrawn.is_empty() {
            return false;
        }
        let Some(revision) = self.revision().checked_add(1) else {
            self.close(wakes);
            return true;
        };
        self.record(
            CommitEvent {
                scope: name.to_owned(),
                revision,
                components: self.status().components,
                change: ScopeChange::CriticalTaskFailure { failure, withdrawn },
            },
            wakes,
        );
        true
    }
}

impl Kernel {
    /// Read a stable snapshot of the component declarations currently registered.
    pub fn catalog(&self) -> Arc<Catalog> {
        self.components
            .read()
            .expect("component registry")
            .catalog
            .clone()
    }

    /// Publish all declarations and factories in one update. Previously
    /// registered component IDs and contracts retain their original meaning.
    pub fn register_components(&self, added: ComponentBatch) -> Result<(), AssemblyError> {
        if added.factories.is_empty() {
            return Ok(());
        }
        let mut components = self.components.write().expect("component registry");
        let merged = components.merged(&added)?;
        *components = Arc::new(merged);
        Ok(())
    }

    /// Remove a batch after all scopes release its components. Canonical
    /// interface and topic types remain valid for existing readers.
    pub fn unregister_components(&self, selected: &[&str]) -> Result<(), UnregisterError> {
        if selected.is_empty() {
            return Ok(());
        }
        let previous = {
            let mut state = self.state.lock().expect("kernel state");
            let mut components = self.components.write().expect("component registry");
            let removed: BTreeSet<_> = selected
                .iter()
                .map(|&id| {
                    components
                        .catalog
                        .manifest(id)
                        .map(|manifest| manifest.id)
                        .ok_or_else(|| UnregisterError::UnknownComponent(id.to_owned()))
                })
                .collect::<Result<_, _>>()?;
            for (name, scope) in &state.scopes {
                if let Some(&component) = removed.iter().find(|&&id| scope.holds_component(id)) {
                    return Err(UnregisterError::InUse {
                        scope: name.clone(),
                        component,
                    });
                }
            }
            let replacement = Arc::new(components.without(&removed));
            for scope in state.scopes.values_mut() {
                scope.availability.forget_components(&removed);
                // Outstanding complete reports may describe the removed registration.
                scope.observations_applied = scope.observations_issued;
            }
            std::mem::replace(&mut *components, replacement)
        };
        drop(previous);
        Ok(())
    }

    fn registered_components(&self) -> Arc<ComponentBatch> {
        // Retain metadata for preparation without holding the registry lock across callbacks.
        self.components.read().expect("component registry").clone()
    }

    pub fn plan(&self, selected: &[&str]) -> Result<Plan, AssemblyError> {
        self.catalog().plan(selected)
    }

    /// The required Rust configuration type, reported as a diagnostic name.
    pub fn configuration_type(&self, component: &str) -> Option<&'static str> {
        self.components
            .read()
            .expect("component registry")
            .factories
            .get(component)?
            .configuration
            .map(|kind| kind.name)
    }

    /// Inspect a failed resource cleanup before repairing the resource.
    pub fn exclusive_resource_failure(&self, resource: &str) -> Option<ExclusiveResourceFailure> {
        self.exclusive.failure(resource)
    }

    /// Allow the resource to be claimed again after confirming external cleanup.
    /// An old observation cannot clear a different failure or a live reservation.
    pub fn release_failed_resource(&self, failure: ExclusiveResourceFailure) -> bool {
        self.exclusive.release_failed(failure)
    }

    /// Reserve an observation sequence before dispatching an availability check.
    /// The observation follows the scope across assembly revisions until purged.
    pub fn begin_availability_observation(
        &self,
        snapshot: &RegistrySnapshot,
    ) -> Result<AvailabilityObservation, AvailabilityError> {
        let mut state = self.state.lock().expect("kernel state");
        let scope = state
            .scopes
            .get_mut(&snapshot.scope)
            .filter(|scope| scope.matches_observed_scope(&snapshot.incarnation))
            .ok_or(AvailabilityError::StaleScope)?;
        let sequence = scope
            .observations_issued
            .checked_add(1)
            .ok_or(AvailabilityError::ObservationExhausted)?;
        scope.observations_issued = sequence;
        Ok(AvailabilityObservation {
            scope: snapshot.scope.clone(),
            incarnation: snapshot.incarnation.clone(),
            sequence,
        })
    }

    /// Apply a complete availability report without preparing any components.
    /// A late task cannot overwrite a newer accepted report. A withdrawn
    /// instance needs a separate successful assembly to serve again.
    pub fn report_availability(
        &self,
        observation: AvailabilityObservation,
        available: &[&str],
    ) -> Result<ScopeStatus, AvailabilityError> {
        let mut wakes = WakeBatch::default();
        let mut state = self.state.lock().expect("kernel state");
        let scope = state
            .scopes
            .get_mut(&observation.scope)
            .filter(|scope| scope.matches_observed_scope(&observation.incarnation))
            .ok_or(AvailabilityError::StaleScope)?;
        if observation.sequence <= scope.observations_applied {
            return Err(AvailabilityError::StaleObservation);
        }
        let catalog = self.catalog();
        let available = Self::available_components(&catalog, available);
        let changed = scope
            .observe(&observation.scope, available, &catalog, &mut wakes)
            .ok_or(AvailabilityError::RevisionExhausted)?;
        scope.observations_applied = observation.sequence;
        let status = scope.status();
        if changed {
            scope.event_waits.wake_revision(&mut wakes);
            state.events_changed.notify_all();
        }
        Ok(status)
    }

    /// Validate a configured assembly without executing any component.
    pub fn plan_configured(
        &self,
        selected: &[ComponentSelection<'_>],
    ) -> Result<Plan, PrepareError> {
        Ok(Self::resolve_selection(&self.registered_components(), selected)?.plan)
    }

    fn resolve_selection(
        components: &ComponentBatch,
        selected: &[ComponentSelection<'_>],
    ) -> Result<ResolvedSelection, PrepareError> {
        let plan = components
            .catalog
            .plan_selection(
                selected
                    .iter()
                    .map(|choice| (choice.id, Some(&choice.routes))),
            )
            .map_err(PrepareError::Plan)?;
        let mut configurations = Configurations::new();
        let mut factories = BTreeMap::new();
        for choice in selected {
            let (&id, factory) = components
                .factories
                .get_key_value(choice.id)
                .expect("planned component");
            match (factory.configuration, choice.configuration.as_ref()) {
                (None, None) => {}
                (Some(_), None) => return Err(PrepareError::ConfigurationRequired(id)),
                (None, Some(_)) => return Err(PrepareError::UnexpectedConfiguration(id)),
                (Some(expected), Some(value)) if !expected.matches(value.kind) => {
                    return Err(PrepareError::ConfigurationMismatch {
                        component: id,
                        expected: expected.name,
                        actual: value.kind.name,
                    });
                }
                (Some(_), Some(value)) => {
                    configurations.insert(id, value.clone());
                }
            }
            factories.insert(id, factory.clone());
        }
        Ok(ResolvedSelection {
            plan,
            configurations: Arc::new(configurations),
            catalog: components.catalog.clone(),
            factories,
        })
    }

    // Called with the state lock held, so removal cannot race a successful check.
    fn check_registration(&self, selection: &ResolvedSelection) -> Result<(), PrepareError> {
        let components = self.components.read().expect("component registry");
        for (&id, factory) in &selection.factories {
            if !components
                .factories
                .get(id)
                .is_some_and(|registered| registered.same_registration(factory))
            {
                return Err(PrepareError::RegistrationChanged(id));
            }
        }
        Ok(())
    }

    /// Validate and start a candidate privately. A failed candidate leaves the
    /// active assembly alone. Start callbacks and cleanup run outside state locks.
    pub fn prepare(&self, scope: &str, selected: &[&str]) -> Result<Prepared, PrepareError> {
        self.prepare_configured(scope, &unconfigured(selected))
    }

    /// Prepare only when the inspected scope is still current. A subsequent
    /// concurrent change can still make the prepared assembly stale at commit.
    pub fn prepare_at(
        &self,
        snapshot: &RegistrySnapshot,
        selected: &[&str],
    ) -> Result<Prepared, PrepareError> {
        self.prepare_configured_at(snapshot, &unconfigured(selected))
    }

    /// Prepare a selection with typed configuration for each applicable component.
    pub fn prepare_configured(
        &self,
        scope: &str,
        selected: &[ComponentSelection<'_>],
    ) -> Result<Prepared, PrepareError> {
        self.prepare_selection(scope, selected, None, None)
    }

    /// Prepare a selection with one-shot host cancellation. Components can
    /// cooperate through their startup context. Cancellation prevents publication
    /// if accepted before the commit claims the attempt.
    pub fn prepare_configured_cancellable(
        &self,
        scope: &str,
        selected: &[ComponentSelection<'_>],
        cancellation: &PreparationCancellation,
    ) -> Result<Prepared, PrepareError> {
        self.prepare_selection(scope, selected, None, Some(cancellation.begin()?))
    }

    /// Prepare synchronous and asynchronous components on the caller's executor.
    /// The first poll reserves capacity. Dropping the future discards its private
    /// work. The kernel wakes suspended startup on invalidation or explicit
    /// cancellation so the executor can poll again and drive cleanup.
    pub async fn prepare_configured_async(
        &self,
        scope: &str,
        selected: &[ComponentSelection<'_>],
        cancellation: Option<&PreparationCancellation>,
    ) -> Result<Prepared, PrepareError> {
        let cancellation = cancellation
            .map(PreparationCancellation::begin)
            .transpose()?;
        let (selection, preparation) = self.reserve_selection(scope, selected, None)?;
        self.prepare_plan_async(scope, selection, preparation, cancellation, true)
            .await
    }

    /// Prepare a configured selection only if the inspected scope is still current.
    pub fn prepare_configured_at(
        &self,
        snapshot: &RegistrySnapshot,
        selected: &[ComponentSelection<'_>],
    ) -> Result<Prepared, PrepareError> {
        self.prepare_selection(&snapshot.scope, selected, Some(snapshot), None)
    }

    /// Inspect exactly which instances a configured selection would change.
    /// This validates component declarations and the availability basis without
    /// starting components or reserving preparation capacity or resources.
    pub fn preview_configured_at(
        &self,
        snapshot: &RegistrySnapshot,
        selected: &[ComponentSelection<'_>],
    ) -> Result<AssemblyPreview, PrepareError> {
        let selection = Self::resolve_selection(&self.registered_components(), selected)?;
        let (availability, changes, capacity) = {
            let state = self.state.lock().expect("kernel state");
            let scope = state
                .scopes
                .get(&snapshot.scope)
                .filter(|scope| scope.matches_registry(snapshot))
                .ok_or(PrepareError::StaleRegistry)?;
            self.check_registration(&selection)?;
            if let Some(id) = scope.unavailable(&selection.plan) {
                return Err(PrepareError::Unavailable(id));
            }
            let changes = scope.changes(&selection);
            let new_instances = changes
                .iter()
                .filter_map(ComponentChange::new_instance)
                .count();
            let capacity = self.assembly_capacity(&state, scope, new_instances);
            (
                scope.availability.capture(selection.plan.startup_order()),
                changes,
                capacity,
            )
        };
        let exclusive_conflicts = self.exclusive.conflicts(
            &selection.catalog,
            changes.iter().filter_map(ComponentChange::new_instance),
        );
        Ok(AssemblyPreview {
            scope: snapshot.scope.clone(),
            base_revision: snapshot.revision,
            incarnation: snapshot.incarnation.clone(),
            plan: selection.plan,
            configurations: selection.configurations,
            registrations: Arc::new(
                selection
                    .factories
                    .iter()
                    .map(|(&id, factory)| (id, factory.registration()))
                    .collect(),
            ),
            availability,
            changes: changes.into(),
            capacity,
            exclusive_conflicts,
        })
    }

    /// Refresh the capacity and exclusive resource observations for the same
    /// preview. This reserves nothing and preserves the inspected plan and
    /// configuration. The scope revision, registrations, and availability
    /// must still match, just as for [Self::prepare_preview].
    ///
    /// An error leaves the preview unchanged. Preparation and commit check
    /// current usage again.
    pub fn refresh_preview(&self, preview: &mut AssemblyPreview) -> Result<(), PrepareError> {
        let (capacity, catalog) = {
            let state = self.state.lock().expect("kernel state");
            let registered = self.registered_components();
            let scope = Self::check_preview(&state, preview, &registered)?;
            let capacity = self.assembly_capacity(&state, scope, preview.capacity.new_instances);
            (capacity, registered.catalog.clone())
        };
        preview.exclusive_conflicts = self.exclusive.conflicts(
            &catalog,
            preview
                .changes
                .iter()
                .filter_map(ComponentChange::new_instance),
        );
        preview.capacity = capacity;
        Ok(())
    }

    fn assembly_capacity(
        &self,
        state: &State,
        scope: &Scope,
        new_instances: usize,
    ) -> AssemblyCapacity {
        AssemblyCapacity {
            new_instances,
            scope_instances: CapacityUsage {
                in_use: scope.instance_quota.in_use(),
                limit: scope.limits.component_instances.map(NonZeroUsize::get),
            },
            kernel_instances: self.instance_quota.as_ref().map(|quota| CapacityUsage {
                in_use: quota.in_use(),
                limit: Some(quota.limit()),
            }),
            scope_preparations: CapacityUsage {
                in_use: scope.preparing,
                limit: Some(scope.limits.preparations.get()),
            },
            kernel_preparations: CapacityUsage {
                in_use: state.preparing,
                limit: Some(self.preparation_limit),
            },
            scope_retirements: scope.active.as_ref().map(|_| CapacityUsage {
                in_use: scope.retired.len(),
                limit: Some(scope.limits.retired_assemblies.get()),
            }),
        }
    }

    /// Prepare the exact selection from a preview if its scope, registrations,
    /// and observed component availability are still current.
    ///
    /// Pass a clone to retain the original preview for another attempt.
    pub fn prepare_preview(&self, preview: AssemblyPreview) -> Result<Prepared, PrepareError> {
        self.prepare_preview_selection(preview, None)
    }

    /// Prepare an inspected change with one-shot host cancellation.
    pub fn prepare_preview_cancellable(
        &self,
        preview: AssemblyPreview,
        cancellation: &PreparationCancellation,
    ) -> Result<Prepared, PrepareError> {
        self.prepare_preview_selection(preview, Some(cancellation.begin()?))
    }

    /// Prepare exactly the inspected selection on the caller's executor.
    pub async fn prepare_preview_async(
        &self,
        preview: AssemblyPreview,
        cancellation: Option<&PreparationCancellation>,
    ) -> Result<Prepared, PrepareError> {
        let cancellation = cancellation
            .map(PreparationCancellation::begin)
            .transpose()?;
        let (scope, selection, preparation) = self.reserve_preview(preview)?;
        self.prepare_plan_async(&scope, selection, preparation, cancellation, true)
            .await
    }

    fn prepare_preview_selection(
        &self,
        preview: AssemblyPreview,
        cancellation: Option<PreparationAttempt>,
    ) -> Result<Prepared, PrepareError> {
        let (scope, selection, preparation) = self.reserve_preview(preview)?;
        self.prepare_plan(&scope, selection, preparation, cancellation)
    }

    fn reserve_preview(
        &self,
        preview: AssemblyPreview,
    ) -> Result<(String, ResolvedSelection, Preparation), PrepareError> {
        let name;
        let selection;
        let preparation = {
            let mut state = self.state.lock().expect("kernel state");
            let registered = self.registered_components();
            Self::check_preview(&state, &preview, &registered)?;
            let AssemblyPreview {
                scope,
                plan,
                configurations,
                registrations,
                availability,
                ..
            } = preview;
            name = scope;
            let factories = registrations
                .keys()
                .map(|&id| (id, registered.factories[id].clone()))
                .collect();
            selection = ResolvedSelection {
                plan,
                configurations,
                catalog: registered.catalog.clone(),
                factories,
            };
            self.reserve_preparation(&mut state, &name, &selection, Some(availability))?
        };
        Ok((name, selection, preparation))
    }

    fn check_preview<'a>(
        state: &'a State,
        preview: &AssemblyPreview,
        registered: &ComponentBatch,
    ) -> Result<&'a Scope, PrepareError> {
        let scope = state
            .scopes
            .get(&preview.scope)
            .filter(|scope| scope.matches_revision(preview.base_revision, &preview.incarnation))
            .ok_or(PrepareError::StaleRegistry)?;
        if let Some(id) = scope.availability.changed_component(&preview.availability) {
            return Err(PrepareError::AvailabilityChanged(id));
        }
        for (&id, registration) in preview.registrations.iter() {
            if !registered
                .factories
                .get(id)
                .is_some_and(|factory| registration.ptr_eq(&factory.registration()))
            {
                return Err(PrepareError::RegistrationChanged(id));
            }
        }
        Ok(scope)
    }

    fn prepare_selection(
        &self,
        scope: &str,
        selected: &[ComponentSelection<'_>],
        snapshot: Option<&RegistrySnapshot>,
        cancellation: Option<PreparationAttempt>,
    ) -> Result<Prepared, PrepareError> {
        let (selection, preparation) = self.reserve_selection(scope, selected, snapshot)?;
        self.prepare_plan(scope, selection, preparation, cancellation)
    }

    fn reserve_selection(
        &self,
        scope: &str,
        selected: &[ComponentSelection<'_>],
        snapshot: Option<&RegistrySnapshot>,
    ) -> Result<(ResolvedSelection, Preparation), PrepareError> {
        let selection = Self::resolve_selection(&self.registered_components(), selected)?;
        let preparation = {
            let mut state = self.state.lock().expect("kernel state");
            if let Some(snapshot) = snapshot
                && !state
                    .scopes
                    .get(scope)
                    .is_some_and(|scope| scope.matches_registry(snapshot))
            {
                return Err(PrepareError::StaleRegistry);
            }
            self.reserve_preparation(&mut state, scope, &selection, None)?
        };
        Ok((selection, preparation))
    }

    fn reserve_preparation(
        &self,
        state: &mut State,
        name: &str,
        selection: &ResolvedSelection,
        availability: Option<AvailabilityBasis>,
    ) -> Result<Preparation, PrepareError> {
        self.check_registration(selection)?;
        if let Some(scope) = state.scopes.get(name) {
            scope.check_open(name)?;
            if let Some(id) = scope.unavailable(&selection.plan) {
                return Err(PrepareError::Unavailable(id));
            }
            let limit = scope.limits.preparations.get();
            if scope.preparing == limit {
                return Err(PrepareError::ScopePreparationLimit {
                    scope: name.to_owned(),
                    limit,
                });
            }
        }
        if state.preparing == self.preparation_limit {
            return Err(PrepareError::PreparationLimit(self.preparation_limit));
        }
        let scope = state.scope_or_insert(name, self.scope_limit)?;
        scope.preparations_issued = scope
            .preparations_issued
            .checked_add(1)
            .ok_or(PrepareError::PreparationExhausted)?;
        scope.preparing += 1;
        let components: Vec<_> = selection.factories.keys().copied().collect();
        for &id in &components {
            *scope.preparing_components.entry(id).or_default() += 1;
        }
        let permit = PreparationPermit {
            state: Arc::downgrade(&self.state),
            scope: name.to_owned(),
            serial: scope.preparations_issued,
            components,
        };
        let availability = availability
            .unwrap_or_else(|| scope.availability.capture(selection.plan.startup_order()));
        let preparation = scope.preparation(selection, availability, permit);
        state.preparing += 1;
        Ok(preparation)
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
        self.reconcile_configured(scope, &unconfigured(configured), available)
    }

    /// Reconcile availability and a selection with typed component configuration.
    pub fn reconcile_configured(
        &self,
        scope: &str,
        configured: &[ComponentSelection<'_>],
        available: &[&str],
    ) -> Result<ReconcileReport, ReconcileError> {
        self.reconcile_selection(
            configured,
            ReconcileAvailability::Report { scope, available },
        )
    }

    /// Apply a desired selection using the scope's recorded availability.
    /// The registry snapshot authorizes only the inspected scope revision.
    /// Without an availability report, every registered component is eligible.
    pub fn reconcile_recorded_at(
        &self,
        snapshot: &RegistrySnapshot,
        configured: &[ComponentSelection<'_>],
    ) -> Result<ReconcileReport, ReconcileError> {
        self.reconcile_selection(configured, ReconcileAvailability::Recorded(snapshot))
    }

    /// Apply the report on the first poll, then prepare and commit its runnable
    /// selection on the caller's executor. Cancellation and dropping the future
    /// discard private startup work. Withdrawals from the report remain effective.
    /// A cancellation control is bound only when a new assembly is needed.
    pub async fn reconcile_configured_async(
        &self,
        scope: &str,
        configured: &[ComponentSelection<'_>],
        available: &[&str],
        cancellation: Option<&PreparationCancellation>,
    ) -> Result<ReconcileReport, ReconcileError> {
        self.reconcile_selection_async(
            configured,
            ReconcileAvailability::Report { scope, available },
            cancellation,
            true,
        )
        .await
    }

    /// Reconcile on the caller's executor using the availability and revision
    /// rules of [Kernel::reconcile_recorded_at].
    pub async fn reconcile_recorded_at_async(
        &self,
        snapshot: &RegistrySnapshot,
        configured: &[ComponentSelection<'_>],
        cancellation: Option<&PreparationCancellation>,
    ) -> Result<ReconcileReport, ReconcileError> {
        self.reconcile_selection_async(
            configured,
            ReconcileAvailability::Recorded(snapshot),
            cancellation,
            true,
        )
        .await
    }

    fn reconcile_selection(
        &self,
        configured: &[ComponentSelection<'_>],
        availability: ReconcileAvailability<'_>,
    ) -> Result<ReconcileReport, ReconcileError> {
        poll_synchronous(self.reconcile_selection_async(configured, availability, None, false))
    }

    async fn reconcile_selection_async(
        &self,
        configured: &[ComponentSelection<'_>],
        availability: ReconcileAvailability<'_>,
        cancellation: Option<&PreparationCancellation>,
        allow_async: bool,
    ) -> Result<ReconcileReport, ReconcileError> {
        let scope = match &availability {
            ReconcileAvailability::Report { scope, .. } => *scope,
            ReconcileAvailability::Recorded(snapshot) => &snapshot.scope,
        };
        // Keep these factory owners outside the state lock, even on a rejected selection.
        let registered = self.registered_components();
        let target = Self::resolve_selection(&registered, configured);
        let mut wakes = WakeBatch::default();
        let (target, suspended, preparation) = {
            let mut state = self.state.lock().expect("kernel state");
            let target = match target {
                Err(error)
                    if matches!(&availability, ReconcileAvailability::Report { .. })
                        && !state.scopes.contains_key(scope) =>
                {
                    return Err(ReconcileError::Prepare(error));
                }
                result => result,
            };
            let current_scope = match availability {
                ReconcileAvailability::Report { available, .. } => {
                    let signal = state.events_changed.clone();
                    let current_scope = state
                        .scope_or_insert(scope, self.scope_limit)
                        .map_err(ReconcileError::Prepare)?;
                    let catalog = self.catalog();
                    let usable = Self::available_components(&catalog, available);
                    let changed = current_scope
                        .observe(scope, usable, &catalog, &mut wakes)
                        .ok_or(ReconcileError::Prepare(PrepareError::RevisionExhausted))?;
                    current_scope.observations_applied = current_scope.observations_issued;
                    if changed {
                        current_scope.event_waits.wake_revision(&mut wakes);
                        signal.notify_all();
                    }
                    current_scope
                }
                ReconcileAvailability::Recorded(snapshot) => state
                    .scopes
                    .get_mut(scope)
                    .filter(|scope| scope.matches_registry(snapshot))
                    .ok_or(ReconcileError::Prepare(PrepareError::StaleRegistry))?,
            };
            current_scope
                .check_open(scope)
                .map_err(ReconcileError::Prepare)?;
            let target = target.map_err(ReconcileError::Prepare)?;
            let availability = current_scope
                .availability
                .capture(target.plan.startup_order());
            let (target, suspended) = target.filter_available(&current_scope.availability);
            if current_scope.matches_selection(&target) {
                self.check_registration(&target)
                    .map_err(ReconcileError::Prepare)?;
                return Ok(ReconcileReport {
                    revision: current_scope.revision(),
                    suspended,
                });
            }
            let preparation = self
                .reserve_preparation(&mut state, scope, &target, Some(availability))
                .map_err(ReconcileError::Prepare)?;
            (target, suspended, preparation)
        };
        drop(wakes);
        drop(registered);
        let cancellation = cancellation
            .map(PreparationCancellation::begin)
            .transpose()
            .map_err(ReconcileError::Prepare)?;
        let prepared = self
            .prepare_plan_async(scope, target, preparation, cancellation, allow_async)
            .await
            .map_err(ReconcileError::Prepare)?;
        let revision = self.commit(prepared).map_err(ReconcileError::Commit)?;
        Ok(ReconcileReport {
            revision,
            suspended,
        })
    }

    fn available_components(catalog: &Catalog, available: &[&str]) -> BTreeSet<&'static str> {
        available
            .iter()
            .filter_map(|id| catalog.manifest(id).map(|manifest| manifest.id))
            .collect()
    }

    fn prepare_plan(
        &self,
        scope: &str,
        selection: ResolvedSelection,
        preparation: Preparation,
        cancellation: Option<PreparationAttempt>,
    ) -> Result<Prepared, PrepareError> {
        poll_synchronous(self.prepare_plan_async(
            scope,
            selection,
            preparation,
            cancellation,
            false,
        ))
    }

    async fn prepare_plan_async(
        &self,
        scope: &str,
        selection: ResolvedSelection,
        mut preparation: Preparation,
        cancellation: Option<PreparationAttempt>,
        allow_async: bool,
    ) -> Result<Prepared, PrepareError> {
        let ResolvedSelection {
            plan,
            configurations,
            catalog,
            factories,
        } = selection;
        let revision = preparation
            .base_revision
            .checked_add(1)
            .ok_or(PrepareError::RevisionExhausted)?;
        let event_scope: Arc<str> = Arc::from(scope);
        preparation.check_current(cancellation.as_ref())?;
        if !allow_async
            && let Some(&id) = plan.startup_order().iter().find(|&&id| {
                !preparation.resources.contains(id)
                    && matches!(&factories[id].start, FactoryStart::Async(_))
            })
        {
            return Err(PrepareError::AsyncStartupRequired(id));
        }
        let requested = plan.startup_order().len() - preparation.resources.len();
        let local = preparation
            .instance_quota
            .acquire_units(requested, |limit| PrepareError::ScopeInstanceLimit {
                scope: scope.to_owned(),
                limit,
                requested,
            })?;
        let global = self
            .instance_quota
            .as_ref()
            .map(|quota| {
                quota.acquire_units(requested, |limit| PrepareError::KernelInstanceLimit {
                    limit,
                    requested,
                })
            })
            .transpose()?;
        let mut instances = InstancePermits {
            scope: local,
            kernel: global,
        };
        let new_instances = plan
            .startup_order()
            .iter()
            .copied()
            .filter(|&id| !preparation.resources.contains(id));
        let mut leases = self
            .exclusive
            .reserve(&event_scope, &catalog, new_instances)?;
        let mut tasks = PendingTasks::default();
        for &id in plan.startup_order() {
            if preparation.resources.contains(id) {
                continue;
            }
            preparation.continue_starting(&mut tasks, cancellation.as_ref())?;
            let manifest = Arc::new(catalog.manifest(id).expect("registered component").clone());
            let events = ComponentEvents {
                owner: Arc::new(TaskOwner::new(
                    manifest.clone(),
                    revision,
                    preparation.permit.serial,
                    Arc::downgrade(&self.state),
                    event_scope.clone(),
                )),
            };
            let start = &factories[id].start;
            let configuration = configurations.get(id);
            let mut lease = leases.remove(id);
            if let Some(lease) = &mut lease {
                // Once startup can affect the resource, release requires cleanup.
                lease.require_cleanup();
            }
            let result = {
                let mut starting = StartingInstance {
                    resources: &mut preparation.resources,
                    component: Some(Started::new(manifest)),
                    events,
                    configuration,
                    lease,
                    capacity: Some(instances.take_one()),
                    disposal_failure: None,
                };
                let result = {
                    let (mut context, disposal_failure) =
                        starting.context(&preparation.task_pool, &mut tasks, cancellation.as_ref());
                    match start {
                        FactoryStart::Sync(start) => {
                            run_component(|| start(&mut context, configuration))
                                .map_err(StartupFailure::Component)
                        }
                        FactoryStart::Async(start) => {
                            match run_component(|| Ok(start(&mut context, configuration))) {
                                Ok(future) => {
                                    drive_startup(
                                        future,
                                        cancellation.as_ref(),
                                        disposal_failure,
                                        StartupWait {
                                            permit: &preparation.permit,
                                            base_revision: preparation.base_revision,
                                            availability: &preparation.availability,
                                        },
                                    )
                                    .await
                                }
                                Err(reason) => Err(StartupFailure::Component(reason)),
                            }
                        }
                    }
                };
                result.and_then(|()| starting.check_exports())
            };
            match result {
                Ok(()) => {}
                Err(StartupFailure::Interrupted(cause)) => {
                    return Err(preparation.interrupt(&mut tasks, *cause));
                }
                Err(StartupFailure::Component(reason)) => {
                    if cancellation
                        .as_ref()
                        .is_some_and(PreparationAttempt::is_cancelled)
                    {
                        return Err(preparation.interrupt(&mut tasks, PrepareError::Cancelled));
                    }
                    drop(tasks);
                    return Err(PrepareError::Component {
                        id,
                        reason,
                        cleanup: preparation.resources.finish(),
                    });
                }
            }
        }

        preparation.continue_starting(&mut tasks, cancellation.as_ref())?;
        if let Err((id, error)) = tasks.park(&preparation.resources, &plan) {
            drop(tasks);
            return Err(PrepareError::Component {
                id,
                reason: error.to_string(),
                cleanup: preparation.resources.finish(),
            });
        }
        preparation.continue_starting(&mut tasks, cancellation.as_ref())?;
        let Preparation {
            base_revision,
            availability,
            resources,
            task_pool,
            permit,
            ..
        } = preparation;
        Ok(Prepared {
            owner: Arc::downgrade(&self.identity),
            base_revision,
            availability,
            tasks,
            generation: Arc::new(Generation {
                state: Arc::downgrade(&self.state),
                scope: scope.to_owned(),
                revision,
                plan,
                bindings: resources.bindings.clone(),
                owners: resources.owners(),
                resources: Mutex::new(Some(resources)),
                task_pool,
                gate: Gate::default(),
            }),
            _permit: permit,
            cancellation,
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
    pub fn commit(&self, mut prepared: Prepared) -> Result<u64, CommitError> {
        let generation = &prepared.generation;
        if !prepared
            .owner
            .upgrade()
            .is_some_and(|candidate| Arc::ptr_eq(&self.identity, &candidate))
        {
            return Err(CommitError::ForeignKernel);
        }
        if prepared
            .cancellation
            .as_ref()
            .is_some_and(PreparationAttempt::is_cancelled)
        {
            return Err(prepared.discard_cancelled());
        }
        let mut wakes = WakeBatch::default();
        let mut state = self.state.lock().expect("kernel state");
        let scope_state = state
            .scopes
            .get_mut(&generation.scope)
            .expect("reserved scope");
        if scope_state.phase != ScopePhase::Open {
            return Err(CommitError::ScopeClosing(generation.scope.clone()));
        }
        let current = scope_state.revision();
        if current != prepared.base_revision {
            return Err(CommitError::Stale {
                expected: prepared.base_revision,
                current,
            });
        }
        if let Some(id) = scope_state.unavailable(&generation.plan) {
            return Err(CommitError::Unavailable(id));
        }
        if let Some(id) = scope_state
            .availability
            .changed_component(&prepared.availability)
        {
            return Err(CommitError::AvailabilityChanged(id));
        }
        if scope_state.active.is_some() {
            let pending = scope_state.retired.len();
            let limit = scope_state.limits.retired_assemblies.get();
            if pending >= limit {
                return Err(CommitError::RetirementBacklog { pending, limit });
            }
        }
        if prepared
            .cancellation
            .as_ref()
            .is_some_and(|attempt| !attempt.claim_publication())
        {
            drop(state);
            return Err(prepared.discard_cancelled());
        }
        let scope = generation.scope.clone();
        let revision = generation.revision;
        let components = generation.plan.startup_order().to_vec();
        if let Some(previous) = scope_state.active.replace(generation.clone()) {
            scope_state
                .retired
                .push(Retirement::new(previous, Some(generation), &mut wakes));
        }
        scope_state.record(
            CommitEvent {
                scope,
                revision,
                components,
                change: ScopeChange::Assembly,
            },
            &mut wakes,
        );
        scope_state.event_waits.wake_revision(&mut wakes);
        state.events_changed.notify_all();
        drop(state);
        prepared.tasks.activate();
        drop(wakes);
        Ok(revision)
    }

    pub fn status(&self, scope: &str) -> ScopeStatus {
        self.state
            .lock()
            .expect("kernel state")
            .scopes
            .get(scope)
            .map_or_else(ScopeStatus::default, Scope::status)
    }

    /// Inspect a committed scope or an explicitly opened scope. An explicitly
    /// opened scope without a commit has revision zero and an empty registry.
    pub fn registry(&self, scope: &str) -> Option<RegistrySnapshot> {
        self.state
            .lock()
            .expect("kernel state")
            .scopes
            .get(scope)?
            .registry(scope)
    }

    /// Open an empty scope with a product-specific resource policy. It occupies
    /// a scope slot until closed and collected, even before the first commit.
    /// Opening an existing name cannot replace its policy.
    pub fn open_scope(&self, name: &str, limits: ScopeLimits) -> Result<(), OpenScopeError> {
        let mut state = self.state.lock().expect("kernel state");
        if state.scopes.contains_key(name) {
            return Err(OpenScopeError::NameInUse(name.to_owned()));
        }
        if state.scopes.len() == self.scope_limit {
            return Err(OpenScopeError::ScopeLimit(self.scope_limit));
        }
        let scope = Scope::new(
            limits,
            state.task_quota.clone(),
            state.async_task_executor.clone(),
            true,
        );
        state.scopes.insert(name.to_owned(), scope);
        Ok(())
    }

    /// Inspect the limits of a scope, including empty and closing scopes.
    pub fn scope_limits(&self, name: &str) -> Option<ScopeLimits> {
        Some(
            self.state
                .lock()
                .expect("kernel state")
                .scopes
                .get(name)?
                .limits,
        )
    }

    /// Observe the scope's current resource use without running cleanup or
    /// calling any component. Calls and tasks can finish during the read.
    /// Returns `None` if the name does not currently have a scope.
    pub fn scope_usage(&self, name: &str) -> Option<ScopeUsage> {
        self.state
            .lock()
            .expect("kernel state")
            .scopes
            .get(name)
            .map(Scope::usage)
    }

    /// Revoke the current scope and begin draining its work. Use
    /// `collect_scope_retired` to finish reclamation and free the scope's slot.
    pub fn close_scope(&self, name: &str) -> ScopeClosure {
        let mut wakes = WakeBatch::default();
        let mut state = self.state.lock().expect("kernel state");
        let Some(scope) = state.scopes.get_mut(name) else {
            return ScopeClosure::Closed;
        };
        let report = scope.close(&mut wakes);
        scope.event_waits.wake_all(&mut wakes);
        state.events_changed.notify_all();
        report
    }

    /// Shut down the inspected scope only if its incarnation and revision
    /// still match the snapshot.
    pub fn close_scope_at(
        &self,
        snapshot: &RegistrySnapshot,
    ) -> Result<ScopeClosure, StaleRegistry> {
        let mut wakes = WakeBatch::default();
        let mut state = self.state.lock().expect("kernel state");
        let scope = state
            .scopes
            .get_mut(&snapshot.scope)
            .filter(|scope| scope.matches_registry(snapshot))
            .ok_or(StaleRegistry)?;
        let report = scope.close(&mut wakes);
        scope.event_waits.wake_all(&mut wakes);
        state.events_changed.notify_all();
        Ok(report)
    }

    /// Start from the current scope status and observe later revisions.
    /// Use [Self::subscribe_registry] to start from the full registry instead.
    pub fn subscribe(&self, scope: &str) -> (ScopeStatus, EventCursor) {
        let state = self.state.lock().expect("kernel state");
        let current = state.scopes.get(scope);
        let status = current.map_or_else(ScopeStatus::default, Scope::status);
        let incarnation = current
            .filter(|scope| scope.has_event_identity())
            .map(|scope| Arc::downgrade(&scope.identity));
        let cursor = self.event_cursor(scope, status.revision, incarnation);
        (status, cursor)
    }

    /// Read the full registry and subscribe to later lifecycle revisions
    /// of that same scope in one operation.
    ///
    /// An explicitly opened empty scope starts at revision zero. Returns
    /// `None` if the scope has no registry yet or is closing. If history
    /// expires, call this again to get a fresh registry and matching cursor.
    pub fn subscribe_registry(&self, scope: &str) -> Option<(RegistrySnapshot, EventCursor)> {
        let state = self.state.lock().expect("kernel state");
        let current = state
            .scopes
            .get(scope)
            .filter(|scope| scope.phase == ScopePhase::Open)?;
        let registry = current.registry(scope)?;
        let cursor =
            self.event_cursor(scope, registry.revision, Some(registry.incarnation.clone()));
        Some((registry, cursor))
    }

    fn event_cursor(
        &self,
        scope: &str,
        revision: u64,
        incarnation: Option<Weak<()>>,
    ) -> EventCursor {
        EventCursor {
            owner: Arc::downgrade(&self.identity),
            scope: scope.to_owned(),
            incarnation,
            revision,
        }
    }

    /// Read pending commit notifications without running subscriber code in the kernel.
    pub fn poll_events(&self, cursor: &mut EventCursor) -> Result<EventBatch, EventError> {
        self.check_event_cursor(cursor)?;
        let state = self.state.lock().expect("kernel state");
        let Some(scope) = state.scopes.get(&cursor.scope) else {
            return if cursor.incarnation.is_some() {
                Err(EventError::ScopeClosed)
            } else {
                Ok(EventBatch::Events(Vec::new()))
            };
        };
        scope.bind_event_cursor(&mut cursor.incarnation)?;
        Ok(scope.poll_events(&mut cursor.revision))
    }

    /// Await lifecycle changes on the caller's executor. Open the scope
    /// explicitly to await its first commit. An unopened scope cannot
    /// reserve wait capacity.
    ///
    /// Shares the scope's asynchronous wait limit with components. Dropping
    /// the future releases its wait slot without advancing the cursor.
    pub async fn wait_events_async(
        &self,
        cursor: &mut EventCursor,
    ) -> Result<EventBatch, EventWaitError> {
        self.check_event_cursor(cursor)?;
        let name = &cursor.scope;
        let incarnation = &mut cursor.incarnation;
        let revision = &mut cursor.revision;
        let mut registration = WaitRegistration::new(Arc::downgrade(&self.state), name);
        poll_fn(|context| {
            // The executor's waker may run code when cloned or dropped.
            let mut waker = Some(context.waker().clone());
            let mut state = self.state.lock().expect("kernel state");
            let scope = state.scopes.get_mut(name).ok_or_else(|| {
                if incarnation.is_some() {
                    EventWaitError::from(EventError::ScopeClosed)
                } else {
                    EventWaitError::ScopeNotOpen
                }
            })?;
            scope.bind_event_cursor(incarnation)?;
            if incarnation.is_none() {
                return Poll::Ready(Err(EventWaitError::ScopeNotOpen));
            }
            if scope.revision() > *revision {
                return Poll::Ready(Ok(scope.poll_events(revision)));
            }
            registration
                .register(
                    &mut scope.event_waits,
                    &EventInterest::Lifecycle,
                    &mut waker,
                )
                .map_err(EventWaitError::AsyncWaitLimit)?;
            Poll::Pending
        })
        .await
    }

    fn check_event_cursor(&self, cursor: &EventCursor) -> Result<(), EventError> {
        if !cursor.owner.ptr_eq(&Arc::downgrade(&self.identity)) {
            return Err(EventError::ForeignKernel);
        }
        Ok(())
    }

    pub fn service<S: Service>(&self, scope: &str) -> Option<ServiceHandle<S>> {
        self.service_key::<S>(scope, ServiceKey::unnamed(S::ID))
    }

    /// Acquire the current service for this name and interface.
    pub fn service_named<S: Service>(
        &self,
        scope: &str,
        name: &'static str,
    ) -> Option<ServiceHandle<S>> {
        self.service_key::<S>(scope, ServiceKey::named(S::ID, name))
    }

    fn service_key<S: Service>(&self, scope: &str, key: ServiceKey) -> Option<ServiceHandle<S>> {
        let state = self.state.lock().expect("kernel state");
        let generation = state.scopes.get(scope)?.active.as_ref()?;
        self.service_handle::<S>(scope, generation, key)
    }

    /// Acquire a service from the assembly inspected by the caller. If the
    /// scope has changed, take a fresh registry before retrying the lookup.
    pub fn service_at<S: Service>(
        &self,
        snapshot: &RegistrySnapshot,
    ) -> Result<Option<ServiceHandle<S>>, StaleRegistry> {
        self.service_key_at::<S>(snapshot, ServiceKey::unnamed(S::ID))
    }

    /// Acquire a named service only from the inspected scope revision.
    pub fn service_named_at<S: Service>(
        &self,
        snapshot: &RegistrySnapshot,
        name: &'static str,
    ) -> Result<Option<ServiceHandle<S>>, StaleRegistry> {
        self.service_key_at::<S>(snapshot, ServiceKey::named(S::ID, name))
    }

    fn service_key_at<S: Service>(
        &self,
        snapshot: &RegistrySnapshot,
        key: ServiceKey,
    ) -> Result<Option<ServiceHandle<S>>, StaleRegistry> {
        let state = self.state.lock().expect("kernel state");
        let scope = state
            .scopes
            .get(&snapshot.scope)
            .filter(|scope| scope.matches_registry(snapshot))
            .ok_or(StaleRegistry)?;
        Ok(scope
            .active
            .as_ref()
            .and_then(|generation| self.service_handle::<S>(&snapshot.scope, generation, key)))
    }

    fn service_handle<S: Service>(
        &self,
        scope: &str,
        generation: &Generation,
        key: ServiceKey,
    ) -> Option<ServiceHandle<S>> {
        let expected = generation.bindings.services.get(&key)?;
        let binding = expected.upgrade()?;
        (binding.matches::<S>(key) && generation.provider_available(binding.component()).is_ok())
            .then(|| ServiceHandle {
                state: Arc::downgrade(&self.state),
                scope: scope.to_owned(),
                key,
                expected: expected.clone(),
                marker: std::marker::PhantomData,
            })
    }

    /// Wait up to `budget` for retired calls to drain, then run ready cleanups.
    /// The budget applies to waiting for calls and tasks. Instances still held
    /// by another view remain pending. Synchronous cleanup runs to completion.
    pub fn collect_retired(&self, budget: Duration) -> ReapReport {
        self.collect_retirements(budget, |_, _| true)
    }

    /// Reclaim retired assemblies and a pending closure in one scope.
    /// The report only covers the scope incarnation found at entry. Returns
    /// `None` if the name had no scope at entry.
    /// The budget applies to waiting for calls and tasks in this scope.
    /// Synchronous cleanup runs to completion.
    pub fn collect_scope_retired(&self, name: &str, budget: Duration) -> Option<ReapReport> {
        self.collect_scope_retired_matching(name, None, budget)
    }

    /// Reclaim retirements only in the scope observed in `snapshot`.
    /// Later revisions of the same scope, including its closure, are eligible.
    /// A scope opened under the same name after closure is a different target.
    /// Waiting and cleanup follow the rules of `collect_scope_retired`.
    pub fn collect_scope_retired_at(
        &self,
        snapshot: &RegistrySnapshot,
        budget: Duration,
    ) -> Result<ReapReport, StaleRegistry> {
        self.collect_scope_retired_matching(&snapshot.scope, Some(&snapshot.incarnation), budget)
            .ok_or(StaleRegistry)
    }

    /// Wait for the calls and affected tasks of assemblies already retired
    /// when first polled. Later retirements remain separate.
    ///
    /// The scope's asynchronous wait budget is shared with event readers.
    /// Dropping the future releases its slot. This runs no cleanup callbacks.
    /// Use [Self::collect_scope_retired_at] to reclaim resources afterwards.
    /// Private candidates and other views can still hold retiring instances.
    pub async fn wait_retired_work(
        &self,
        snapshot: &RegistrySnapshot,
    ) -> Result<(), RetirementWaitError> {
        let name = &snapshot.scope;
        let through_revision = {
            let state = self.state.lock().expect("kernel state");
            state
                .scopes
                .get(name)
                .filter(|scope| scope.matches_incarnation(&snapshot.incarnation))
                .ok_or(RetirementWaitError::StaleScope)?
                .retired
                .last()
                .map(|retired| retired.generation.revision)
        };
        let Some(through_revision) = through_revision else {
            return Ok(());
        };
        let mut registration = WaitRegistration::new(Arc::downgrade(&self.state), name);
        poll_fn(|cx| {
            let mut waker = Some(cx.waker().clone());
            let mut state = self.state.lock().expect("kernel state");
            let scope = state.scopes.get_mut(name);
            let Some(scope) =
                scope.filter(|scope| scope.matches_incarnation(&snapshot.incarnation))
            else {
                // The scope observed at entry was reclaimed elsewhere.
                return Poll::Ready(Ok(()));
            };
            // Retirements are appended in revision order and removed after
            // cleanup. A revision bound observes the original work without
            // holding generations alive while an executor parks this future.
            // A racing completion acquires the same lock before notifying.
            if scope
                .retired
                .iter()
                .take_while(|retired| retired.generation.revision <= through_revision)
                .all(Retirement::work_is_idle)
            {
                return Poll::Ready(Ok(()));
            }
            registration
                .register(
                    &mut scope.event_waits,
                    &EventInterest::Retirement,
                    &mut waker,
                )
                .map_err(RetirementWaitError::AsyncWaitLimit)?;
            Poll::Pending
        })
        .await
    }

    fn collect_scope_retired_matching(
        &self,
        name: &str,
        expected: Option<&Weak<()>>,
        budget: Duration,
    ) -> Option<ReapReport> {
        let identity = {
            let state = self.state.lock().expect("kernel state");
            let scope = state.scopes.get(name)?;
            if expected.is_some_and(|identity| !scope.matches_incarnation(identity)) {
                return None;
            }
            Arc::downgrade(&scope.identity)
        };
        Some(self.collect_retirements(budget, |candidate, scope| {
            candidate == name && scope.matches_incarnation(&identity)
        }))
    }

    fn collect_retirements(
        &self,
        budget: Duration,
        includes: impl Fn(&str, &Scope) -> bool,
    ) -> ReapReport {
        let retired: Vec<_> = self
            .state
            .lock()
            .expect("kernel state")
            .scopes
            .iter()
            .filter(|(name, scope)| includes(name, scope))
            .flat_map(|(_, scope)| scope.retired.iter().cloned())
            .collect();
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
                let mut state = self.state.lock().expect("kernel state");
                let scope = state
                    .scopes
                    .get_mut(&generation.scope)
                    .expect("retiring scope");
                scope
                    .retired
                    .retain(|candidate| !Arc::ptr_eq(&candidate.generation, generation));
            }
        }
        let pending_retirements: Vec<_> = self
            .state
            .lock()
            .expect("kernel state")
            .scopes
            .iter()
            .filter(|(name, scope)| includes(name, scope))
            .flat_map(|(_, scope)| &scope.retired)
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
            closed_scopes: self.purge_closed_scopes(includes),
        }
    }

    fn purge_closed_scopes(&self, includes: impl Fn(&str, &Scope) -> bool) -> Vec<ClosedScope> {
        let ready: Vec<_> = self
            .state
            .lock()
            .expect("kernel state")
            .scopes
            .iter()
            .filter(|(name, scope)| includes(name, scope) && scope.ready_to_purge())
            .map(|(name, scope)| (name.clone(), scope.identity.clone()))
            .collect();
        let mut closed = Vec::new();
        for (scope, identity) in ready {
            let messages = {
                let mut state = self.state.lock().expect("kernel state");
                let Some(entry) = state.scopes.get_mut(&scope).filter(|entry| {
                    entry.ready_to_purge() && Arc::ptr_eq(&entry.identity, &identity)
                }) else {
                    continue;
                };
                entry.phase = ScopePhase::Purging;
                entry.messages.detach()
            };
            let message_drop_failures = messages.purge();
            let removed = self
                .state
                .lock()
                .expect("kernel state")
                .scopes
                .remove(&scope);
            drop(removed);
            closed.push(ClosedScope {
                scope,
                message_drop_failures,
            });
        }
        closed
    }
}

impl Drop for Kernel {
    fn drop(&mut self) {
        let mut wakes = WakeBatch::default();
        let mut state = self.state.lock().expect("kernel state");
        for scope in state.scopes.values_mut() {
            if let Some(generation) = &scope.active {
                generation.gate.close();
                generation
                    .task_pool
                    .cancel(generation.owners.values().map(Arc::as_ref), &mut wakes);
            }
            scope.event_waits.wake_all(&mut wakes);
        }
        state.events_changed.notify_all();
    }
}

/// A prepared assembly tied to a single runtime and base revision.
#[must_use = "drop the prepared assembly to discard it, or submit it to the kernel"]
pub struct Prepared {
    owner: Weak<()>,
    base_revision: u64,
    availability: AvailabilityBasis,
    // Abort and join private tasks before releasing their resources.
    tasks: PendingTasks,
    generation: Arc<Generation>,
    // Drop the private resources before returning the capacity reservation.
    _permit: PreparationPermit,
    cancellation: Option<PreparationAttempt>,
}

impl Prepared {
    fn discard_cancelled(&mut self) -> CommitError {
        drop(std::mem::take(&mut self.tasks));
        let mut resources = self
            .generation
            .resources
            .lock()
            .expect("assembly resources")
            .take()
            .expect("private resources");
        CommitError::Cancelled {
            cleanup: resources.finish(),
        }
    }
}

/// A configured target and its expected instance changes relative to a scope revision.
///
/// Clones share the plan, configuration objects, and registration identities.
/// Each preparation checks the same revision and eligibility. Cloning alone
/// starts nothing and reserves nothing.
#[derive(Clone)]
#[must_use = "inspect the changes or use the preview to prepare the selection"]
pub struct AssemblyPreview {
    scope: String,
    base_revision: u64,
    incarnation: Weak<()>,
    plan: Plan,
    configurations: Arc<Configurations>,
    registrations: Arc<BTreeMap<&'static str, FactoryRegistration>>,
    availability: AvailabilityBasis,
    changes: Arc<[ComponentChange]>,
    capacity: AssemblyCapacity,
    exclusive_conflicts: Vec<ExclusiveResourceConflict>,
}

impl AssemblyPreview {
    pub fn scope(&self) -> &str {
        &self.scope
    }

    pub fn base_revision(&self) -> u64 {
        self.base_revision
    }

    pub fn plan(&self) -> &Plan {
        &self.plan
    }

    /// Target instances in startup order, followed by removals in reverse
    /// dependency order.
    pub fn changes(&self) -> &[ComponentChange] {
        &self.changes
    }

    /// Capacity observed while previewing this selection. It reserves nothing,
    /// and concurrent work can change usage without advancing the revision.
    /// Preparation and commit independently enforce the current limits.
    pub fn capacity(&self) -> AssemblyCapacity {
        self.capacity
    }

    /// Occupied exclusive resources requested by instances that need to start.
    /// Each entry reflects the owner's state when read, which can change even
    /// without a new scope revision. Preparation checks ownership again.
    pub fn exclusive_resource_conflicts(&self) -> &[ExclusiveResourceConflict] {
        &self.exclusive_conflicts
    }
}

/// Usage and configured limit observed for one assembly resource.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct CapacityUsage {
    pub in_use: usize,
    /// `None` means this resource has no configured limit.
    pub limit: Option<usize>,
}

impl CapacityUsage {
    /// Unallocated units under the configured limit, if any.
    pub fn remaining(&self) -> Option<usize> {
        self.limit.map(|limit| limit.saturating_sub(self.in_use))
    }

    fn fits(&self, units: usize) -> bool {
        self.remaining().is_none_or(|remaining| units <= remaining)
    }
}

/// The instance demand and capacity observed for one assembly preview.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct AssemblyCapacity {
    /// Instances to start or restart before publication. Removed instances
    /// may still occupy slots during preparation and retirement.
    pub new_instances: usize,
    pub scope_instances: CapacityUsage,
    /// Only tracked when a kernel-wide instance limit is configured.
    pub kernel_instances: Option<CapacityUsage>,
    pub scope_preparations: CapacityUsage,
    pub kernel_preparations: CapacityUsage,
    /// A commit needs one retirement slot if it replaces an active assembly.
    pub scope_retirements: Option<CapacityUsage>,
}

impl AssemblyCapacity {
    /// Capacity blockers at observation time. This can report several limits
    /// even though a preparation or commit returns the first error it meets.
    pub fn blockers(self) -> impl Iterator<Item = CapacityBlocker> {
        [
            (!self.scope_preparations.fits(1)).then_some(CapacityBlocker::ScopePreparations),
            (!self.kernel_preparations.fits(1)).then_some(CapacityBlocker::KernelPreparations),
            (!self.scope_instances.fits(self.new_instances))
                .then_some(CapacityBlocker::ScopeInstances),
            self.kernel_instances
                .filter(|usage| !usage.fits(self.new_instances))
                .map(|_| CapacityBlocker::KernelInstances),
            self.scope_retirements
                .filter(|usage| !usage.fits(1))
                .map(|_| CapacityBlocker::ScopeRetirements),
        ]
        .into_iter()
        .flatten()
    }
}

/// A capacity limit that would prevent preparation or publication.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum CapacityBlocker {
    ScopePreparations,
    KernelPreparations,
    ScopeInstances,
    KernelInstances,
    ScopeRetirements,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ComponentChange {
    Start(&'static str),
    Retain(&'static str),
    Restart {
        component: &'static str,
        reason: RestartReason,
    },
    Remove(&'static str),
}

impl ComponentChange {
    fn new_instance(&self) -> Option<&'static str> {
        match self {
            Self::Start(component) | Self::Restart { component, .. } => Some(component),
            Self::Retain(_) | Self::Remove(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RestartReason {
    Withdrawn,
    ConfigurationChanged,
    DependenciesChanged,
    DependencyRestarted(&'static str),
}

// Insert even a partially started instance into the private resources. The
// startup future is disposed before this guard, so deferred cleanups still
// have access to dependencies and reservations when preparation is dropped.
struct StartingInstance<'a> {
    resources: &'a mut Resources,
    component: Option<Started>,
    events: ComponentEvents,
    configuration: Option<&'a Configuration>,
    lease: Option<ExclusiveLease>,
    capacity: Option<InstancePermits>,
    disposal_failure: Option<String>,
}

impl StartingInstance<'_> {
    fn context<'a>(
        &'a mut self,
        task_pool: &'a Arc<TaskPool>,
        tasks: &'a mut PendingTasks,
        cancellation: Option<&'a PreparationAttempt>,
    ) -> (StartContext<'a>, &'a mut Option<String>) {
        (
            StartContext {
                bindings: &self.resources.bindings,
                component: self.component.as_mut().expect("starting component"),
                events: &self.events,
                task_pool,
                pending_tasks: tasks,
                preparation: cancellation,
            },
            &mut self.disposal_failure,
        )
    }

    fn check_exports(&self) -> Result<(), StartupFailure> {
        let component = self.component.as_ref().expect("starting component");
        for export in &component.manifest.exports {
            let service = export.key();
            if !component.bindings.contains_key(&service) {
                return Err(StartupFailure::Component(format!(
                    "declared service {service} was not published"
                )));
            }
        }
        Ok(())
    }
}

impl Drop for StartingInstance<'_> {
    fn drop(&mut self) {
        let mut component = self.component.take().expect("starting component");
        if let Some(reason) = self.disposal_failure.take() {
            // Record the failed Future destructor with its other cleanup
            // results so exclusive resources remain quarantined.
            component
                .cleanup
                .push(Box::new(move |_| Err(reason.into())));
        }
        self.resources.start(
            component,
            self.events.owner.clone(),
            self.configuration,
            self.lease.take(),
            self.capacity.take().expect("starting instance capacity"),
        );
    }
}

enum StartupFailure {
    Component(String),
    Interrupted(Box<PrepareError>),
}

struct StartupOperation<'call, 'record> {
    future: Option<ServiceFuture<'call, StartResult>>,
    disposal_failure: &'record mut Option<String>,
}

impl StartupOperation<'_, '_> {
    fn dispose(&mut self) {
        if let Some(future) = self.future.take()
            && let Err(reason) = run_component(|| {
                drop(future);
                Ok(())
            })
        {
            *self.disposal_failure = Some(reason);
        }
    }
}

impl Drop for StartupOperation<'_, '_> {
    fn drop(&mut self) {
        self.dispose();
    }
}

async fn drive_startup(
    future: ServiceFuture<'_, StartResult>,
    cancellation: Option<&PreparationAttempt>,
    disposal_failure: &mut Option<String>,
    startup_wait: StartupWait<'_>,
) -> Result<(), StartupFailure> {
    let mut operation = StartupOperation {
        future: Some(future),
        disposal_failure,
    };
    let wake = cancellation.map(PreparationAttempt::wake_on_cancel);
    let outcome = poll_fn(|cx| {
        let current = wake.as_ref().map_or(Ok(()), |wake| wake.check(cx.waker()));
        if let Err(cause) = current.and_then(|()| startup_wait.check(cx.waker())) {
            return Poll::Ready(Err(cause));
        }
        let step = run_component(|| {
            let future = operation.future.as_mut().expect("starting future");
            match future.as_mut().poll(cx) {
                Poll::Pending => Ok(Poll::Pending),
                Poll::Ready(result) => result.map(Poll::Ready),
            }
        });
        match step {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(())) => Poll::Ready(Ok(Ok(()))),
            Err(reason) => Poll::Ready(Ok(Err(reason))),
        }
    })
    .await;
    drop(wake);
    drop(startup_wait);
    operation.dispose();
    match outcome {
        Ok(Ok(())) if operation.disposal_failure.is_some() => Err(StartupFailure::Component(
            "asynchronous startup future failed during disposal".into(),
        )),
        Ok(result) => result.map_err(StartupFailure::Component),
        Err(cause) => Err(StartupFailure::Interrupted(Box::new(cause))),
    }
}

struct Preparation {
    base_revision: u64,
    availability: AvailabilityBasis,
    resources: Resources,
    task_pool: Arc<TaskPool>,
    instance_quota: Arc<Quota>,
    permit: PreparationPermit,
}

impl Preparation {
    fn continue_starting(
        &mut self,
        tasks: &mut PendingTasks,
        cancellation: Option<&PreparationAttempt>,
    ) -> Result<(), PrepareError> {
        self.check_current(cancellation)
            .map_err(|cause| self.interrupt(tasks, cause))
    }

    fn interrupt(&mut self, tasks: &mut PendingTasks, cause: PrepareError) -> PrepareError {
        // Stop private workers before releasing dependencies and reservations.
        drop(std::mem::take(tasks));
        let cleanup = self.resources.finish();
        if cleanup.is_empty() {
            cause
        } else {
            PrepareError::Interrupted {
                cause: Box::new(cause),
                cleanup,
            }
        }
    }

    fn check_current(&self, cancellation: Option<&PreparationAttempt>) -> Result<(), PrepareError> {
        self.permit
            .check_current(self.base_revision, &self.availability, cancellation)
    }
}

struct PreparationPermit {
    state: Weak<Mutex<State>>,
    scope: String,
    serial: u64,
    components: Vec<&'static str>,
}

impl PreparationPermit {
    fn check_current(
        &self,
        base_revision: u64,
        availability: &AvailabilityBasis,
        cancellation: Option<&PreparationAttempt>,
    ) -> Result<(), PrepareError> {
        if cancellation.is_some_and(PreparationAttempt::is_cancelled) {
            return Err(PrepareError::Cancelled);
        }
        let state = self.state.upgrade().expect("owning kernel");
        let state = state.lock().expect("kernel state");
        let scope = &state.scopes[&self.scope];
        scope.check_preparation(&self.scope, base_revision, availability)
    }
}

struct StartupWaiter {
    serial: u64,
    availability: AvailabilityBasis,
    waker: Waker,
}

struct StartupWait<'a> {
    permit: &'a PreparationPermit,
    base_revision: u64,
    availability: &'a AvailabilityBasis,
}

impl StartupWait<'_> {
    fn check(&self, waker: &Waker) -> Result<(), PrepareError> {
        let waker = waker.clone();
        let previous = {
            let state = self.permit.state.upgrade().expect("owning kernel");
            let mut state = state.lock().expect("kernel state");
            let scope = state
                .scopes
                .get_mut(&self.permit.scope)
                .expect("reserved scope");
            // Check and register together so invalidation cannot miss a
            // startup that is about to yield with no source of its own wake.
            scope.check_preparation(&self.permit.scope, self.base_revision, self.availability)?;
            if let Some(waiter) = scope
                .startup_waiters
                .iter_mut()
                .find(|waiter| waiter.serial == self.permit.serial)
            {
                Some(std::mem::replace(&mut waiter.waker, waker))
            } else {
                scope.startup_waiters.push(StartupWaiter {
                    serial: self.permit.serial,
                    availability: self.availability.clone(),
                    waker,
                });
                None
            }
        };
        let _ = run_component(|| {
            drop(previous);
            Ok(())
        });
        Ok(())
    }
}

impl Drop for StartupWait<'_> {
    fn drop(&mut self) {
        let state = self.permit.state.upgrade().expect("owning kernel");
        let waiter = {
            let mut state = state.lock().expect("kernel state");
            let scope = state
                .scopes
                .get_mut(&self.permit.scope)
                .expect("reserved scope");
            scope
                .startup_waiters
                .iter()
                .position(|waiter| waiter.serial == self.permit.serial)
                .map(|index| scope.startup_waiters.swap_remove(index))
        };
        let _ = run_component(|| {
            drop(waiter);
            Ok(())
        });
    }
}

impl Drop for PreparationPermit {
    fn drop(&mut self) {
        let Some(state) = self.state.upgrade() else {
            return;
        };
        let removed = {
            let mut state = state.lock().expect("kernel state");
            state.preparing -= 1;
            let scope = state.scopes.get_mut(&self.scope).expect("reserved scope");
            scope.preparing -= 1;
            for id in &self.components {
                let held = scope
                    .preparing_components
                    .get_mut(id)
                    .expect("reserved component");
                *held -= 1;
                if *held == 0 {
                    scope.preparing_components.remove(id);
                }
            }
            if !scope.explicitly_opened
                && scope.phase == ScopePhase::Open
                && scope.preparing == 0
                && scope.active.is_none()
                && scope.availability.usable().is_none()
            {
                state.scopes.remove(&self.scope)
            } else {
                None
            }
        };
        drop(removed);
    }
}

#[derive(Clone)]
struct Retirement {
    generation: Arc<Generation>,
    owners: BTreeSet<InstanceId>,
}

impl Retirement {
    fn new(
        generation: Arc<Generation>,
        replacement: Option<&Generation>,
        wakes: &mut WakeBatch,
    ) -> Self {
        generation.gate.close();
        let removed: Vec<_> = generation
            .owners
            .iter()
            .filter(|&(id, owner)| {
                replacement
                    .and_then(|generation| generation.owners.get(id))
                    .is_none_or(|new| !Arc::ptr_eq(owner, new))
            })
            .map(|(_, owner)| owner.as_ref())
            .collect();
        generation.task_pool.cancel(removed.iter().copied(), wakes);
        let owners = removed.into_iter().map(|owner| owner.id).collect();
        Self { generation, owners }
    }

    fn work_is_idle(&self) -> bool {
        self.generation.gate.is_idle() && self.generation.task_pool.is_idle(&self.owners)
    }
}

pub(crate) struct Generation {
    state: Weak<Mutex<State>>,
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
        available: impl Fn(&str) -> bool,
        activity: &Activity,
    ) -> Vec<&'static str> {
        self.plan
            .suspensions(available)
            .into_iter()
            .map(|item| item.component)
            .filter(|component| !activity.withdrawn.contains(component))
            .collect()
    }

    fn withdraw(
        &self,
        activity: &mut Activity,
        components: &[&'static str],
        wakes: &mut WakeBatch,
    ) {
        activity.withdrawn.extend(components.iter().copied());
        self.task_pool
            .cancel(components.iter().map(|id| self.owners[id].as_ref()), wakes);
    }

    fn withdraw_failed_instance(
        &self,
        owner: &Arc<TaskOwner>,
        wakes: &mut WakeBatch,
    ) -> Vec<&'static str> {
        let component = owner.id.component;
        if !self
            .owners
            .get(component)
            .is_some_and(|active| Arc::ptr_eq(active, owner))
        {
            return Vec::new();
        }
        let mut activity = self.gate.state.lock().expect("call gate");
        let withdrawn = self.new_withdrawals(|id| id != component, &activity);
        if !withdrawn.is_empty() {
            self.withdraw(&mut activity, &withdrawn, wakes);
        }
        withdrawn
    }

    fn admit(
        self: &Arc<Self>,
        component: &'static str,
        scope_quota: Option<&Arc<Quota>>,
        kernel_quota: Option<&Arc<Quota>>,
    ) -> Result<Admission, CallError> {
        let mut activity = self.gate.state.lock().expect("call gate");
        activity.check_open(component)?;
        let scope_permit = scope_quota
            .map(|quota| quota.acquire(CallError::ScopeCallLimit))
            .transpose()?;
        let kernel_permit = kernel_quota
            .map(|quota| quota.acquire(CallError::KernelCallLimit))
            .transpose()?;
        activity.calls += 1;
        Ok(Admission {
            generation: self.clone(),
            scope_permit,
            kernel_permit,
        })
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
        critical: bool,
        task: impl for<'scope> FnOnce(TaskContext<'scope>) -> StartResult + Send + 'static,
    ) -> Result<(), CallError> {
        let (ticket, pinned) = self.reserve_task(component, name, critical)?;
        ticket.spawn(pinned, task)
    }

    pub(crate) fn spawn_async_task(
        &self,
        component: &'static str,
        name: &str,
        critical: bool,
        task: AsyncTask,
    ) -> Result<(), CallError> {
        self.task_pool.require_async_executor()?;
        let (ticket, pinned) = self.reserve_task(component, name, critical)?;
        ticket.dispatch_async(pinned, task);
        Ok(())
    }

    fn reserve_task(
        &self,
        component: &'static str,
        name: &str,
        critical: bool,
    ) -> Result<(TaskTicket, Resources), CallError> {
        let activity = self.gate.state.lock().expect("call gate");
        activity.check_open(component)?;
        let ticket = self
            .task_pool
            .add(&self.owners[component], name, critical)?;
        let resources = self.resources.lock().expect("assembly resources");
        let pinned = resources
            .as_ref()
            .expect("open resources")
            .pin(&self.plan, component);
        Ok((ticket, pinned))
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

pub(crate) fn run_component<T>(
    run: impl FnOnce() -> Result<T, crate::ComponentError>,
) -> Result<T, String> {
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

    fn is_idle(&self) -> bool {
        self.state.lock().expect("call gate").calls == 0
    }
}

pub(crate) struct Admission {
    generation: Arc<Generation>,
    scope_permit: Option<Permit>,
    kernel_permit: Option<Permit>,
}

impl Admission {
    pub(crate) fn generation(&self) -> &Arc<Generation> {
        &self.generation
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        let gate = &self.generation.gate;
        let mut state = gate.state.lock().expect("call gate");
        drop(self.scope_permit.take());
        drop(self.kernel_permit.take());
        state.calls -= 1;
        let idle = state.calls == 0;
        let retired = state.closed;
        if idle {
            gate.idle.notify_all();
        }
        drop(state);
        if idle && retired {
            wake_retirement_waiters(
                &self.generation.state,
                &self.generation.scope,
                &self.generation.task_pool,
            );
        }
    }
}

// The producers release their call or task locks before checking for waiters.
// The pool identity prevents delayed notifications reaching a reopened scope.
pub(crate) fn wake_retirement_waiters(
    state: &Weak<Mutex<State>>,
    name: &str,
    pool: &Arc<TaskPool>,
) {
    let Some(state) = state.upgrade() else {
        return;
    };
    let mut wakes = WakeBatch::default();
    let mut state = state.lock().expect("kernel state");
    if let Some(scope) = state.scopes.get_mut(name)
        && Arc::ptr_eq(&scope.task_pool, pool)
    {
        scope.event_waits.wake_retirement(&mut wakes);
    }
}

/// Failure to start or reserve an asynchronous wait for retired work.
#[derive(Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RetirementWaitError {
    StaleScope,
    AsyncWaitLimit(usize),
}

impl fmt::Display for RetirementWaitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StaleScope => f.write_str("the inspected scope no longer exists"),
            Self::AsyncWaitLimit(limit) => {
                write!(f, "the scope reached its async wait limit of {limit}")
            }
        }
    }
}

impl Error for RetirementWaitError {}

#[derive(Debug, Default, Eq, PartialEq)]
pub struct ScopeStatus {
    pub revision: u64,
    pub components: Vec<&'static str>,
}

/// Resource use observed in one scope, including work draining after a switch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct ScopeUsage {
    pub phase: ScopePhase,
    pub revision: u64,
    /// Preparations holding a slot, including private cleanup.
    pub preparations: usize,
    /// Retirements holding a slot, including cleanups already running.
    pub retirements: usize,
    /// Admitted service operations across active and retiring revisions.
    pub in_flight_calls: usize,
    /// Reserved and running tasks, including private and retiring tasks.
    pub managed_tasks: usize,
    /// Reserved and live instances, counting each retained instance once.
    pub component_instances: usize,
    /// Lifecycle records retained by the bus.
    pub lifecycle_events: usize,
    /// Topic records retained by the bus. A purging scope has detached them.
    pub topic_messages: usize,
    /// Bytes charged to retained messages, if the scope enables byte accounting.
    pub accounted_payload_bytes: Option<usize>,
    /// Registered asynchronous topic and lifecycle waits.
    pub async_event_waits: usize,
}

#[derive(Debug, Eq, PartialEq)]
pub enum ScopeClosure {
    Draining {
        preparations: usize,
        retirements: usize,
    },
    Closed,
}

#[derive(Debug, Eq, PartialEq)]
pub struct ClosedScope {
    pub scope: String,
    pub message_drop_failures: usize,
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
    pub closed_scopes: Vec<ClosedScope>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskInfo {
    pub id: u64,
    pub component: &'static str,
    pub name: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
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
pub enum OpenScopeError {
    NameInUse(String),
    ScopeLimit(usize),
}

impl fmt::Display for OpenScopeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NameInUse(name) => write!(f, "scope {name} already exists"),
            Self::ScopeLimit(limit) => write!(f, "the kernel reached its scope limit of {limit}"),
        }
    }
}

impl Error for OpenScopeError {}

#[derive(Debug, Eq, PartialEq)]
pub enum PrepareError {
    Plan(AssemblyError),
    Cancelled,
    CancellationAlreadyUsed,
    AsyncStartupRequired(&'static str),
    StaleRegistry,
    Stale {
        expected: u64,
        current: u64,
    },
    RegistrationChanged(&'static str),
    ConfigurationRequired(&'static str),
    UnexpectedConfiguration(&'static str),
    ConfigurationMismatch {
        component: &'static str,
        expected: &'static str,
        actual: &'static str,
    },
    ExclusiveResourceBusy {
        resource: &'static str,
        component: &'static str,
        holder_scope: String,
        holder_component: &'static str,
        cleanup_failed: bool,
    },
    Unavailable(&'static str),
    AvailabilityChanged(&'static str),
    ScopeClosing(String),
    ScopeLimit(usize),
    PreparationLimit(usize),
    ScopePreparationLimit {
        scope: String,
        limit: usize,
    },
    ScopeInstanceLimit {
        scope: String,
        limit: usize,
        requested: usize,
    },
    KernelInstanceLimit {
        limit: usize,
        requested: usize,
    },
    Component {
        id: &'static str,
        reason: String,
        cleanup: Vec<CleanupFailure>,
    },
    /// Preparation lost its basis while running and at least one cleanup failed.
    Interrupted {
        cause: Box<PrepareError>,
        cleanup: Vec<CleanupFailure>,
    },
    RevisionExhausted,
    PreparationExhausted,
}

impl fmt::Display for PrepareError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plan(error) => error.fmt(f),
            Self::Cancelled => f.write_str("the assembly preparation was cancelled"),
            Self::CancellationAlreadyUsed => {
                f.write_str("the cancellation control already belongs to a preparation")
            }
            Self::AsyncStartupRequired(id) => {
                write!(
                    f,
                    "component {id} requires asynchronous assembly preparation"
                )
            }
            Self::StaleRegistry => StaleRegistry.fmt(f),
            Self::Stale { expected, current } => {
                write!(
                    f,
                    "assembly preparation used revision {expected}; current revision is {current}"
                )
            }
            Self::RegistrationChanged(id) => {
                write!(f, "component {id} changed registration during planning")
            }
            Self::ConfigurationRequired(component) => {
                write!(f, "component {component} requires configuration")
            }
            Self::UnexpectedConfiguration(component) => {
                write!(f, "component {component} does not accept configuration")
            }
            Self::ConfigurationMismatch {
                component,
                expected,
                actual,
            } => write!(
                f,
                "component {component} requires configuration of type {expected}, received {actual}"
            ),
            Self::ExclusiveResourceBusy {
                resource,
                component,
                holder_scope,
                holder_component,
                cleanup_failed,
            } => {
                write!(
                    f,
                    "{component} cannot reserve {resource}; held by {holder_component} in {holder_scope}"
                )?;
                if *cleanup_failed {
                    f.write_str(" after a failed cleanup")?;
                }
                Ok(())
            }
            Self::Unavailable(id) => write!(f, "component {id} is currently unavailable"),
            Self::AvailabilityChanged(id) => {
                write!(
                    f,
                    "component {id} changed availability during assembly preparation"
                )
            }
            Self::ScopeClosing(scope) => write!(f, "scope {scope} is closing"),
            Self::ScopeLimit(limit) => write!(f, "kernel scope limit of {limit} reached"),
            Self::PreparationLimit(limit) => {
                write!(f, "kernel preparation limit of {limit} reached")
            }
            Self::ScopePreparationLimit { scope, limit } => {
                write!(f, "scope {scope} reached its preparation limit of {limit}")
            }
            Self::ScopeInstanceLimit {
                scope,
                limit,
                requested,
            } => {
                write!(
                    f,
                    "scope {scope} cannot reserve {requested} component instances within its limit of {limit}"
                )
            }
            Self::KernelInstanceLimit { limit, requested } => {
                write!(
                    f,
                    "kernel cannot reserve {requested} component instances within its limit of {limit}"
                )
            }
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
            Self::Interrupted { cause, cleanup } => {
                write!(f, "{cause} ({} cleanup failures)", cleanup.len())
            }
            Self::RevisionExhausted => f.write_str("the scope has no remaining revision numbers"),
            Self::PreparationExhausted => {
                f.write_str("the scope has no remaining preparation numbers")
            }
        }
    }
}

impl Error for PrepareError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Plan(error) => Some(error),
            Self::Interrupted { cause, .. } => Some(cause.as_ref()),
            _ => None,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum CommitError {
    ForeignKernel,
    Cancelled { cleanup: Vec<CleanupFailure> },
    ScopeClosing(String),
    Stale { expected: u64, current: u64 },
    Unavailable(&'static str),
    AvailabilityChanged(&'static str),
    RetirementBacklog { pending: usize, limit: usize },
}

impl fmt::Display for CommitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ForeignKernel => f.write_str("the assembly was prepared by a different kernel"),
            Self::Cancelled { cleanup } => write!(
                f,
                "the assembly was cancelled before publication ({} cleanup failures)",
                cleanup.len()
            ),
            Self::ScopeClosing(scope) => write!(f, "scope {scope} is closing"),
            Self::Stale { expected, current } => write!(
                f,
                "expected revision {expected}, but the active revision is {current}"
            ),
            Self::Unavailable(id) => write!(f, "component {id} is currently unavailable"),
            Self::AvailabilityChanged(id) => {
                write!(
                    f,
                    "component {id} changed availability during assembly preparation"
                )
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plan_from_before_reregistration_cannot_reserve_the_new_registration() {
        let mut builder = KernelBuilder::new();
        builder
            .register(Manifest::new("component"), |_| Ok(()))
            .unwrap();
        let kernel = builder.build();
        let old = Kernel::resolve_selection(
            &kernel.registered_components(),
            &[ComponentSelection::new("component")],
        )
        .unwrap();

        kernel.unregister_components(&["component"]).unwrap();
        let mut added = ComponentBatch::new();
        added
            .register(Manifest::new("component"), |_| Ok(()))
            .unwrap();
        kernel.register_components(added).unwrap();

        let mut state = kernel.state.lock().unwrap();
        assert!(matches!(
            kernel.reserve_preparation(&mut state, "scope", &old, None),
            Err(PrepareError::RegistrationChanged("component"))
        ));
        assert!(!state.scopes.contains_key("scope"));
    }
}
