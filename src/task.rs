use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::task::{Poll, Waker};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::message::WakeBatch;
use crate::quota::{Permit, Quota};
use crate::resource::Resources;
use crate::runtime::{Admission, State, run_component, wake_retirement_waiters};
use crate::service::ServiceAccess;
use crate::{
    CallContext, CallError, Manifest, Plan, ServiceFuture, StartResult, TaskFailure, TaskInfo,
};

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct InstanceId {
    pub(crate) component: &'static str,
    pub(crate) revision: u64,
    preparation: u64,
}

pub(crate) struct TaskOwner {
    pub(crate) id: InstanceId,
    pub(crate) manifest: Arc<Manifest>,
    cancelled: AtomicBool,
    pub(crate) state: Weak<Mutex<State>>,
    pub(crate) scope: Arc<str>,
}

impl TaskOwner {
    pub(crate) fn new(
        manifest: Arc<Manifest>,
        revision: u64,
        preparation: u64,
        state: Weak<Mutex<State>>,
        scope: Arc<str>,
    ) -> Self {
        Self {
            id: InstanceId {
                component: manifest.id,
                revision,
                preparation,
            },
            manifest,
            cancelled: AtomicBool::new(false),
            state,
            scope,
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

pub(crate) struct TaskPool {
    state: Mutex<TaskState>,
    changed: Condvar,
    limit: usize,
    kernel_quota: Option<Arc<Quota>>,
    async_executor: Option<Arc<AsyncTaskExecutor>>,
}

pub(crate) type AsyncTaskExecutor = dyn Fn(ServiceFuture<'static, ()>) + Send + Sync;
pub(crate) type AsyncTask =
    Box<dyn for<'scope> FnOnce(TaskContext<'scope>) -> ServiceFuture<'scope, StartResult> + Send>;

struct TaskEntry {
    owner: Arc<TaskOwner>,
    info: TaskInfo,
    waker: Option<Waker>,
}

#[derive(Default)]
struct TaskState {
    next: u64,
    tasks: BTreeMap<u64, TaskEntry>,
    failures: VecDeque<(InstanceId, TaskFailure)>,
    omitted: BTreeMap<InstanceId, usize>,
}

impl TaskState {
    fn has_tasks(&self, owners: &BTreeSet<InstanceId>) -> bool {
        self.tasks
            .values()
            .any(|entry| owners.contains(&entry.owner.id))
    }
}

impl TaskPool {
    pub(crate) fn new(
        limit: usize,
        kernel_quota: Option<Arc<Quota>>,
        async_executor: Option<Arc<AsyncTaskExecutor>>,
    ) -> Self {
        Self {
            state: Mutex::new(TaskState::default()),
            changed: Condvar::new(),
            limit,
            kernel_quota,
            async_executor,
        }
    }

    pub(crate) fn in_use(&self) -> usize {
        self.state.lock().expect("task pool").tasks.len()
    }

    pub(crate) fn add(
        self: &Arc<Self>,
        owner: &Arc<TaskOwner>,
        name: &str,
        critical: bool,
    ) -> Result<TaskTicket, CallError> {
        let mut state = self.state.lock().expect("task pool");
        if owner.cancelled.load(Ordering::Relaxed) {
            return Err(CallError::Withdrawn(owner.id.component));
        }
        if state.tasks.len() == self.limit {
            return Err(CallError::TaskLimit(self.limit));
        }
        let id = state
            .next
            .checked_add(1)
            .ok_or_else(|| CallError::TaskStart("task identifiers exhausted".into()))?;
        let kernel_permit = self
            .kernel_quota
            .as_ref()
            .map(|quota| quota.acquire(CallError::KernelTaskLimit))
            .transpose()?;
        state.next = id;
        state.tasks.insert(
            id,
            TaskEntry {
                owner: owner.clone(),
                info: TaskInfo {
                    id,
                    component: owner.id.component,
                    name: name.to_owned(),
                },
                waker: None,
            },
        );
        Ok(TaskTicket {
            id,
            pool: self.clone(),
            owner: owner.clone(),
            critical,
            failure: None,
            kernel_permit,
        })
    }

    pub(crate) fn require_async_executor(&self) -> Result<(), CallError> {
        self.async_executor
            .as_ref()
            .map(|_| ())
            .ok_or(CallError::AsyncTaskExecutorUnavailable)
    }

    pub(crate) fn cancel<'a>(
        &self,
        owners: impl IntoIterator<Item = &'a TaskOwner>,
        wakes: &mut WakeBatch,
    ) {
        let mut state = self.state.lock().expect("task pool");
        for owner in owners {
            owner.cancelled.store(true, Ordering::Release);
        }
        for entry in state
            .tasks
            .values_mut()
            .filter(|entry| entry.owner.is_cancelled())
        {
            if let Some(waker) = entry.waker.take() {
                wakes.push(waker);
            }
        }
        self.changed.notify_all();
    }

    pub(crate) fn wait_for_idle(&self, owners: &BTreeSet<InstanceId>, budget: Duration) -> bool {
        let state = self.state.lock().expect("task pool");
        let (state, _) = self
            .changed
            .wait_timeout_while(state, budget, |state| state.has_tasks(owners))
            .expect("task pool");
        !state.has_tasks(owners)
    }

    pub(crate) fn is_idle(&self, owners: &BTreeSet<InstanceId>) -> bool {
        !self.state.lock().expect("task pool").has_tasks(owners)
    }

    pub(crate) fn pending(&self, owners: &BTreeSet<InstanceId>) -> Vec<TaskInfo> {
        self.state
            .lock()
            .expect("task pool")
            .tasks
            .values()
            .filter(|entry| owners.contains(&entry.owner.id))
            .map(|entry| entry.info.clone())
            .collect()
    }

    pub(crate) fn take_failures(&self, owners: &BTreeSet<InstanceId>) -> (Vec<TaskFailure>, usize) {
        let mut state = self.state.lock().expect("task pool");
        let mut failures = Vec::new();
        for _ in 0..state.failures.len() {
            let (owner, failure) = state.failures.pop_front().expect("recorded task failure");
            if owners.contains(&owner) {
                failures.push(failure);
            } else {
                state.failures.push_back((owner, failure));
            }
        }
        let omitted = owners
            .iter()
            .filter_map(|owner| state.omitted.remove(owner))
            .fold(0usize, usize::saturating_add);
        (failures, omitted)
    }
}

type Task = Box<dyn for<'scope> FnOnce(TaskContext<'scope>) -> StartResult + Send>;

/// Private tasks reserve capacity during startup and wait for publication.
#[derive(Default)]
pub(crate) struct PendingTasks {
    queued: Vec<(Task, TaskTicket)>,
    async_queued: Vec<(AsyncTask, TaskTicket)>,
    async_ready: Vec<TaskLease<AsyncTask>>,
    published: Arc<OnceLock<bool>>,
    workers: Vec<JoinHandle<()>>,
}

impl PendingTasks {
    pub(crate) fn add(
        &mut self,
        pool: &Arc<TaskPool>,
        owner: &Arc<TaskOwner>,
        name: &str,
        critical: bool,
        task: impl for<'scope> FnOnce(TaskContext<'scope>) -> StartResult + Send + 'static,
    ) -> Result<(), CallError> {
        let ticket = pool.add(owner, name, critical)?;
        self.queued.push((Box::new(task), ticket));
        Ok(())
    }

    pub(crate) fn add_async(
        &mut self,
        pool: &Arc<TaskPool>,
        owner: &Arc<TaskOwner>,
        name: &str,
        critical: bool,
        task: AsyncTask,
    ) -> Result<(), CallError> {
        pool.require_async_executor()?;
        let ticket = pool.add(owner, name, critical)?;
        self.async_queued.push((task, ticket));
        Ok(())
    }

    pub(crate) fn park(
        &mut self,
        resources: &Resources,
        plan: &Plan,
    ) -> Result<(), (&'static str, CallError)> {
        for (task, ticket) in std::mem::take(&mut self.async_queued) {
            self.async_ready.push(TaskLease {
                task,
                resources: resources.pin(plan, ticket.owner.id.component),
                ticket,
            });
        }
        for (task, ticket) in std::mem::take(&mut self.queued) {
            let id = ticket.owner.id.component;
            let lease = TaskLease {
                task,
                resources: resources.pin(plan, id),
                ticket,
            };
            let published = self.published.clone();
            let worker = std::thread::Builder::new()
                .spawn(move || {
                    if *published.wait() && !lease.ticket.owner.is_cancelled() {
                        lease.run();
                    }
                })
                .map_err(|error| (id, CallError::TaskStart(error.to_string())))?;
            self.workers.push(worker);
        }
        Ok(())
    }

    pub(crate) fn activate(&mut self) {
        self.published.set(true).expect("private task decision");
        self.workers.clear();
        for lease in self.async_ready.drain(..) {
            lease.ticket.dispatch_async(lease.resources, lease.task);
        }
    }
}

impl Drop for PendingTasks {
    fn drop(&mut self) {
        if !self.workers.is_empty() {
            self.published.set(false).expect("private task decision");
            for worker in self.workers.drain(..) {
                let _ = worker.join();
            }
        }
    }
}

pub(crate) struct TaskTicket {
    id: u64,
    pool: Arc<TaskPool>,
    owner: Arc<TaskOwner>,
    critical: bool,
    failure: Option<String>,
    kernel_permit: Option<Permit>,
}

impl TaskTicket {
    fn context(&self) -> TaskContext<'_> {
        TaskContext {
            pool: &self.pool,
            owner: &self.owner,
        }
    }

    fn report_critical_failure(&self, wakes: &mut WakeBatch) {
        if self.critical
            && let Some(reason) = &self.failure
            && let Some(state) = self.owner.state.upgrade()
        {
            let task = self.pool.state.lock().expect("task pool").tasks[&self.id]
                .info
                .clone();
            state
                .lock()
                .expect("kernel state")
                .report_critical_task_failure(
                    &self.owner.scope,
                    &self.owner,
                    TaskFailure {
                        task,
                        reason: reason.clone(),
                    },
                    wakes,
                );
        }
    }

    fn register_poll(&self, waker: &Waker) -> bool {
        let waker = waker.clone();
        let mut state = self.pool.state.lock().expect("task pool");
        if self.owner.is_cancelled() {
            return false;
        }
        let previous = state
            .tasks
            .get_mut(&self.id)
            .expect("registered task")
            .waker
            .replace(waker);
        drop(state);
        drop(previous);
        true
    }

    pub(crate) fn spawn(
        self,
        resources: Resources,
        task: impl for<'scope> FnOnce(TaskContext<'scope>) -> StartResult + Send + 'static,
    ) -> Result<(), CallError> {
        let lease = TaskLease {
            task,
            resources,
            ticket: self,
        };
        std::thread::Builder::new()
            .spawn(move || lease.run())
            .map_err(|error| CallError::TaskStart(error.to_string()))?;
        Ok(())
    }

    pub(crate) fn dispatch_async(self, resources: Resources, task: AsyncTask) {
        let executor = self
            .pool
            .async_executor
            .clone()
            .expect("async task executor");
        let lease = AsyncTaskLease {
            task: Some(task),
            _resources: resources,
            completion: AsyncTaskCompletion {
                ticket: Some(self),
                finished: false,
            },
        };
        let _ = run_component(|| {
            executor(Box::pin(lease.run()));
            Ok(())
        });
    }
}

struct TaskLease<F> {
    // Keep the task reservation and its dependencies through callback disposal,
    // including when thread creation fails or a private assembly is discarded.
    task: F,
    resources: Resources,
    ticket: TaskTicket,
}

impl<F: for<'scope> FnOnce(TaskContext<'scope>) -> StartResult> TaskLease<F> {
    fn run(self) {
        let Self {
            task,
            resources,
            mut ticket,
        } = self;
        let mut wakes = WakeBatch::default();
        ticket.failure = run_component(|| task(ticket.context())).err();
        ticket.report_critical_failure(&mut wakes);
        drop(resources);
        drop(ticket);
    }
}

struct AsyncTaskLease {
    task: Option<AsyncTask>,
    _resources: Resources,
    completion: AsyncTaskCompletion,
}

impl AsyncTaskLease {
    async fn run(mut self) {
        let ticket = self.completion.ticket.as_ref().expect("dispatched task");
        let mut callback = None;
        let outcome = poll_fn(|cx| {
            let step = run_component(|| {
                if !ticket.register_poll(cx.waker()) {
                    return Ok(Poll::Ready(()));
                }
                let future = callback.get_or_insert_with(|| {
                    self.task.take().expect("unstarted task")(ticket.context())
                });
                match future.as_mut().poll(cx) {
                    Poll::Pending => Ok(Poll::Pending),
                    Poll::Ready(result) => result.map(Poll::Ready),
                }
            });
            match step {
                Ok(Poll::Pending) => Poll::Pending,
                Ok(Poll::Ready(())) => Poll::Ready(Ok(())),
                Err(reason) => Poll::Ready(Err(reason)),
            }
        })
        .await;
        let disposal = run_component(|| {
            drop(callback);
            drop(self.task.take());
            Ok(())
        });
        self.completion.finished = true;
        self.completion
            .ticket
            .as_mut()
            .expect("dispatched task")
            .failure = outcome.and(disposal).err();
    }
}

struct AsyncTaskCompletion {
    ticket: Option<TaskTicket>,
    finished: bool,
}

impl Drop for AsyncTaskCompletion {
    fn drop(&mut self) {
        let mut wakes = WakeBatch::default();
        let mut ticket = self.ticket.take().expect("dispatched task");
        if !self.finished && !ticket.owner.is_cancelled() {
            ticket.failure = Some("executor dropped the task before completion".into());
        }
        ticket.report_critical_failure(&mut wakes);
        drop(ticket);
    }
}

impl Drop for TaskTicket {
    fn drop(&mut self) {
        let mut state = self.pool.state.lock().expect("task pool");
        let TaskEntry { owner, info, waker } =
            state.tasks.remove(&self.id).expect("registered task");
        if let Some(reason) = self.failure.take() {
            if state.failures.len() == self.pool.limit
                && let Some((discarded, _)) = state.failures.pop_front()
            {
                let omitted = state.omitted.entry(discarded).or_default();
                *omitted = omitted.saturating_add(1);
            }
            state
                .failures
                .push_back((owner.id, TaskFailure { task: info, reason }));
        }
        drop(self.kernel_permit.take());
        self.pool.changed.notify_all();
        drop(state);
        let _ = run_component(|| {
            drop(waker);
            Ok(())
        });
        if owner.is_cancelled() {
            wake_retirement_waiters(&owner.state, &owner.scope, &self.pool);
        }
    }
}

/// A managed task's cancellation signal and access to its component's declared services.
pub struct TaskContext<'a> {
    pool: &'a TaskPool,
    owner: &'a TaskOwner,
}

/// The original name for the cancellation interface of a managed task.
pub type TaskCancellation<'a> = TaskContext<'a>;

impl TaskContext<'_> {
    pub fn is_cancelled(&self) -> bool {
        self.owner.is_cancelled()
    }

    /// Return whether cancellation was requested before the waiting budget expired.
    pub fn wait(&self, budget: Duration) -> bool {
        let state = self.pool.state.lock().expect("task pool");
        let (_state, _) = self
            .pool
            .changed
            .wait_timeout_while(state, budget, |_| !self.is_cancelled())
            .expect("task pool");
        self.is_cancelled()
    }

    /// Run work with the owner's declared dependencies in its current assembly.
    /// Each operation consumes one top-level call slot. Once admitted, its
    /// borrowed service view stays valid until the callback returns, with the
    /// same provider withdrawal checks as other calls.
    ///
    /// ```compile_fail
    /// use aios_kernel::{CallContext, TaskContext};
    /// fn retain_context(task: &TaskContext<'_>) -> CallContext<'static> {
    ///     task.with_services(|services| services).unwrap()
    /// }
    /// ```
    pub fn with_services<R>(
        &self,
        run: impl for<'call> FnOnce(CallContext<'call>) -> R,
    ) -> Result<R, CallError> {
        let operation = self.admit()?;
        Ok(run(self.services(&operation)))
    }

    /// Await a task's declared service operation on its chosen executor.
    /// The first poll requests admission. The service view and call permits
    /// are held until the callback completes or its future finishes dropping.
    ///
    /// ```compile_fail
    /// use aios_kernel::{CallContext, TaskContext};
    /// async fn retain_context(task: &TaskContext<'_>) -> CallContext<'static> {
    ///     task.with_services_async(|services| Box::pin(async move { services }))
    ///         .await
    ///         .unwrap()
    /// }
    /// ```
    pub async fn with_services_async<R>(
        &self,
        run: impl for<'call> FnOnce(CallContext<'call>) -> ServiceFuture<'call, R>,
    ) -> Result<R, CallError> {
        let operation = self.admit()?;
        Ok(run(self.services(&operation)).await)
    }

    fn admit(&self) -> Result<Admission, CallError> {
        let state = self.owner.state.upgrade().ok_or(CallError::Retired)?;
        state.lock().expect("kernel state").admit_task(self.owner)
    }

    fn services<'call>(&'call self, operation: &'call Admission) -> CallContext<'call> {
        let generation = operation.generation();
        CallContext {
            owner: &self.owner.manifest,
            bindings: &generation.bindings,
            access: ServiceAccess::Committed(generation),
        }
    }
}
