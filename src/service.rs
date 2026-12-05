use std::any::Any;
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use crate::assembly::DependencyRoutes;
use crate::configuration::ImportRoute;
use crate::preparation_cancellation::PreparationAttempt;
use crate::runtime::{Admission, Generation, State};
use crate::task::{PendingTasks, TaskOwner, TaskPool};
use crate::{ComponentEvents, Manifest, Service, ServiceId, ServiceKey, TaskContext};

pub type ComponentError = Box<dyn Error + Send + Sync>;
pub type StartResult = Result<(), ComponentError>;
/// An asynchronous operation that may borrow its service for one admitted call.
pub type ServiceFuture<'call, R> = Pin<Box<dyn Future<Output = R> + Send + 'call>>;
pub(crate) type Cleanup = Box<dyn for<'call> FnOnce(CallContext<'call>) -> StartResult + Send>;

#[derive(Clone)]
pub(crate) struct Bindings {
    pub(crate) services: BTreeMap<ServiceKey, Weak<Binding>>,
    routes: Arc<DependencyRoutes>,
}

impl Bindings {
    pub(crate) fn new(routes: Arc<DependencyRoutes>) -> Self {
        Self {
            services: BTreeMap::new(),
            routes,
        }
    }
}

pub(crate) struct Binding {
    owner: Arc<Manifest>,
    instance: Arc<TaskOwner>,
    service: Box<dyn Any + Send + Sync>,
}

#[derive(Clone, Copy)]
pub(crate) enum ServiceAccess<'view> {
    Committed(&'view Arc<Generation>),
    Preparing,
    Cleaning,
}

impl Binding {
    pub(crate) fn matches<S: Service>(&self, key: ServiceKey) -> bool {
        self.owner
            .exports
            .iter()
            .any(|export| export.matches::<S>(key))
    }

    pub(crate) fn component(&self) -> &'static str {
        self.owner.id
    }

    fn invocation<'call, S: Service>(
        &'call self,
        bindings: &'call Bindings,
        access: ServiceAccess<'call>,
        key: ServiceKey,
    ) -> Result<(&'call S::Api, CallContext<'call>), CallError> {
        if !self.matches::<S>(key) {
            return Err(CallError::InterfaceMismatch(key.service).with_name(key.name));
        }
        match access {
            ServiceAccess::Committed(generation) => {
                generation.provider_available(self.component())?
            }
            ServiceAccess::Preparing if self.instance.is_cancelled() => {
                return Err(CallError::Withdrawn(self.component()));
            }
            _ => {}
        }
        let api = self
            .service
            .downcast_ref::<Box<S::Api>>()
            .ok_or_else(|| CallError::InterfaceMismatch(key.service).with_name(key.name))?;
        Ok((
            api,
            CallContext {
                owner: &self.owner,
                bindings,
                access,
            },
        ))
    }
}

pub(crate) struct Started {
    pub(crate) manifest: Arc<Manifest>,
    pub(crate) bindings: BTreeMap<ServiceKey, Arc<Binding>>,
    pub(crate) cleanup: Vec<Cleanup>,
}

impl Started {
    pub(crate) fn new(manifest: Arc<Manifest>) -> Self {
        Self {
            manifest,
            bindings: BTreeMap::new(),
            cleanup: Vec::new(),
        }
    }
}

/// Capabilities borrowed by a component during startup.
pub struct StartContext<'a> {
    pub(crate) bindings: &'a Bindings,
    pub(crate) component: &'a mut Started,
    pub(crate) events: &'a ComponentEvents,
    pub(crate) task_pool: &'a Arc<TaskPool>,
    pub(crate) pending_tasks: &'a mut PendingTasks,
    pub(crate) preparation: Option<&'a PreparationAttempt>,
}

impl StartContext<'_> {
    /// Whether the host requested cancellation of this preparation.
    pub fn preparation_cancelled(&self) -> bool {
        self.preparation
            .is_some_and(PreparationAttempt::is_cancelled)
    }

    /// Wait for a cancellation request, returning false when the wait budget
    /// expires or the host prepared this assembly without cancellation control.
    pub fn wait_for_preparation_cancellation(&self, budget: Duration) -> bool {
        self.preparation.is_some_and(|attempt| attempt.wait(budget))
    }

    /// Obtain this instance's declared event access. The handle can be passed
    /// to the service or its owned tasks and becomes usable on commit.
    pub fn events(&self) -> ComponentEvents {
        self.events.clone()
    }

    /// Reserve a managed background task for this component. Its callback can
    /// start after publication and its resources remain available until it exits.
    /// Preparation uses both the scope limit and any configured kernel task limit.
    pub fn spawn_on_activation(
        &mut self,
        name: &str,
        task: impl for<'scope> FnOnce(TaskContext<'scope>) -> StartResult + Send + 'static,
    ) -> Result<(), CallError> {
        self.pending_tasks
            .add(self.task_pool, &self.events.owner, name, false, task)
    }

    /// A managed activation task whose error or panic withdraws its instance.
    pub fn spawn_critical_on_activation(
        &mut self,
        name: &str,
        task: impl for<'scope> FnOnce(TaskContext<'scope>) -> StartResult + Send + 'static,
    ) -> Result<(), CallError> {
        self.pending_tasks
            .add(self.task_pool, &self.events.owner, name, true, task)
    }

    /// Reserve an asynchronous task for dispatch after this instance commits.
    /// It uses the host's executor and the normal background task quota.
    pub fn spawn_on_activation_async(
        &mut self,
        name: &str,
        task: impl for<'scope> FnOnce(TaskContext<'scope>) -> ServiceFuture<'scope, StartResult>
        + Send
        + 'static,
    ) -> Result<(), CallError> {
        self.pending_tasks.add_async(
            self.task_pool,
            &self.events.owner,
            name,
            false,
            Box::new(task),
        )
    }

    /// Reserve an asynchronous activation task that determines availability.
    pub fn spawn_critical_on_activation_async(
        &mut self,
        name: &str,
        task: impl for<'scope> FnOnce(TaskContext<'scope>) -> ServiceFuture<'scope, StartResult>
        + Send
        + 'static,
    ) -> Result<(), CallError> {
        self.pending_tasks.add_async(
            self.task_pool,
            &self.events.owner,
            name,
            true,
            Box::new(task),
        )
    }

    pub fn with_dependency<S: Service, R>(
        &self,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> R,
    ) -> Result<R, CallError> {
        self.context().with_dependency::<S, R>(run)
    }

    pub fn with_dependency_named<S: Service, R>(
        &self,
        name: &'static str,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> R,
    ) -> Result<R, CallError> {
        self.context().with_dependency_named::<S, R>(name, run)
    }

    /// Await a dependency in the private startup view.
    pub fn with_dependency_async<'startup, S: Service, R: 'startup>(
        &'startup self,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> ServiceFuture<'call, R>
        + Send
        + 'startup,
    ) -> impl Future<Output = Result<R, CallError>> + Send + 'startup {
        let context = self.context();
        async move { context.with_dependency_async::<S, R>(run).await }
    }

    /// Await a named dependency in the private startup view.
    pub fn with_dependency_named_async<'startup, S: Service, R: 'startup>(
        &'startup self,
        name: &'static str,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> ServiceFuture<'call, R>
        + Send
        + 'startup,
    ) -> impl Future<Output = Result<R, CallError>> + Send + 'startup {
        let context = self.context();
        async move { context.with_dependency_named_async::<S, R>(name, run).await }
    }

    /// Inspect and invoke the group's members during startup.
    pub fn dependency_group<S: Service>(
        &self,
        name: &'static str,
    ) -> Result<impl ExactSizeIterator<Item = DependencyMember<'_, S>>, CallError> {
        self.context().dependency_group::<S>(name)
    }

    /// Install a declared implementation into the private, prepared assembly.
    pub fn publish<S: Service>(&mut self, service: Box<S::Api>) -> StartResult {
        self.publish_key::<S>(ServiceKey::unnamed(S::ID), service)
    }

    /// Install the implementation for a named declaration.
    pub fn publish_named<S: Service>(
        &mut self,
        name: &'static str,
        service: Box<S::Api>,
    ) -> StartResult {
        self.publish_key::<S>(ServiceKey::named(S::ID, name), service)
    }

    fn publish_key<S: Service>(&mut self, key: ServiceKey, service: Box<S::Api>) -> StartResult {
        let manifest = &self.component.manifest;
        if !manifest
            .exports
            .iter()
            .any(|export| export.matches::<S>(key))
        {
            return Err(format!("{} did not declare export {key}", manifest.id).into());
        }
        let std::collections::btree_map::Entry::Vacant(entry) = self.component.bindings.entry(key)
        else {
            return Err(format!("{} published {key} twice", manifest.id).into());
        };
        entry.insert(Arc::new(Binding {
            owner: manifest.clone(),
            instance: self.events.owner.clone(),
            service: Box::new(service),
        }));
        Ok(())
    }

    /// Own a synchronous cleanup in the component, including failed startup.
    pub fn defer(
        &mut self,
        cleanup: impl for<'call> FnOnce(CallContext<'call>) -> StartResult + Send + 'static,
    ) {
        self.component.cleanup.push(Box::new(cleanup));
    }

    fn context(&self) -> CallContext<'_> {
        CallContext {
            owner: &self.component.manifest,
            bindings: self.bindings,
            access: ServiceAccess::Preparing,
        }
    }
}

/// A service invocation's borrowed view of its declared dependencies.
pub struct CallContext<'a> {
    pub(crate) owner: &'a Manifest,
    pub(crate) bindings: &'a Bindings,
    pub(crate) access: ServiceAccess<'a>,
}

impl<'view> CallContext<'view> {
    /// Dispatch against the same service view as the outer call, including during drain.
    pub fn with_dependency<S: Service, R>(
        &self,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> R,
    ) -> Result<R, CallError> {
        self.with_dependency_key::<S, R>(ServiceKey::unnamed(S::ID), run)
    }

    /// Dispatch to the declared name in the same service view as the outer call.
    pub fn with_dependency_named<S: Service, R>(
        &self,
        name: &'static str,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> R,
    ) -> Result<R, CallError> {
        self.with_dependency_key::<S, R>(ServiceKey::named(S::ID, name), run)
    }

    fn with_dependency_key<S: Service, R>(
        &self,
        key: ServiceKey,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> R,
    ) -> Result<R, CallError> {
        self.dependency::<S>(key)?.call(run)
    }

    /// Await a declared dependency while keeping the outer call's service view.
    pub async fn with_dependency_async<S: Service, R>(
        &self,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> ServiceFuture<'call, R>,
    ) -> Result<R, CallError> {
        self.with_dependency_key_async::<S, R>(ServiceKey::unnamed(S::ID), run)
            .await
    }

    /// Await a named dependency while keeping the outer call's service view.
    pub async fn with_dependency_named_async<S: Service, R>(
        &self,
        name: &'static str,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> ServiceFuture<'call, R>,
    ) -> Result<R, CallError> {
        self.with_dependency_key_async::<S, R>(ServiceKey::named(S::ID, name), run)
            .await
    }

    async fn with_dependency_key_async<S: Service, R>(
        &self,
        key: ServiceKey,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> ServiceFuture<'call, R>,
    ) -> Result<R, CallError> {
        self.dependency::<S>(key)?.call_async(run).await
    }

    /// Return the declared group in configuration order. Each member has its
    /// own admission check, so the consumer can stop or continue between calls.
    ///
    /// ```compile_fail
    /// use aios_kernel::{DependencyMember, Service, ServiceHandle, ServiceId};
    /// struct Step;
    /// impl Service for Step {
    ///     const ID: ServiceId = ServiceId { name: "step", major: 1 };
    ///     type Api = ();
    /// }
    /// fn keep_member(handle: &ServiceHandle<Step>) -> DependencyMember<'static, Step> {
    ///     handle.call(|_, ctx| ctx.dependency_group::<Step>("steps").unwrap().next().unwrap())
    ///         .unwrap()
    /// }
    /// ```
    pub fn dependency_group<S: Service>(
        &self,
        name: &'static str,
    ) -> Result<impl ExactSizeIterator<Item = DependencyMember<'view, S>> + use<'view, S>, CallError>
    {
        let key = ServiceKey::named(S::ID, name);
        self.require_import::<S>(key, true)?;
        let bindings = self.bindings;
        let access = self.access;
        let targets = bindings.routes[self.owner.id][&key]
            .group_targets()
            .expect("declared group in the service view");
        Ok(targets.iter().copied().map(move |target| DependencyMember {
            bindings,
            access,
            target,
            requested: target,
            marker: std::marker::PhantomData,
        }))
    }

    fn require_import<S: Service>(&self, key: ServiceKey, group: bool) -> Result<(), CallError> {
        if !self
            .owner
            .imports
            .iter()
            .any(|import| import.matches::<S>(key) && import.is_group() == group)
        {
            return Err(CallError::UndeclaredDependency {
                component: self.owner.id,
                service: key.service,
            }
            .with_name(key.name));
        }
        Ok(())
    }

    fn dependency<S: Service>(
        &self,
        key: ServiceKey,
    ) -> Result<DependencyMember<'view, S>, CallError> {
        self.require_import::<S>(key, false)?;
        let target = self
            .bindings
            .routes
            .get(self.owner.id)
            .and_then(|routes| routes.get(&key))
            .and_then(ImportRoute::single_target)
            .unwrap_or(key);
        Ok(DependencyMember {
            bindings: self.bindings,
            access: self.access,
            target,
            requested: key,
            marker: std::marker::PhantomData,
        })
    }

    /// Run owned background work under the calling component. Tasks are admitted
    /// only while its committed assembly accepts new work.
    pub fn spawn_task(
        &self,
        name: &str,
        task: impl for<'scope> FnOnce(TaskContext<'scope>) -> StartResult + Send + 'static,
    ) -> Result<(), CallError> {
        let ServiceAccess::Committed(generation) = self.access else {
            return Err(CallError::TaskOutsideCall);
        };
        generation.spawn_task(self.owner.id, name, false, task)
    }

    /// Run a task whose error or panic withdraws this component instance and
    /// the components that require it in each affected service view.
    pub fn spawn_critical_task(
        &self,
        name: &str,
        task: impl for<'scope> FnOnce(TaskContext<'scope>) -> StartResult + Send + 'static,
    ) -> Result<(), CallError> {
        let ServiceAccess::Committed(generation) = self.access else {
            return Err(CallError::TaskOutsideCall);
        };
        generation.spawn_task(self.owner.id, name, true, task)
    }

    /// Start an owned task on the host's asynchronous executor.
    pub fn spawn_task_async(
        &self,
        name: &str,
        task: impl for<'scope> FnOnce(TaskContext<'scope>) -> ServiceFuture<'scope, StartResult>
        + Send
        + 'static,
    ) -> Result<(), CallError> {
        let ServiceAccess::Committed(generation) = self.access else {
            return Err(CallError::TaskOutsideCall);
        };
        generation.spawn_async_task(self.owner.id, name, false, Box::new(task))
    }

    /// Start an asynchronous task that determines this instance's availability.
    pub fn spawn_critical_task_async(
        &self,
        name: &str,
        task: impl for<'scope> FnOnce(TaskContext<'scope>) -> ServiceFuture<'scope, StartResult>
        + Send
        + 'static,
    ) -> Result<(), CallError> {
        let ServiceAccess::Committed(generation) = self.access else {
            return Err(CallError::TaskOutsideCall);
        };
        generation.spawn_async_task(self.owner.id, name, true, Box::new(task))
    }
}

/// A declared group's member borrowed from the current service view.
pub struct DependencyMember<'view, S> {
    bindings: &'view Bindings,
    access: ServiceAccess<'view>,
    target: ServiceKey,
    requested: ServiceKey,
    marker: std::marker::PhantomData<fn() -> S>,
}

impl<S: Service> DependencyMember<'_, S> {
    /// The address of the selected provider within this scope.
    pub fn key(&self) -> ServiceKey {
        self.target
    }

    pub fn call<R>(
        &self,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> R,
    ) -> Result<R, CallError> {
        let binding = self.binding()?;
        let (api, context) = binding.invocation::<S>(self.bindings, self.access, self.target)?;
        Ok(run(api, context))
    }

    pub async fn call_async<R>(
        &self,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> ServiceFuture<'call, R>,
    ) -> Result<R, CallError> {
        let binding = self.binding()?;
        let (api, context) = binding.invocation::<S>(self.bindings, self.access, self.target)?;
        Ok(run(api, context).await)
    }

    fn binding(&self) -> Result<Arc<Binding>, CallError> {
        resolve_binding(self.bindings, self.target).map_err(|_| {
            CallError::Unavailable(self.requested.service).with_name(self.requested.name)
        })
    }
}

/// A callable handle to one service instance in one scope. The inner service is
/// borrowed for each call. The handle remains valid while the instance is reused.
pub struct ServiceHandle<S> {
    pub(crate) state: Weak<Mutex<State>>,
    pub(crate) scope: String,
    pub(crate) key: ServiceKey,
    pub(crate) expected: Weak<Binding>,
    pub(crate) marker: std::marker::PhantomData<fn() -> S>,
}

impl<S: Service> ServiceHandle<S> {
    /// Start a call if the bound instance can accept work in the scope.
    ///
    /// The callback's result cannot borrow the service.
    ///
    /// ```compile_fail
    /// use aios_kernel::{Service, ServiceHandle, ServiceId};
    /// struct Text;
    /// impl Service for Text {
    ///     const ID: ServiceId = ServiceId { name: "text", major: 1 };
    ///     type Api = String;
    /// }
    /// fn leak(handle: &ServiceHandle<Text>) -> &str {
    ///     handle.call(|service, _| service.as_str()).unwrap()
    /// }
    /// ```
    pub fn call<R>(
        &self,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> R,
    ) -> Result<R, CallError> {
        let admission = self.admit()?;
        let generation = admission.generation();
        let binding = resolve_binding(&generation.bindings, self.key)?;
        let (api, context) = binding.invocation::<S>(
            &generation.bindings,
            ServiceAccess::Committed(generation),
            self.key,
        )?;
        Ok(run(api, context))
    }

    /// Await a service call on the host's executor. The first poll attempts
    /// admission. The call holds its view until its callback future completes
    /// or has been dropped.
    ///
    /// ```compile_fail
    /// use aios_kernel::{Service, ServiceHandle, ServiceId};
    /// struct Text;
    /// impl Service for Text {
    ///     const ID: ServiceId = ServiceId { name: "text", major: 1 };
    ///     type Api = String;
    /// }
    /// async fn leak(handle: &ServiceHandle<Text>) -> &str {
    ///     handle
    ///         .call_async(|service, _| Box::pin(async move { service.as_str() }))
    ///         .await
    ///         .unwrap()
    /// }
    /// ```
    pub async fn call_async<R>(
        &self,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> ServiceFuture<'call, R>,
    ) -> Result<R, CallError> {
        let admission = self.admit()?;
        let generation = admission.generation();
        let binding = resolve_binding(&generation.bindings, self.key)?;
        let (api, context) = binding.invocation::<S>(
            &generation.bindings,
            ServiceAccess::Committed(generation),
            self.key,
        )?;
        Ok(run(api, context).await)
    }

    fn admit(&self) -> Result<Admission, CallError> {
        let state = self.state.upgrade().ok_or(CallError::Retired)?;
        state
            .lock()
            .expect("kernel state")
            .admit(&self.scope, self.key, &self.expected)
    }
}

fn resolve_binding(bindings: &Bindings, key: ServiceKey) -> Result<Arc<Binding>, CallError> {
    bindings
        .services
        .get(&key)
        .and_then(Weak::upgrade)
        .ok_or_else(|| CallError::Unavailable(key.service).with_name(key.name))
}

#[derive(Debug, Eq, PartialEq)]
pub enum CallError {
    Retired,
    Withdrawn(&'static str),
    Unavailable(ServiceId),
    InterfaceMismatch(ServiceId),
    UndeclaredDependency {
        component: &'static str,
        service: ServiceId,
    },
    NamedService {
        name: &'static str,
        error: Box<CallError>,
    },
    ScopeCallLimit(usize),
    KernelCallLimit(usize),
    TaskOutsideCall,
    AsyncTaskExecutorUnavailable,
    TaskLimit(usize),
    KernelTaskLimit(usize),
    TaskStart(String),
}

impl CallError {
    fn with_name(self, name: Option<&'static str>) -> Self {
        match name {
            Some(name) => Self::NamedService {
                name,
                error: Box::new(self),
            },
            None => self,
        }
    }
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Retired => f.write_str("the assembly is retired"),
            Self::Withdrawn(component) => write!(f, "component {component} was withdrawn"),
            Self::Unavailable(service) => write!(f, "service {service} is unavailable"),
            Self::InterfaceMismatch(service) => write!(f, "different Rust contract for {service}"),
            Self::UndeclaredDependency { component, service } => {
                write!(f, "{component} did not declare dependency {service}")
            }
            Self::NamedService { name, error } => write!(f, "{error} (service name {name})"),
            Self::ScopeCallLimit(limit) => {
                write!(
                    f,
                    "the scope reached its concurrent service call limit of {limit}"
                )
            }
            Self::KernelCallLimit(limit) => {
                write!(
                    f,
                    "the kernel reached its concurrent service call limit of {limit}"
                )
            }
            Self::TaskOutsideCall => {
                f.write_str("background work requires a committed service call")
            }
            Self::AsyncTaskExecutorUnavailable => {
                f.write_str("the host did not configure an asynchronous task executor")
            }
            Self::TaskLimit(limit) => {
                write!(f, "the scope reached its background task limit of {limit}")
            }
            Self::KernelTaskLimit(limit) => {
                write!(f, "the kernel reached its background task limit of {limit}")
            }
            Self::TaskStart(reason) => write!(f, "failed to start background work: {reason}"),
        }
    }
}

impl Error for CallError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::NamedService { error, .. } => Some(error.as_ref()),
            _ => None,
        }
    }
}
