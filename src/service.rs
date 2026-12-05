use std::any::Any;
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::sync::{Arc, Mutex, Weak};

use crate::runtime::{Generation, State};
use crate::{ComponentEvents, Manifest, Service, ServiceId, TaskCancellation};

pub type ComponentError = Box<dyn Error + Send + Sync>;
pub type StartResult = Result<(), ComponentError>;
pub(crate) type Cleanup = Box<dyn for<'call> FnOnce(CallContext<'call>) -> StartResult + Send>;
pub(crate) type Bindings = BTreeMap<ServiceId, Weak<Binding>>;

pub(crate) struct Binding {
    owner: Arc<Manifest>,
    service: Box<dyn Any + Send + Sync>,
}

impl Binding {
    pub(crate) fn matches<S: Service>(&self) -> bool {
        self.owner
            .exports
            .iter()
            .any(|export| export.matches::<S>())
    }

    pub(crate) fn component(&self) -> &'static str {
        self.owner.id
    }
}

pub(crate) struct Started {
    pub(crate) manifest: Arc<Manifest>,
    pub(crate) bindings: BTreeMap<ServiceId, Arc<Binding>>,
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
}

impl StartContext<'_> {
    /// Obtain this instance's declared event access. The handle can be passed
    /// to the service or its owned tasks and becomes usable on commit.
    pub fn events(&self) -> ComponentEvents {
        self.events.clone()
    }

    pub fn with_dependency<S: Service, R>(
        &self,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> R,
    ) -> Result<R, CallError> {
        self.context().with_dependency::<S, R>(run)
    }

    /// Install a declared implementation into the private, prepared assembly.
    pub fn publish<S: Service>(&mut self, service: Box<S::Api>) -> StartResult {
        let manifest = &self.component.manifest;
        if !manifest.exports.iter().any(|export| export.matches::<S>()) {
            return Err(format!("{} did not declare export {}", manifest.id, S::ID).into());
        }
        let std::collections::btree_map::Entry::Vacant(entry) =
            self.component.bindings.entry(S::ID)
        else {
            return Err(format!("{} published {} twice", manifest.id, S::ID).into());
        };
        entry.insert(Arc::new(Binding {
            owner: manifest.clone(),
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
            generation: None,
        }
    }
}

/// A service invocation's borrowed view of its declared dependencies.
pub struct CallContext<'a> {
    pub(crate) owner: &'a Manifest,
    pub(crate) bindings: &'a Bindings,
    pub(crate) generation: Option<&'a Arc<Generation>>,
}

impl CallContext<'_> {
    /// Dispatch against the same service view as the outer call, including during drain.
    pub fn with_dependency<S: Service, R>(
        &self,
        run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> R,
    ) -> Result<R, CallError> {
        if !self
            .owner
            .imports
            .iter()
            .any(|import| import.matches::<S>())
        {
            return Err(CallError::UndeclaredDependency {
                component: self.owner.id,
                service: S::ID,
            });
        }
        invoke::<S, R>(self.bindings, self.generation, run)
    }

    /// Run owned background work under the calling component. Tasks are admitted
    /// only while its committed assembly accepts new work.
    pub fn spawn_task(
        &self,
        name: &str,
        task: impl for<'scope> FnOnce(TaskCancellation<'scope>) -> StartResult + Send + 'static,
    ) -> Result<(), CallError> {
        let generation = self.generation.ok_or(CallError::TaskOutsideCall)?;
        generation.spawn_task(self.owner.id, name, task)
    }
}

/// A callable handle to one service instance in one scope. The inner service is
/// borrowed for each call. The handle remains valid while the instance is reused.
pub struct ServiceHandle<S> {
    pub(crate) state: Weak<Mutex<State>>,
    pub(crate) scope: String,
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
        let state = self.state.upgrade().ok_or(CallError::Retired)?;
        let admission =
            state
                .lock()
                .expect("kernel state")
                .admit(&self.scope, S::ID, &self.expected)?;
        drop(state);
        let generation = admission.generation();
        invoke::<S, R>(&generation.bindings, Some(generation), run)
    }
}

fn invoke<S: Service, R>(
    bindings: &Bindings,
    generation: Option<&Arc<Generation>>,
    run: impl for<'call> FnOnce(&'call S::Api, CallContext<'call>) -> R,
) -> Result<R, CallError> {
    let binding = bindings
        .get(&S::ID)
        .and_then(Weak::upgrade)
        .ok_or(CallError::Unavailable(S::ID))?;
    if !binding.matches::<S>() {
        return Err(CallError::InterfaceMismatch(S::ID));
    }
    if let Some(generation) = generation {
        generation.provider_available(binding.component())?;
    }
    let api = binding
        .service
        .downcast_ref::<Box<S::Api>>()
        .ok_or(CallError::InterfaceMismatch(S::ID))?;
    Ok(run(
        api,
        CallContext {
            owner: &binding.owner,
            bindings,
            generation,
        },
    ))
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
    TaskOutsideCall,
    TaskLimit(usize),
    TaskStart(String),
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
            Self::TaskOutsideCall => {
                f.write_str("background work requires a committed service call")
            }
            Self::TaskLimit(limit) => {
                write!(f, "the scope reached its background task limit of {limit}")
            }
            Self::TaskStart(reason) => write!(f, "failed to start background work: {reason}"),
        }
    }
}

impl Error for CallError {}
