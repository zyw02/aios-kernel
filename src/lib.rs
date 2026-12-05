#![forbid(unsafe_code)]
//! Type-checked service contracts and dependency plans for native components.

mod assembly;
mod availability;
mod component_batch;
mod configuration;
mod event;
mod exclusive;
mod message;
mod preparation_cancellation;
mod quota;
mod registry;
mod resource;
mod runtime;
mod service;
mod task;

pub use assembly::{
    AssemblyError, Catalog, Export, Import, Manifest, Plan, Service, ServiceBinding,
    ServiceConsumer, ServiceId, ServiceKey, ServiceReference, Suspension, SuspensionReason,
};
pub use availability::{AvailabilityError, AvailabilityObservation};
pub use component_batch::{ComponentBatch, UnregisterError};
pub use configuration::ComponentSelection;
pub use event::{CommitEvent, EventBatch, EventCursor, EventError, EventWaitError, ScopeChange};
pub use exclusive::{ExclusiveResourceConflict, ExclusiveResourceFailure};
pub use message::{
    ComponentEvents, LifecycleSubscription, Message, MessageBatch, MessageError,
    MessageSubscription, Topic, TopicContract, TopicId,
};
pub use preparation_cancellation::PreparationCancellation;
pub use quota::ScopeLimits;
pub use registry::{
    ComponentInstance, ComponentState, RegisteredService, RegistrySnapshot, ScopePhase,
    StaleRegistry,
};
pub use runtime::{
    AssemblyCapacity, AssemblyPreview, CapacityBlocker, CapacityUsage, CleanupFailure, ClosedScope,
    CommitError, ComponentChange, Kernel, KernelBuilder, OpenScopeError, PendingRetirement,
    PrepareError, Prepared, ReapReport, ReconcileError, ReconcileReport, RestartReason,
    RetiredAssembly, RetirementWaitError, ScopeClosure, ScopeStatus, ScopeUsage, TaskFailure,
    TaskInfo,
};
pub use service::{
    CallContext, CallError, ComponentError, DependencyMember, ServiceFuture, ServiceHandle,
    StartContext, StartResult,
};
pub use task::{TaskCancellation, TaskContext};
