#![forbid(unsafe_code)]
//! Type-checked service contracts and dependency plans for native components.

mod assembly;
mod event;
mod resource;
mod runtime;
mod service;
mod task;

pub use assembly::{
    AssemblyError, Catalog, Export, Import, Manifest, Plan, Service, ServiceId, Suspension,
    SuspensionReason,
};
pub use event::{CommitEvent, EventBatch, EventCursor, EventError, ScopeChange};
pub use runtime::{
    CleanupFailure, CommitError, Kernel, KernelBuilder, PendingRetirement, PrepareError, Prepared,
    ReapReport, ReconcileError, ReconcileReport, RetiredAssembly, ScopeStatus, TaskFailure,
    TaskInfo,
};
pub use service::{
    CallContext, CallError, ComponentError, ServiceHandle, StartContext, StartResult,
};
pub use task::TaskCancellation;
