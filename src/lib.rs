#![forbid(unsafe_code)]
//! Type-checked service contracts and dependency plans for native components.

mod assembly;
mod event;
mod runtime;
mod service;

pub use assembly::{AssemblyError, Catalog, Export, Import, Manifest, Plan, Service, ServiceId};
pub use event::{CommitEvent, EventBatch, EventCursor, EventError};
pub use runtime::{
    CleanupFailure, CommitError, Kernel, KernelBuilder, PrepareError, Prepared, ReapReport,
    RetiredAssembly, ScopeStatus,
};
pub use service::{
    CallContext, CallError, ComponentError, ServiceHandle, StartContext, StartResult,
};
