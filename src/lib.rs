#![forbid(unsafe_code)]
//! Type-checked service contracts and dependency plans for native components.

mod assembly;

pub use assembly::{AssemblyError, Catalog, Export, Import, Manifest, Plan, Service, ServiceId};
