use std::error::Error;
use std::fmt;
use std::sync::Weak;

use crate::ServiceBinding;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScopePhase {
    Open,
    Closing,
    Purging,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ComponentState {
    Active,
    Withdrawn,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ComponentInstance {
    pub component: &'static str,
    pub activation_revision: u64,
    pub state: ComponentState,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RegisteredService {
    pub binding: ServiceBinding,
    pub available: bool,
}

/// The published registry of one scope, captured in a single read.
///
/// Withdrawn entries can still be present while the current assembly drains.
/// The snapshot carries metadata without keeping any component alive.
#[derive(Clone, Debug)]
pub struct RegistrySnapshot {
    pub(crate) scope: String,
    pub(crate) revision: u64,
    pub(crate) incarnation: Weak<()>,
    pub phase: ScopePhase,
    pub components: Vec<ComponentInstance>,
    pub services: Vec<RegisteredService>,
}

impl RegistrySnapshot {
    pub fn scope(&self) -> &str {
        &self.scope
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct StaleRegistry;

impl fmt::Display for StaleRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the registry no longer describes the current open scope")
    }
}

impl Error for StaleRegistry {}
