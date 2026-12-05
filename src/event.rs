use std::error::Error;
use std::fmt;
use std::sync::Weak;

use crate::{ScopeStatus, TaskFailure};

/// A scope revision that has already become visible to service lookups.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommitEvent {
    pub scope: String,
    pub revision: u64,
    pub components: Vec<&'static str>,
    pub change: ScopeChange,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ScopeChange {
    Assembly,
    Withdrawal(Vec<&'static str>),
    CriticalTaskFailure {
        failure: TaskFailure,
        withdrawn: Vec<&'static str>,
    },
}

/// A non-blocking subscription to one scope's committed changes.
pub struct EventCursor {
    pub(crate) owner: Weak<()>,
    pub(crate) scope: String,
    pub(crate) incarnation: Option<Weak<()>>,
    pub(crate) revision: u64,
}

#[derive(Debug, Eq, PartialEq)]
pub enum EventBatch {
    Events(Vec<CommitEvent>),
    /// History expired. The cursor now starts at this scope status.
    /// Use [crate::Kernel::subscribe_registry] if a full registry is needed.
    Resync(ScopeStatus),
}

#[derive(Debug, Eq, PartialEq)]
pub enum EventError {
    ForeignKernel,
    ScopeClosed,
}

impl fmt::Display for EventError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ForeignKernel => f.write_str("the event cursor belongs to a different kernel"),
            Self::ScopeClosed => f.write_str("the event cursor's scope has closed"),
        }
    }
}

impl Error for EventError {}
