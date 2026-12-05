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

/// A cursor for reading or awaiting one scope's committed changes.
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

/// Failure to await lifecycle changes through a host cursor.
#[derive(Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum EventWaitError {
    Cursor(EventError),
    /// There is no open scope to charge for this wait yet.
    ScopeNotOpen,
    AsyncWaitLimit(usize),
}

impl From<EventError> for EventWaitError {
    fn from(error: EventError) -> Self {
        Self::Cursor(error)
    }
}

impl fmt::Display for EventWaitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cursor(error) => error.fmt(f),
            Self::ScopeNotOpen => {
                f.write_str("open the scope before awaiting its lifecycle events")
            }
            Self::AsyncWaitLimit(limit) => {
                write!(f, "the scope reached its async wait limit of {limit}")
            }
        }
    }
}

impl Error for EventWaitError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Cursor(error) => Some(error),
            _ => None,
        }
    }
}
