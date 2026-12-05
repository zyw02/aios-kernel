use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::CallError;

/// The limits a product uses for one scope throughout that scope's lifetime.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScopeLimits {
    /// Recent assembly and withdrawal notifications.
    pub lifecycle_history: NonZeroUsize,
    /// Messages retained in any one topic.
    pub messages_per_topic: NonZeroUsize,
    /// Messages retained across all topics.
    pub message_history: NonZeroUsize,
    /// Accounted payload bytes retained across all topics.
    pub message_history_bytes: Option<NonZeroUsize>,
    /// Simultaneously registered asynchronous event waits.
    pub async_event_waits: NonZeroUsize,
    /// Concurrent top-level service operations across revisions.
    pub concurrent_calls: Option<NonZeroUsize>,
    /// Reserved and running managed tasks across revisions.
    pub background_tasks: NonZeroUsize,
    /// Pending retirements allowed during ordinary assembly changes.
    pub retired_assemblies: NonZeroUsize,
    /// Concurrent private assembly preparations.
    pub preparations: NonZeroUsize,
}

impl Default for ScopeLimits {
    fn default() -> Self {
        Self {
            lifecycle_history: NonZeroUsize::new(32).unwrap(),
            messages_per_topic: NonZeroUsize::new(32).unwrap(),
            message_history: NonZeroUsize::new(256).unwrap(),
            message_history_bytes: None,
            async_event_waits: NonZeroUsize::new(64).unwrap(),
            concurrent_calls: None,
            background_tasks: NonZeroUsize::new(64).unwrap(),
            retired_assemblies: NonZeroUsize::new(8).unwrap(),
            preparations: NonZeroUsize::new(4).unwrap(),
        }
    }
}

pub(crate) struct Quota {
    limit: NonZeroUsize,
    in_use: AtomicUsize,
}

impl Quota {
    pub(crate) fn new(limit: NonZeroUsize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            in_use: AtomicUsize::new(0),
        })
    }

    pub(crate) fn acquire(
        self: &Arc<Self>,
        full: impl FnOnce(usize) -> CallError,
    ) -> Result<Permit, CallError> {
        let limit = self.limit.get();
        // Call and task owners synchronize lifecycle state separately.
        self.in_use
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |in_use| {
                (in_use < limit).then(|| in_use + 1)
            })
            .map_err(|_| full(limit))?;
        Ok(Permit(self.clone()))
    }
}

pub(crate) struct Permit(Arc<Quota>);

impl Drop for Permit {
    fn drop(&mut self) {
        self.0.in_use.fetch_sub(1, Ordering::Relaxed);
    }
}
