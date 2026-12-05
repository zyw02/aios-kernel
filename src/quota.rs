use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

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
    /// Reserved and live component instances across private, active, and retired views.
    pub component_instances: Option<NonZeroUsize>,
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
            component_instances: None,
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

    pub(crate) fn in_use(&self) -> usize {
        self.in_use.load(Ordering::Relaxed)
    }

    pub(crate) fn limit(&self) -> usize {
        self.limit.get()
    }

    pub(crate) fn acquire<E>(self: &Arc<Self>, full: impl FnOnce(usize) -> E) -> Result<Permit, E> {
        self.acquire_units(1, full)
    }

    pub(crate) fn acquire_units<E>(
        self: &Arc<Self>,
        units: usize,
        full: impl FnOnce(usize) -> E,
    ) -> Result<Permit, E> {
        let limit = self.limit();
        if units != 0 {
            self.in_use
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |in_use| {
                    (units <= limit - in_use).then(|| in_use + units)
                })
                .map_err(|_| full(limit))?;
        }
        Ok(Permit {
            quota: self.clone(),
            units,
        })
    }
}

pub(crate) struct Permit {
    quota: Arc<Quota>,
    units: usize,
}

impl Permit {
    fn take_one(&mut self) -> Self {
        self.units = self.units.checked_sub(1).expect("reserved instance slot");
        Self {
            quota: self.quota.clone(),
            units: 1,
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        if self.units != 0 {
            self.quota.in_use.fetch_sub(self.units, Ordering::Relaxed);
        }
    }
}

pub(crate) struct InstancePermits {
    pub(crate) scope: Permit,
    pub(crate) kernel: Option<Permit>,
}

impl InstancePermits {
    pub(crate) fn take_one(&mut self) -> Self {
        Self {
            scope: self.scope.take_one(),
            kernel: self.kernel.as_mut().map(Permit::take_one),
        }
    }
}
