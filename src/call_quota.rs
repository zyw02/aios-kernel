use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::CallError;

pub(crate) struct CallQuota {
    limit: NonZeroUsize,
    in_use: AtomicUsize,
}

impl CallQuota {
    pub(crate) fn new(limit: NonZeroUsize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            in_use: AtomicUsize::new(0),
        })
    }

    pub(crate) fn acquire(
        self: &Arc<Self>,
        full: impl FnOnce(usize) -> CallError,
    ) -> Result<CallPermit, CallError> {
        let limit = self.limit.get();
        // The gate synchronizes service ownership; this counter only limits admission.
        self.in_use
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |in_use| {
                (in_use < limit).then(|| in_use + 1)
            })
            .map_err(|_| full(limit))?;
        Ok(CallPermit(self.clone()))
    }
}

pub(crate) struct CallPermit(Arc<CallQuota>);

impl Drop for CallPermit {
    fn drop(&mut self) {
        self.0.in_use.fetch_sub(1, Ordering::Relaxed);
    }
}
