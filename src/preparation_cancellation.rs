use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use crate::PrepareError;

/// Shared cancellation control for a single preparation and its publication.
/// Create a fresh value for each attempt. Clones control the same attempt.
#[derive(Clone, Default)]
pub struct PreparationCancellation {
    state: Arc<Control>,
}

#[derive(Default)]
struct Control {
    phase: Mutex<Phase>,
    cancelled: Condvar,
}

#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum Phase {
    #[default]
    New,
    Preparing,
    Cancelled,
    Finished,
}

impl PreparationCancellation {
    pub fn new() -> Self {
        Self::default()
    }

    /// Request cancellation. Returns true when the request wins, including
    /// before preparation starts. A published or finished attempt rejects it.
    pub fn cancel(&self) -> bool {
        let mut phase = self.state.phase.lock().expect("preparation cancellation");
        if matches!(*phase, Phase::New | Phase::Preparing) {
            *phase = Phase::Cancelled;
            self.state.cancelled.notify_all();
            true
        } else {
            false
        }
    }

    pub fn is_cancelled(&self) -> bool {
        *self.state.phase.lock().expect("preparation cancellation") == Phase::Cancelled
    }

    pub(crate) fn begin(&self) -> Result<PreparationAttempt, PrepareError> {
        let mut phase = self.state.phase.lock().expect("preparation cancellation");
        match *phase {
            Phase::Cancelled => Err(PrepareError::Cancelled),
            Phase::New => {
                *phase = Phase::Preparing;
                Ok(PreparationAttempt {
                    control: self.clone(),
                })
            }
            Phase::Preparing | Phase::Finished => Err(PrepareError::CancellationAlreadyUsed),
        }
    }
}

pub(crate) struct PreparationAttempt {
    control: PreparationCancellation,
}

impl PreparationAttempt {
    pub(crate) fn is_cancelled(&self) -> bool {
        self.control.is_cancelled()
    }

    pub(crate) fn wait(&self, budget: Duration) -> bool {
        let state = &self.control.state;
        let phase = state.phase.lock().expect("preparation cancellation");
        let (phase, _) = state
            .cancelled
            .wait_timeout_while(phase, budget, |phase| *phase == Phase::Preparing)
            .expect("preparation cancellation");
        *phase == Phase::Cancelled
    }

    pub(crate) fn claim_publication(&self) -> bool {
        let mut phase = self
            .control
            .state
            .phase
            .lock()
            .expect("preparation cancellation");
        if *phase == Phase::Preparing {
            *phase = Phase::Finished;
            true
        } else {
            false
        }
    }
}

impl Drop for PreparationAttempt {
    fn drop(&mut self) {
        let mut phase = self
            .control
            .state
            .phase
            .lock()
            .expect("preparation cancellation");
        if *phase == Phase::Preparing {
            *phase = Phase::Finished;
        }
    }
}
