use std::sync::{Arc, Condvar, Mutex};
use std::task::Waker;
use std::time::Duration;

use crate::{PrepareError, runtime::run_component};

/// Shared cancellation control for a single preparation and its publication.
/// Create a fresh value for each attempt. Clones control the same attempt.
#[derive(Clone, Default)]
pub struct PreparationCancellation {
    state: Arc<Control>,
}

#[derive(Default)]
struct Control {
    current: Mutex<ControlState>,
    cancelled: Condvar,
}

#[derive(Default)]
struct ControlState {
    phase: Phase,
    waker: Option<Waker>,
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
        let mut current = self.state.current.lock().expect("preparation cancellation");
        if matches!(current.phase, Phase::New | Phase::Preparing) {
            current.phase = Phase::Cancelled;
            self.state.cancelled.notify_all();
            let waker = current.waker.take();
            drop(current);
            if let Some(waker) = waker {
                let _ = run_component(|| {
                    waker.wake();
                    Ok(())
                });
            }
            true
        } else {
            false
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.state
            .current
            .lock()
            .expect("preparation cancellation")
            .phase
            == Phase::Cancelled
    }

    pub(crate) fn begin(&self) -> Result<PreparationAttempt, PrepareError> {
        let mut current = self.state.current.lock().expect("preparation cancellation");
        match current.phase {
            Phase::Cancelled => Err(PrepareError::Cancelled),
            Phase::New => {
                current.phase = Phase::Preparing;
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
        let current = state.current.lock().expect("preparation cancellation");
        let (current, _) = state
            .cancelled
            .wait_timeout_while(current, budget, |current| current.phase == Phase::Preparing)
            .expect("preparation cancellation");
        current.phase == Phase::Cancelled
    }

    pub(crate) fn claim_publication(&self) -> bool {
        let mut current = self
            .control
            .state
            .current
            .lock()
            .expect("preparation cancellation");
        if current.phase == Phase::Preparing {
            current.phase = Phase::Finished;
            true
        } else {
            false
        }
    }

    pub(crate) fn wake_on_cancel(&self) -> WakeOnCancel<'_> {
        WakeOnCancel {
            state: &self.control.state,
        }
    }
}

impl Drop for PreparationAttempt {
    fn drop(&mut self) {
        let mut current = self
            .control
            .state
            .current
            .lock()
            .expect("preparation cancellation");
        if current.phase == Phase::Preparing {
            current.phase = Phase::Finished;
        }
    }
}

pub(crate) struct WakeOnCancel<'a> {
    state: &'a Control,
}

impl WakeOnCancel<'_> {
    pub(crate) fn check(&self, waker: &Waker) -> Result<(), PrepareError> {
        let waker = waker.clone();
        let mut current = self.state.current.lock().expect("preparation cancellation");
        if current.phase == Phase::Cancelled {
            return Err(PrepareError::Cancelled);
        }
        let previous = current.waker.replace(waker);
        drop(current);
        drop(previous);
        Ok(())
    }
}

impl Drop for WakeOnCancel<'_> {
    fn drop(&mut self) {
        let waker = self
            .state
            .current
            .lock()
            .expect("preparation cancellation")
            .waker
            .take();
        let _ = run_component(|| {
            drop(waker);
            Ok(())
        });
    }
}
