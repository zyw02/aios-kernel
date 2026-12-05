use std::error::Error;
use std::fmt;
use std::sync::Weak;

/// A single-use slot for one asynchronous availability observation.
#[derive(Debug)]
#[must_use = "report the observation to apply it"]
pub struct AvailabilityObservation {
    pub(crate) scope: String,
    pub(crate) incarnation: Weak<()>,
    pub(crate) sequence: u64,
}

#[derive(Debug, Eq, PartialEq)]
pub enum AvailabilityError {
    StaleScope,
    StaleObservation,
    ObservationExhausted,
    RevisionExhausted,
}

impl fmt::Display for AvailabilityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StaleScope => f.write_str("the observed scope is no longer present"),
            Self::StaleObservation => f.write_str("a newer availability report already applies"),
            Self::ObservationExhausted => {
                f.write_str("the scope has no remaining observation sequence numbers")
            }
            Self::RevisionExhausted => f.write_str("the scope has no remaining revision numbers"),
        }
    }
}

impl Error for AvailabilityError {}
