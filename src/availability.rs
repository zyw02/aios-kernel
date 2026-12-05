use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;
use std::sync::{Arc, Weak};

use crate::Catalog;

#[derive(Default)]
pub(crate) struct Availability {
    usable: Option<BTreeSet<&'static str>>,
    changes: BTreeMap<&'static str, Arc<()>>,
    last_change: Option<Arc<()>>,
}

#[derive(Clone)]
pub(crate) struct AvailabilityBasis {
    // Retain change identities so loss followed by recovery cannot look unchanged.
    components: Arc<[ComponentAvailability]>,
    last_change: Option<Arc<()>>,
}

type ComponentAvailability = (&'static str, Option<Arc<()>>);

impl Availability {
    pub(crate) fn usable(&self) -> Option<&BTreeSet<&'static str>> {
        self.usable.as_ref()
    }

    pub(crate) fn forget_components(&mut self, removed: &BTreeSet<&'static str>) {
        for id in removed {
            self.changes.remove(id);
            if let Some(usable) = &mut self.usable {
                usable.remove(id);
            }
        }
    }

    pub(crate) fn record(&mut self, usable: BTreeSet<&'static str>, catalog: &Catalog) {
        let changed: Vec<_> = match &self.usable {
            Some(previous) => previous.symmetric_difference(&usable).copied().collect(),
            None => catalog
                .manifests()
                .map(|manifest| manifest.id)
                .filter(|id| !usable.contains(id))
                .collect(),
        };
        if !changed.is_empty() {
            let identity = Arc::new(());
            for id in changed {
                self.changes.insert(id, identity.clone());
            }
            self.last_change = Some(identity);
        }
        self.usable = Some(usable);
    }

    pub(crate) fn capture(&self, components: &[&'static str]) -> AvailabilityBasis {
        AvailabilityBasis {
            components: components
                .iter()
                .map(|&id| (id, self.changes.get(id).cloned()))
                .collect(),
            last_change: self.last_change.clone(),
        }
    }

    pub(crate) fn changed_component(&self, basis: &AvailabilityBasis) -> Option<&'static str> {
        if same_change(self.last_change.as_ref(), basis.last_change.as_ref()) {
            return None;
        }
        basis.components.iter().find_map(|(id, captured)| {
            (!same_change(self.changes.get(id), captured.as_ref())).then_some(*id)
        })
    }
}

fn same_change(left: Option<&Arc<()>>, right: Option<&Arc<()>>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => Arc::ptr_eq(left, right),
        (None, None) => true,
        _ => false,
    }
}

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
