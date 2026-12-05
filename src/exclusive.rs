use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use crate::PrepareError;

type ResourceOwners = BTreeMap<&'static str, ResourceOwner>;

#[derive(Default)]
pub(crate) struct ExclusiveResources {
    owners: Arc<Mutex<ResourceOwners>>,
}

struct ResourceOwner {
    scope: Arc<str>,
    component: &'static str,
    failure: Option<Arc<()>>,
}

/// Proof that the host has inspected a particular resource cleanup failure.
#[derive(Debug)]
pub struct ExclusiveResourceFailure {
    resource: &'static str,
    identity: Arc<()>,
}

pub(crate) struct ExclusiveLease {
    owners: Arc<Mutex<ResourceOwners>>,
    resources: Vec<&'static str>,
    cleanup_failed: bool,
}

impl ExclusiveResources {
    pub(crate) fn reserve(
        &self,
        scope: &Arc<str>,
        requests: &[(&'static str, &BTreeSet<&'static str>)],
    ) -> Result<BTreeMap<&'static str, ExclusiveLease>, PrepareError> {
        let mut leases = BTreeMap::new();
        if requests.is_empty() {
            return Ok(leases);
        }

        let mut owners = self.owners.lock().expect("exclusive resources");
        for &(component, resources) in requests {
            for &resource in resources {
                if let Some(owner) = owners.get(resource) {
                    return Err(PrepareError::ExclusiveResourceBusy {
                        resource,
                        component,
                        holder_scope: owner.scope.to_string(),
                        holder_component: owner.component,
                        cleanup_failed: owner.failure.is_some(),
                    });
                }
            }
        }
        for &(component, resources) in requests {
            for &resource in resources {
                owners.insert(
                    resource,
                    ResourceOwner {
                        scope: scope.clone(),
                        component,
                        failure: None,
                    },
                );
            }
            leases.insert(
                component,
                ExclusiveLease {
                    owners: self.owners.clone(),
                    resources: resources.iter().copied().collect(),
                    cleanup_failed: false,
                },
            );
        }
        Ok(leases)
    }

    pub(crate) fn failure(&self, resource: &str) -> Option<ExclusiveResourceFailure> {
        let owners = self.owners.lock().expect("exclusive resources");
        let (&resource, owner) = owners.get_key_value(resource)?;
        Some(ExclusiveResourceFailure {
            resource,
            identity: owner.failure.as_ref()?.clone(),
        })
    }

    pub(crate) fn release_failed(&self, failure: ExclusiveResourceFailure) -> bool {
        let mut owners = self.owners.lock().expect("exclusive resources");
        if owners
            .get(failure.resource)
            .and_then(|owner| owner.failure.as_ref())
            .is_some_and(|current| Arc::ptr_eq(current, &failure.identity))
        {
            owners.remove(failure.resource);
            return true;
        }
        false
    }
}

impl ExclusiveLease {
    pub(crate) fn require_cleanup(&mut self) {
        self.cleanup_failed = true;
    }

    pub(crate) fn complete(mut self, cleanup_failed: bool) {
        self.cleanup_failed = cleanup_failed;
    }
}

impl Drop for ExclusiveLease {
    fn drop(&mut self) {
        let mut owners = self.owners.lock().expect("exclusive resources");
        for resource in &self.resources {
            if self.cleanup_failed {
                owners.get_mut(resource).expect("held resource").failure = Some(Arc::new(()));
            } else {
                owners.remove(resource);
            }
        }
    }
}
