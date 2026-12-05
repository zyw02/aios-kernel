use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use crate::{Catalog, PrepareError};

type ResourceOwners = BTreeMap<&'static str, ResourceOwner>;
type ResourceRequest<'a> = (&'static str, &'a BTreeSet<&'static str>);

#[derive(Default)]
pub(crate) struct ExclusiveResources {
    owners: Arc<Mutex<ResourceOwners>>,
}

struct ResourceOwner {
    scope: Arc<str>,
    component: &'static str,
    failure: Option<Arc<()>>,
}

/// A requested resource and the owner observed while previewing an assembly.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct ExclusiveResourceConflict {
    pub resource: &'static str,
    pub component: &'static str,
    pub holder_scope: String,
    pub holder_component: &'static str,
    /// The owner failed cleanup. The host must recover the resource.
    pub cleanup_failed: bool,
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
    pub(crate) fn conflicts(
        &self,
        catalog: &Catalog,
        new_instances: impl Iterator<Item = &'static str>,
    ) -> Vec<ExclusiveResourceConflict> {
        let requests = requests_for(catalog, new_instances);
        if requests.is_empty() {
            return Vec::new();
        }
        let owners = self.owners.lock().expect("exclusive resources");
        observed_conflicts(&owners, &requests).collect()
    }

    pub(crate) fn reserve(
        &self,
        scope: &Arc<str>,
        catalog: &Catalog,
        new_instances: impl Iterator<Item = &'static str>,
    ) -> Result<BTreeMap<&'static str, ExclusiveLease>, PrepareError> {
        let requests = requests_for(catalog, new_instances);
        let mut leases = BTreeMap::new();
        if requests.is_empty() {
            return Ok(leases);
        }

        let mut owners = self.owners.lock().expect("exclusive resources");
        if let Some(ExclusiveResourceConflict {
            resource,
            component,
            holder_scope,
            holder_component,
            cleanup_failed,
        }) = observed_conflicts(&owners, &requests).next()
        {
            return Err(PrepareError::ExclusiveResourceBusy {
                resource,
                component,
                holder_scope,
                holder_component,
                cleanup_failed,
            });
        }
        for (component, resources) in requests {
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

fn requests_for(
    catalog: &Catalog,
    new_instances: impl Iterator<Item = &'static str>,
) -> Vec<ResourceRequest<'_>> {
    new_instances
        .filter_map(|id| {
            let manifest = catalog.manifest(id).expect("registered component");
            let resources = &manifest.exclusive_resources;
            (!resources.is_empty()).then_some((id, resources))
        })
        .collect()
}

fn observed_conflicts<'a>(
    owners: &'a ResourceOwners,
    requests: &'a [ResourceRequest<'_>],
) -> impl Iterator<Item = ExclusiveResourceConflict> + 'a {
    requests.iter().flat_map(move |&(component, resources)| {
        resources.iter().filter_map(move |&resource| {
            let owner = owners.get(resource)?;
            Some(ExclusiveResourceConflict {
                resource,
                component,
                holder_scope: owner.scope.to_string(),
                holder_component: owner.component,
                cleanup_failed: owner.failure.is_some(),
            })
        })
    })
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
