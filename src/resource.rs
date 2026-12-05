use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use crate::assembly::DependencyRoutes;
use crate::configuration::{Configuration, Configurations};
use crate::exclusive::ExclusiveLease;
use crate::quota::InstancePermits;
use crate::runtime::run_component;
use crate::service::{Binding, Bindings, Cleanup, ServiceAccess, Started};
use crate::task::{InstanceId, TaskOwner};
use crate::{
    CallContext, CleanupFailure, ComponentChange, Manifest, Plan, RestartReason, ServiceKey,
};

pub(crate) type Owners = BTreeMap<&'static str, Arc<TaskOwner>>;

// Every owner of an instance also owns its dependencies. Releasing ownership
// in reverse order keeps dependencies available to the last owner's cleanup.
pub(crate) struct Resources {
    order: Vec<&'static str>,
    instances: BTreeMap<&'static str, Arc<Instance>>,
    pub(crate) bindings: Bindings,
}

struct Instance {
    manifest: Arc<Manifest>,
    bindings: BTreeMap<ServiceKey, Arc<Binding>>,
    cleanup: Mutex<Vec<Cleanup>>,
    task_owner: Arc<TaskOwner>,
    configuration: Option<Arc<()>>,
    exclusive: Option<ExclusiveLease>,
    _capacity: InstancePermits,
}

impl Resources {
    pub(crate) fn new(order: Vec<&'static str>, routes: Arc<DependencyRoutes>) -> Self {
        Self {
            order,
            instances: BTreeMap::new(),
            bindings: Bindings::new(routes),
        }
    }

    fn insert(&mut self, instance: Arc<Instance>) {
        self.bindings.services.extend(
            instance
                .bindings
                .iter()
                .map(|(&id, binding)| (id, Arc::downgrade(binding))),
        );
        self.instances.insert(instance.manifest.id, instance);
    }

    pub(crate) fn start(
        &mut self,
        started: Started,
        task_owner: Arc<TaskOwner>,
        configuration: Option<&Configuration>,
        exclusive: Option<ExclusiveLease>,
        capacity: InstancePermits,
    ) {
        self.insert(Arc::new(Instance {
            manifest: started.manifest,
            bindings: started.bindings,
            cleanup: Mutex::new(started.cleanup),
            task_owner,
            configuration: configuration.map(|configuration| configuration.identity.clone()),
            exclusive,
            _capacity: capacity,
        }));
    }

    pub(crate) fn contains(&self, component: &str) -> bool {
        self.instances.contains_key(component)
    }

    pub(crate) fn len(&self) -> usize {
        self.instances.len()
    }

    pub(crate) fn reuse(
        &mut self,
        previous: &Self,
        plan: &Plan,
        old_plan: &Plan,
        withdrawn: &BTreeSet<&'static str>,
        configurations: &Configurations,
    ) {
        for change in previous.changes(plan, old_plan, withdrawn, configurations) {
            if let ComponentChange::Retain(id) = change {
                self.insert(previous.instances[id].clone());
            }
        }
    }

    pub(crate) fn changes<'a>(
        &'a self,
        plan: &'a Plan,
        old_plan: &'a Plan,
        withdrawn: &'a BTreeSet<&'static str>,
        configurations: &'a Configurations,
    ) -> impl Iterator<Item = ComponentChange> + 'a {
        let mut retained = BTreeSet::new();
        let changes = plan.startup_order().iter().map(move |&id| {
            let Some(instance) = self.instances.get(id) else {
                return ComponentChange::Start(id);
            };
            let reason = if withdrawn.contains(id) {
                RestartReason::Withdrawn
            } else if !Configuration::matches(
                instance.configuration.as_ref(),
                configurations.get(id),
            ) {
                RestartReason::ConfigurationChanged
            } else if old_plan.dependencies(id) != plan.dependencies(id)
                || old_plan.routes.get(id) != plan.routes.get(id)
            {
                RestartReason::DependenciesChanged
            } else if let Some(&provider) = plan
                .dependencies(id)
                .expect("selected component")
                .keys()
                .find(|provider| !retained.contains(*provider))
            {
                RestartReason::DependencyRestarted(provider)
            } else {
                retained.insert(id);
                return ComponentChange::Retain(id);
            };
            ComponentChange::Restart {
                component: id,
                reason,
            }
        });
        let removed = self
            .order
            .iter()
            .rev()
            .copied()
            .filter(|id| plan.dependencies(id).is_none())
            .map(ComponentChange::Remove);
        changes.chain(removed)
    }

    pub(crate) fn matches_configurations(&self, configurations: &Configurations) -> bool {
        self.instances.iter().all(|(id, instance)| {
            Configuration::matches(instance.configuration.as_ref(), configurations.get(id))
        })
    }

    pub(crate) fn pin(&self, plan: &Plan, component: &'static str) -> Self {
        let closure = plan.dependency_closure(component);
        let order = self
            .order
            .iter()
            .copied()
            .filter(|id| closure.contains(id))
            .collect();
        let mut pinned = Self::new(order, plan.routes.clone());
        for id in closure {
            pinned.insert(self.instances[id].clone());
        }
        pinned
    }

    pub(crate) fn owners(&self) -> Owners {
        self.instances
            .iter()
            .map(|(&id, instance)| (id, instance.task_owner.clone()))
            .collect()
    }

    pub(crate) fn retained(&self, removed: &BTreeSet<InstanceId>) -> Vec<&'static str> {
        self.instances
            .values()
            .filter(|instance| {
                removed.contains(&instance.task_owner.id) && Arc::strong_count(instance) > 1
            })
            .map(|instance| instance.manifest.id)
            .collect()
    }

    pub(crate) fn finish(&mut self) -> Vec<CleanupFailure> {
        let mut failures = Vec::new();
        for &id in self.order.iter().rev() {
            let Some(instance) = self.instances.remove(id).and_then(Arc::into_inner) else {
                continue;
            };
            let previous_failures = failures.len();
            let cleanup = instance.cleanup.into_inner().expect("component cleanups");
            for cleanup in cleanup.into_iter().rev() {
                if let Err(reason) = run_component(|| {
                    cleanup(CallContext {
                        owner: &instance.manifest,
                        bindings: &self.bindings,
                        access: ServiceAccess::Cleaning,
                    })
                }) {
                    failures.push(CleanupFailure {
                        component: id,
                        reason,
                    });
                }
            }
            for binding in instance.bindings.into_values() {
                if let Err(reason) = run_component(|| {
                    drop(binding);
                    Ok(())
                }) {
                    failures.push(CleanupFailure {
                        component: id,
                        reason,
                    });
                }
            }
            if let Some(lease) = instance.exclusive {
                lease.complete(failures.len() != previous_failures);
            }
        }
        failures
    }
}

impl Drop for Resources {
    fn drop(&mut self) {
        self.finish();
    }
}
