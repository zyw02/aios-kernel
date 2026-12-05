use std::any::{Any, TypeId, type_name};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use crate::{Service, ServiceKey};

pub(crate) type Configurations = BTreeMap<&'static str, Configuration>;
pub(crate) type ImportRoutes = BTreeMap<ServiceKey, ServiceKey>;

/// Select a component for a native assembly, with its configuration if required.
#[derive(Clone, Debug)]
pub struct ComponentSelection<'a> {
    pub(crate) id: &'a str,
    pub(crate) configuration: Option<Configuration>,
    pub(crate) routes: ImportRoutes,
}

impl<'a> ComponentSelection<'a> {
    pub fn new(id: &'a str) -> Self {
        Self {
            id,
            configuration: None,
            routes: ImportRoutes::new(),
        }
    }

    /// Create a new configuration. Cloning the selection retains its identity,
    /// so the kernel can reuse the instance when its dependencies also match.
    pub fn configured<C: Send + Sync + 'static>(id: &'a str, configuration: C) -> Self {
        Self {
            id,
            configuration: Some(Configuration {
                kind: ConfigurationType::of::<C>(),
                identity: Arc::new(()),
                value: Arc::new(configuration),
            }),
            routes: ImportRoutes::new(),
        }
    }

    /// Resolve a declared dependency through a different address of the same
    /// service interface. `None` denotes the unnamed address. A later rule for
    /// the same dependency replaces this one.
    pub fn bind_dependency<S: Service>(
        mut self,
        declared: Option<&'static str>,
        provided: Option<&'static str>,
    ) -> Self {
        let import = ServiceKey {
            service: S::ID,
            name: declared,
        };
        if declared == provided {
            self.routes.remove(&import);
        } else {
            self.routes.insert(
                import,
                ServiceKey {
                    name: provided,
                    ..import
                },
            );
        }
        self
    }

    pub fn id(&self) -> &'a str {
        self.id
    }
}

#[derive(Clone)]
pub(crate) struct Configuration {
    pub(crate) kind: ConfigurationType,
    pub(crate) identity: Arc<()>,
    value: Arc<dyn Any + Send + Sync>,
}

impl Configuration {
    pub(crate) fn get<C: 'static>(&self) -> Option<&C> {
        self.value.downcast_ref()
    }

    pub(crate) fn matches(left: Option<&Arc<()>>, right: Option<&Self>) -> bool {
        match (left, right) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, &right.identity),
            (None, None) => true,
            _ => false,
        }
    }
}

impl fmt::Debug for Configuration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Configuration")
            .field("type", &self.kind.name)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy)]
pub(crate) struct ConfigurationType {
    pub(crate) name: &'static str,
    id: TypeId,
}

impl ConfigurationType {
    pub(crate) fn of<C: 'static>() -> Self {
        Self {
            name: type_name::<C>(),
            id: TypeId::of::<C>(),
        }
    }

    pub(crate) fn matches(self, other: Self) -> bool {
        self.id == other.id
    }
}
