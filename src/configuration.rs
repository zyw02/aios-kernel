use std::any::{Any, TypeId, type_name};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use crate::{AssemblyError, Catalog, Service, ServiceKey, ServiceReference};

pub(crate) type Configurations = BTreeMap<&'static str, Configuration>;
pub(crate) type ImportRoutes = BTreeMap<ServiceKey, ImportRoute>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ImportRoute {
    Single(ServiceKey),
    Group(Vec<ServiceKey>),
}

impl ImportRoute {
    pub(crate) fn targets(&self) -> &[ServiceKey] {
        match self {
            Self::Single(key) => std::slice::from_ref(key),
            Self::Group(keys) => keys,
        }
    }

    pub(crate) fn single_target(&self) -> Option<ServiceKey> {
        match self {
            Self::Single(key) => Some(*key),
            Self::Group(_) => None,
        }
    }

    pub(crate) fn group_targets(&self) -> Option<&[ServiceKey]> {
        match self {
            Self::Single(_) => None,
            Self::Group(keys) => Some(keys),
        }
    }
}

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
        self,
        declared: Option<&'static str>,
        provided: Option<&'static str>,
    ) -> Self {
        let declared = ServiceKey {
            service: S::ID,
            name: declared,
        };
        self.bind_key(
            declared,
            ServiceKey {
                name: provided,
                ..declared
            },
        )
    }

    /// Resolve a product-configured dependency through catalog declarations.
    /// The selection retains canonical addresses and can outlive the input text.
    /// A replacement named target must be declared by a registered component.
    /// Selecting the dependency's own address restores the manifest binding.
    pub fn bind_dependency_by_name(
        self,
        catalog: &Catalog,
        dependency: ServiceReference<'_>,
        target: Option<&str>,
    ) -> Result<Self, AssemblyError> {
        let declared = catalog.resolve_import(self.id, dependency, false)?;
        let provided = if declared.name == target {
            declared
        } else {
            catalog.resolve_export(declared.service, target)?
        };
        Ok(self.bind_key(declared, provided))
    }

    fn bind_key(mut self, declared: ServiceKey, provided: ServiceKey) -> Self {
        if declared == provided {
            self.routes.remove(&declared);
        } else {
            self.routes.insert(declared, ImportRoute::Single(provided));
        }
        self
    }

    /// Select the ordered members of a declared service group. Each address
    /// uses the group's interface. `None` denotes the unnamed address.
    pub fn bind_group<S: Service>(
        mut self,
        group: &'static str,
        members: &[Option<&'static str>],
    ) -> Self {
        let targets = members
            .iter()
            .map(|&name| ServiceKey {
                service: S::ID,
                name,
            })
            .collect();
        self.routes
            .insert(ServiceKey::named(S::ID, group), ImportRoute::Group(targets));
        self
    }

    /// Resolve an ordered service group from product-configured names. Target
    /// names refer to exports of the same interface and major version.
    pub fn bind_group_by_name(
        mut self,
        catalog: &Catalog,
        group: ServiceReference<'_>,
        members: &[Option<&str>],
    ) -> Result<Self, AssemblyError> {
        let key = catalog.resolve_import(self.id, group, true)?;
        let targets = members
            .iter()
            .map(|&name| catalog.resolve_export(key.service, name))
            .collect::<Result<_, _>>()?;
        self.routes.insert(key, ImportRoute::Group(targets));
        Ok(self)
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
