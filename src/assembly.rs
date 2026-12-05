use std::any::TypeId;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;
use std::sync::Arc;

use crate::configuration::{ImportRoute, ImportRoutes};
use crate::{Topic, TopicContract, TopicId};

/// The stable name and major version of a service interface.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ServiceId {
    pub name: &'static str,
    pub major: u16,
}

impl fmt::Display for ServiceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.name, self.major)
    }
}

/// The address of one service within an assembly. The optional name separates
/// implementations of the same versioned interface.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ServiceKey {
    pub service: ServiceId,
    pub name: Option<&'static str>,
}

impl ServiceKey {
    pub const fn unnamed(service: ServiceId) -> Self {
        Self {
            service,
            name: None,
        }
    }

    pub const fn named(service: ServiceId, name: &'static str) -> Self {
        Self {
            service,
            name: Some(name),
        }
    }
}

impl fmt::Display for ServiceKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.service.fmt(f)?;
        if let Some(name) = self.name {
            write!(f, "[{name}]")?;
        }
        Ok(())
    }
}

/// A service or dependency name read from product configuration.
/// Resolution turns it into the canonical Rust contract's `ServiceKey`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ServiceReference<'a> {
    pub interface: &'a str,
    pub major: u16,
    pub name: Option<&'a str>,
}

impl ServiceReference<'_> {
    fn matches(self, key: ServiceKey) -> bool {
        key.service.name == self.interface
            && key.service.major == self.major
            && key.name == self.name
    }
}

/// A native interface. The marker and API are shared by its providers and consumers.
pub trait Service: 'static {
    const ID: ServiceId;
    type Api: ?Sized + Send + Sync + 'static;
}

#[derive(Clone, Copy, Debug)]
struct Contract {
    key: ServiceKey,
    marker: TypeId,
    minor: u16,
}

impl Contract {
    fn of<S: Service>(name: Option<&'static str>, minor: u16) -> Self {
        Self {
            key: ServiceKey {
                service: S::ID,
                name,
            },
            marker: TypeId::of::<S>(),
            minor,
        }
    }
}

/// A component's promise to provide a service of at least this minor version.
#[derive(Clone, Copy, Debug)]
pub struct Export(Contract);

impl Export {
    pub fn of<S: Service>(minor: u16) -> Self {
        Self(Contract::of::<S>(None, minor))
    }

    pub fn named<S: Service>(name: &'static str, minor: u16) -> Self {
        Self(Contract::of::<S>(Some(name), minor))
    }

    pub fn id(self) -> ServiceId {
        self.0.key.service
    }

    pub fn key(self) -> ServiceKey {
        self.0.key
    }

    pub fn minor(self) -> u16 {
        self.0.minor
    }

    pub(crate) fn matches<S: Service>(self, key: ServiceKey) -> bool {
        self.0.key == key && self.0.marker == TypeId::of::<S>()
    }
}

/// A component's declared dependency and its minimum compatible minor version.
#[derive(Clone, Copy, Debug)]
pub struct Import {
    contract: Contract,
    required: bool,
    group: bool,
}

impl Import {
    pub fn of<S: Service>(minimum_minor: u16) -> Self {
        Self {
            contract: Contract::of::<S>(None, minimum_minor),
            required: true,
            group: false,
        }
    }

    pub fn named<S: Service>(name: &'static str, minimum_minor: u16) -> Self {
        Self {
            contract: Contract::of::<S>(Some(name), minimum_minor),
            required: true,
            group: false,
        }
    }

    pub fn optional<S: Service>(minimum_minor: u16) -> Self {
        Self {
            contract: Contract::of::<S>(None, minimum_minor),
            required: false,
            group: false,
        }
    }

    pub fn optional_named<S: Service>(name: &'static str, minimum_minor: u16) -> Self {
        Self {
            contract: Contract::of::<S>(Some(name), minimum_minor),
            required: false,
            group: false,
        }
    }

    /// Each selected group member is required. An unconfigured group is empty.
    pub fn group<S: Service>(name: &'static str, minimum_minor: u16) -> Self {
        Self {
            contract: Contract::of::<S>(Some(name), minimum_minor),
            required: true,
            group: true,
        }
    }

    pub fn id(self) -> ServiceId {
        self.contract.key.service
    }

    pub fn key(self) -> ServiceKey {
        self.contract.key
    }

    pub fn minimum_minor(self) -> u16 {
        self.contract.minor
    }

    pub fn is_required(self) -> bool {
        self.required
    }

    pub fn is_group(self) -> bool {
        self.group
    }

    pub(crate) fn matches<S: Service>(self, key: ServiceKey) -> bool {
        self.contract.key == key && self.contract.marker == TypeId::of::<S>()
    }
}

/// The declarative contract of a component, inspectable before running it.
#[derive(Clone, Debug)]
pub struct Manifest {
    pub id: &'static str,
    pub exports: Vec<Export>,
    pub imports: Vec<Import>,
    pub emits: Vec<TopicContract>,
    pub observes: Vec<TopicContract>,
    pub observes_lifecycle: bool,
    pub exclusive_resources: BTreeSet<&'static str>,
}

impl Manifest {
    pub fn new(id: &'static str) -> Self {
        Self {
            id,
            exports: Vec::new(),
            imports: Vec::new(),
            emits: Vec::new(),
            observes: Vec::new(),
            observes_lifecycle: false,
            exclusive_resources: BTreeSet::new(),
        }
    }

    pub fn provides<S: Service>(mut self, minor: u16) -> Self {
        self.exports.push(Export::of::<S>(minor));
        self
    }

    pub fn provides_named<S: Service>(mut self, name: &'static str, minor: u16) -> Self {
        self.exports.push(Export::named::<S>(name, minor));
        self
    }

    pub fn requires<S: Service>(mut self, minimum_minor: u16) -> Self {
        self.imports.push(Import::of::<S>(minimum_minor));
        self
    }

    pub fn requires_named<S: Service>(mut self, name: &'static str, minimum_minor: u16) -> Self {
        self.imports.push(Import::named::<S>(name, minimum_minor));
        self
    }

    /// Grant access to a compatible provider when selected and available.
    pub fn uses_optional<S: Service>(mut self, minimum_minor: u16) -> Self {
        self.imports.push(Import::optional::<S>(minimum_minor));
        self
    }

    /// Grant access to a compatible named provider when selected and available.
    pub fn uses_optional_named<S: Service>(
        mut self,
        name: &'static str,
        minimum_minor: u16,
    ) -> Self {
        self.imports
            .push(Import::optional_named::<S>(name, minimum_minor));
        self
    }

    /// Use an ordered set of services selected by scope configuration.
    pub fn uses_group<S: Service>(mut self, name: &'static str, minimum_minor: u16) -> Self {
        self.imports.push(Import::group::<S>(name, minimum_minor));
        self
    }

    pub fn emits<T: Topic>(mut self) -> Self {
        self.emits.push(TopicContract::of::<T>());
        self
    }

    pub fn observes<T: Topic>(mut self) -> Self {
        self.observes.push(TopicContract::of::<T>());
        self
    }

    pub fn observes_lifecycle(mut self) -> Self {
        self.observes_lifecycle = true;
        self
    }

    /// Claim sole use of a named resource while this instance owns its effects.
    /// All native components accessing the same resource must declare the same name.
    pub fn reserves_exclusively(mut self, resource: &'static str) -> Self {
        self.exclusive_resources.insert(resource);
        self
    }
}

#[derive(Clone, Default)]
pub struct Catalog {
    manifests: BTreeMap<&'static str, Manifest>,
    services: BTreeMap<ServiceId, (TypeId, &'static str)>,
    topics: BTreeMap<TopicId, TypeId>,
}

impl Catalog {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, manifest: Manifest) -> Result<(), AssemblyError> {
        if self.manifests.contains_key(manifest.id) {
            return Err(AssemblyError::DuplicateComponent(manifest.id));
        }
        let mut shapes = BTreeMap::new();
        for import in &manifest.imports {
            if shapes
                .insert(import.key(), import.group)
                .is_some_and(|group| group != import.group)
            {
                return Err(AssemblyError::DependencyKindConflict {
                    component: manifest.id,
                    key: import.key(),
                });
            }
        }
        let mut services = BTreeMap::new();
        for contract in manifest
            .exports
            .iter()
            .map(|export| export.0)
            .chain(manifest.imports.iter().map(|import| import.contract))
        {
            let service = contract.key.service;
            if let Some(&(marker, registered_by)) = self
                .services
                .get(&service)
                .or_else(|| services.get(&service))
                && marker != contract.marker
            {
                return Err(AssemblyError::ServiceContractMismatch {
                    service,
                    registered_by,
                    component: manifest.id,
                });
            }
            services.insert(service, (contract.marker, manifest.id));
        }
        let mut topics = BTreeMap::new();
        for contract in manifest.emits.iter().chain(&manifest.observes) {
            let id = contract.id();
            if self
                .topics
                .get(&id)
                .or_else(|| topics.get(&id))
                .is_some_and(|marker| *marker != contract.marker)
            {
                return Err(AssemblyError::TopicMismatch(id));
            }
            topics.insert(id, contract.marker);
        }
        for (id, declaration) in services {
            self.services.entry(id).or_insert(declaration);
        }
        self.topics.extend(topics);
        self.manifests.insert(manifest.id, manifest);
        Ok(())
    }

    pub fn manifest(&self, id: &str) -> Option<&Manifest> {
        self.manifests.get(id)
    }

    pub fn manifests(&self) -> impl ExactSizeIterator<Item = &Manifest> {
        self.manifests.values()
    }

    pub(crate) fn resolve_import(
        &self,
        component: &str,
        reference: ServiceReference<'_>,
        group: bool,
    ) -> Result<ServiceKey, AssemblyError> {
        let manifest = self
            .manifest(component)
            .ok_or_else(|| AssemblyError::UnknownComponent(component.to_owned()))?;
        let import = manifest
            .imports
            .iter()
            .find(|import| reference.matches(import.key()))
            .ok_or_else(|| AssemblyError::UnknownImportAddress {
                component: manifest.id,
                interface: reference.interface.to_owned(),
                major: reference.major,
                name: reference.name.map(str::to_owned),
            })?;
        if import.group != group {
            return Err(AssemblyError::DependencyKindConflict {
                component: manifest.id,
                key: import.key(),
            });
        }
        Ok(import.key())
    }

    pub(crate) fn resolve_export(
        &self,
        service: ServiceId,
        name: Option<&str>,
    ) -> Result<ServiceKey, AssemblyError> {
        let Some(name) = name else {
            return Ok(ServiceKey::unnamed(service));
        };
        self.manifests
            .values()
            .flat_map(|manifest| &manifest.exports)
            .map(|export| export.key())
            .find(|key| key.service == service && key.name == Some(name))
            .ok_or_else(|| AssemblyError::UnknownExportAddress {
                service,
                name: name.to_owned(),
            })
    }

    pub(crate) fn remove_components(&mut self, removed: &BTreeSet<&'static str>) {
        // Keep canonical interface and topic types valid for existing snapshots.
        self.manifests.retain(|id, _| !removed.contains(id));
    }

    /// Resolve one scope's selected components without executing component code.
    pub fn plan(&self, selected: &[&str]) -> Result<Plan, AssemblyError> {
        self.plan_selection(selected.iter().map(|&name| (name, None)))
    }

    pub(crate) fn plan_selection<'a>(
        &self,
        selected: impl IntoIterator<Item = (&'a str, Option<&'a ImportRoutes>)>,
    ) -> Result<Plan, AssemblyError> {
        let mut manifests = BTreeMap::new();
        let mut routes = DependencyRoutes::new();
        for (name, overrides) in selected {
            let manifest = self
                .manifest(name)
                .ok_or_else(|| AssemblyError::UnknownComponent(name.to_owned()))?;
            if manifests.insert(manifest.id, manifest).is_some() {
                return Err(AssemblyError::DuplicateSelection(manifest.id));
            }
            let mut component_routes = overrides.cloned().unwrap_or_default();
            for (&key, route) in &component_routes {
                let import = manifest
                    .imports
                    .iter()
                    .find(|import| import.key() == key)
                    .ok_or(AssemblyError::UndeclaredDependencyRoute {
                        component: manifest.id,
                        key,
                    })?;
                if import.group != matches!(route, ImportRoute::Group(_)) {
                    return Err(AssemblyError::DependencyKindConflict {
                        component: manifest.id,
                        key,
                    });
                }
                if let ImportRoute::Group(targets) = route {
                    let mut seen = BTreeSet::new();
                    if let Some(&member) = targets.iter().find(|&&member| !seen.insert(member)) {
                        return Err(AssemblyError::DuplicateGroupMember {
                            component: manifest.id,
                            group: key,
                            member,
                        });
                    }
                }
            }
            for import in manifest.imports.iter().filter(|import| import.group) {
                component_routes
                    .entry(import.key())
                    .or_insert_with(|| ImportRoute::Group(Vec::new()));
            }
            if !component_routes.is_empty() {
                routes.insert(manifest.id, component_routes);
            }
        }

        let mut bindings = BTreeMap::new();
        let mut reserved = BTreeMap::new();
        for (&component, manifest) in &manifests {
            for &resource in &manifest.exclusive_resources {
                if let Some(first) = reserved.insert(resource, component) {
                    return Err(AssemblyError::ConflictingExclusiveResource {
                        resource,
                        first,
                        second: component,
                    });
                }
            }
            for Export(contract) in &manifest.exports {
                let binding = ServiceBinding {
                    service: contract.key.service,
                    name: contract.key.name,
                    provider: component,
                    offered_minor: contract.minor,
                    consumers: Vec::new(),
                };
                if let Some(other) = bindings.insert(contract.key, binding) {
                    return Err(AssemblyError::ConflictingProviders {
                        service: contract.key.service,
                        first: other.provider,
                        second: component,
                    }
                    .with_name(contract.key.name));
                }
            }
        }

        let mut dependencies = BTreeMap::new();
        for (&component, manifest) in &manifests {
            let mut upstream = DependencyEdges::new();
            for &Import {
                contract, required, ..
            } in &manifest.imports
            {
                let targets = routes
                    .get(component)
                    .and_then(|routes| routes.get(&contract.key))
                    .map_or(std::slice::from_ref(&contract.key), ImportRoute::targets);
                for &target in targets {
                    let Some(binding) = bindings.get_mut(&target) else {
                        if required {
                            return Err(AssemblyError::MissingService {
                                component,
                                service: target.service,
                            }
                            .with_name(target.name));
                        }
                        continue;
                    };
                    if binding.offered_minor < contract.minor {
                        return Err(AssemblyError::VersionMismatch {
                            component,
                            provider: binding.provider,
                            service: target.service,
                            required_minor: contract.minor,
                            offered_minor: binding.offered_minor,
                        }
                        .with_name(target.name));
                    }
                    binding.record_consumer(component, contract.minor, required);
                    *upstream.entry(binding.provider).or_default() |= required;
                }
            }
            dependencies.insert(component, upstream);
        }

        let ordered = order(&dependencies)?;
        Ok(Plan {
            graph: Arc::new(PlanGraph {
                ordered,
                dependencies,
                bindings: bindings.into_values().collect(),
            }),
            routes: Arc::new(routes),
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServiceConsumer {
    pub component: &'static str,
    pub required_minor: u16,
    pub required: bool,
}

/// A resolved service contract and its declared consumers in one assembly.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServiceBinding {
    pub service: ServiceId,
    pub name: Option<&'static str>,
    pub provider: &'static str,
    pub offered_minor: u16,
    pub consumers: Vec<ServiceConsumer>,
}

impl ServiceBinding {
    pub fn key(&self) -> ServiceKey {
        ServiceKey {
            service: self.service,
            name: self.name,
        }
    }

    fn record_consumer(&mut self, component: &'static str, required_minor: u16, required: bool) {
        if let Some(last) = self
            .consumers
            .last_mut()
            .filter(|last| last.component == component)
        {
            last.required_minor = last.required_minor.max(required_minor);
            last.required |= required;
        } else {
            self.consumers.push(ServiceConsumer {
                component,
                required_minor,
                required,
            });
        }
    }
}

// Presence orders startup and cleanup. The value determines fault propagation.
pub(crate) type DependencyEdges = BTreeMap<&'static str, bool>;
pub(crate) type DependencyRoutes = BTreeMap<&'static str, ImportRoutes>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Plan {
    graph: Arc<PlanGraph>,
    pub(crate) routes: Arc<DependencyRoutes>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PlanGraph {
    ordered: Vec<&'static str>,
    dependencies: BTreeMap<&'static str, DependencyEdges>,
    bindings: Vec<ServiceBinding>,
}

impl Plan {
    pub fn startup_order(&self) -> &[&'static str] {
        &self.graph.ordered
    }

    pub fn bindings(&self) -> impl ExactSizeIterator<Item = &ServiceBinding> {
        self.graph.bindings.iter()
    }

    /// Return the explicitly configured address for an import, if it was changed.
    pub fn dependency_target(&self, component: &str, declared: ServiceKey) -> Option<ServiceKey> {
        self.routes.get(component)?.get(&declared)?.single_target()
    }

    /// Return the declared group's ordered addresses, including an empty group.
    pub fn group_targets(&self, component: &str, declared: ServiceKey) -> Option<&[ServiceKey]> {
        self.routes.get(component)?.get(&declared)?.group_targets()
    }

    pub(crate) fn dependencies(&self, component: &str) -> Option<&DependencyEdges> {
        self.graph.dependencies.get(component)
    }

    pub(crate) fn dependency_closure(&self, component: &'static str) -> BTreeSet<&'static str> {
        let mut closure = BTreeSet::new();
        let mut pending = vec![component];
        while let Some(id) = pending.pop() {
            if closure.insert(id) {
                pending.extend(self.graph.dependencies[id].keys().copied());
            }
        }
        closure
    }

    pub(crate) fn resolve_available(
        mut self,
        available: &BTreeSet<&str>,
    ) -> (Self, Vec<Suspension>) {
        let suspended = self.suspensions(|component| available.contains(component));
        if suspended.is_empty() {
            return (self, suspended);
        }
        let graph = Arc::make_mut(&mut self.graph);
        let blocked: BTreeSet<_> = suspended.iter().map(|item| item.component).collect();
        graph
            .ordered
            .retain(|component| !blocked.contains(component));
        graph.dependencies.retain(|component, providers| {
            providers.retain(|provider, _| !blocked.contains(provider));
            !blocked.contains(component)
        });
        graph.bindings.retain_mut(|binding| {
            binding
                .consumers
                .retain(|consumer| !blocked.contains(consumer.component));
            !blocked.contains(binding.provider)
        });
        Arc::make_mut(&mut self.routes).retain(|component, _| !blocked.contains(component));
        (self, suspended)
    }

    pub(crate) fn suspensions(&self, available: impl Fn(&str) -> bool) -> Vec<Suspension> {
        let mut eligible = BTreeSet::new();
        let mut suspended = Vec::new();
        for &component in self.startup_order() {
            let reason = if !available(component) {
                SuspensionReason::Unavailable
            } else if let Some(dependency) = self.graph.dependencies[component]
                .iter()
                .filter_map(|(&provider, &required)| required.then_some(provider))
                .find(|provider| !eligible.contains(provider))
            {
                SuspensionReason::WaitingFor(dependency)
            } else {
                eligible.insert(component);
                continue;
            };
            suspended.push(Suspension { component, reason });
        }
        suspended
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct Suspension {
    pub component: &'static str,
    pub reason: SuspensionReason,
}

#[derive(Debug, Eq, PartialEq)]
pub enum SuspensionReason {
    Unavailable,
    WaitingFor(&'static str),
}

fn order(
    dependencies: &BTreeMap<&'static str, DependencyEdges>,
) -> Result<Vec<&'static str>, AssemblyError> {
    let mut consumers = BTreeMap::<_, Vec<_>>::new();
    let mut remaining = BTreeMap::new();
    let mut ready = BTreeSet::new();
    for (&component, providers) in dependencies {
        remaining.insert(component, providers.len());
        if providers.is_empty() {
            ready.insert(component);
        }
        for &provider in providers.keys() {
            consumers.entry(provider).or_default().push(component);
        }
    }

    let mut ordered = Vec::with_capacity(dependencies.len());
    while let Some(component) = ready.pop_first() {
        ordered.push(component);
        for &consumer in consumers.get(component).into_iter().flatten() {
            let count = remaining.get_mut(consumer).expect("known consumer");
            *count -= 1;
            if *count == 0 {
                ready.insert(consumer);
            }
        }
    }
    if let Some((&blocked, _)) = remaining.iter().find(|(_, count)| **count > 0) {
        // Each remaining component has an unresolved dependency. Following one
        // per step reaches a cycle, even when `blocked` is outside that cycle.
        let mut positions = BTreeMap::new();
        let mut path = Vec::new();
        let mut component = blocked;
        loop {
            if let Some(&start) = positions.get(component) {
                let mut cycle = path.split_off(start);
                cycle.push(component);
                return Err(AssemblyError::DependencyCycle(cycle));
            }
            positions.insert(component, path.len());
            path.push(component);
            component = dependencies[component]
                .keys()
                .copied()
                .find(|provider| remaining[provider] > 0)
                .expect("blocked component has an unresolved dependency");
        }
    }
    Ok(ordered)
}

#[derive(Debug, Eq, PartialEq)]
pub enum AssemblyError {
    DuplicateComponent(&'static str),
    ServiceContractMismatch {
        service: ServiceId,
        registered_by: &'static str,
        component: &'static str,
    },
    TopicMismatch(TopicId),
    UnknownComponent(String),
    DuplicateSelection(&'static str),
    UndeclaredDependencyRoute {
        component: &'static str,
        key: ServiceKey,
    },
    UnknownImportAddress {
        component: &'static str,
        interface: String,
        major: u16,
        name: Option<String>,
    },
    UnknownExportAddress {
        service: ServiceId,
        name: String,
    },
    DependencyKindConflict {
        component: &'static str,
        key: ServiceKey,
    },
    DuplicateGroupMember {
        component: &'static str,
        group: ServiceKey,
        member: ServiceKey,
    },
    ConflictingProviders {
        service: ServiceId,
        first: &'static str,
        second: &'static str,
    },
    ConflictingExclusiveResource {
        resource: &'static str,
        first: &'static str,
        second: &'static str,
    },
    MissingService {
        component: &'static str,
        service: ServiceId,
    },
    VersionMismatch {
        component: &'static str,
        provider: &'static str,
        service: ServiceId,
        required_minor: u16,
        offered_minor: u16,
    },
    NamedService {
        name: &'static str,
        error: Box<AssemblyError>,
    },
    DependencyCycle(Vec<&'static str>),
}

impl AssemblyError {
    fn with_name(self, name: Option<&'static str>) -> Self {
        match name {
            Some(name) => Self::NamedService {
                name,
                error: Box::new(self),
            },
            None => self,
        }
    }
}

impl fmt::Display for AssemblyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateComponent(id) => write!(f, "component {id} is already registered"),
            Self::ServiceContractMismatch {
                service,
                registered_by,
                component,
            } => write!(
                f,
                "{component} declares a different Rust contract for {service} than {registered_by}"
            ),
            Self::TopicMismatch(id) => write!(f, "different Rust contracts for topic {id}"),
            Self::UnknownComponent(id) => write!(f, "component {id} is not registered"),
            Self::DuplicateSelection(id) => write!(f, "component {id} is selected twice"),
            Self::UndeclaredDependencyRoute { component, key } => {
                write!(f, "component {component} has no import for {key}")
            }
            Self::UnknownImportAddress {
                component,
                interface,
                major,
                name,
            } => {
                write!(
                    f,
                    "component {component} has no import for {interface}@{major}"
                )?;
                if let Some(name) = name {
                    write!(f, "[{name}]")?;
                }
                Ok(())
            }
            Self::UnknownExportAddress { service, name } => {
                write!(f, "no component declares export {service}[{name}]")
            }
            Self::DependencyKindConflict { component, key } => {
                write!(
                    f,
                    "component {component} uses {key} as both a single dependency and a group"
                )
            }
            Self::DuplicateGroupMember {
                component,
                group,
                member,
            } => {
                write!(
                    f,
                    "component {component} selects {member} more than once in {group}"
                )
            }
            Self::ConflictingProviders {
                service,
                first,
                second,
            } => {
                write!(f, "{first} and {second} both provide {service}")
            }
            Self::ConflictingExclusiveResource {
                resource,
                first,
                second,
            } => write!(
                f,
                "{first} and {second} both reserve {resource} exclusively"
            ),
            Self::MissingService { component, service } => {
                write!(
                    f,
                    "component {component} requires {service}, with no selected provider"
                )
            }
            Self::VersionMismatch {
                component,
                provider,
                service,
                required_minor,
                offered_minor,
            } => {
                write!(
                    f,
                    "{component} needs {service}.{required_minor}, but {provider} provides {service}.{offered_minor}"
                )
            }
            Self::NamedService { name, error } => write!(f, "{error} (service name {name})"),
            Self::DependencyCycle(cycle) => write!(f, "dependency cycle {}", cycle.join(" -> ")),
        }
    }
}

impl Error for AssemblyError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::NamedService { error, .. } => Some(error.as_ref()),
            _ => None,
        }
    }
}
