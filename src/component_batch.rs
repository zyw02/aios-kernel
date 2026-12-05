use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;
use std::sync::{Arc, Weak};

use crate::configuration::{Configuration, ConfigurationType};
use crate::{AssemblyError, Catalog, Manifest, StartContext, StartResult};

type Start =
    dyn for<'a> Fn(&mut StartContext<'a>, Option<&Configuration>) -> StartResult + Send + Sync;

pub(crate) type FactoryRegistration = Weak<Start>;

#[derive(Clone)]
pub(crate) struct Factory {
    pub(crate) configuration: Option<ConfigurationType>,
    pub(crate) start: Arc<Start>,
}

impl Factory {
    pub(crate) fn same_registration(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.start, &other.start)
    }

    pub(crate) fn registration(&self) -> FactoryRegistration {
        Arc::downgrade(&self.start)
    }
}

/// Native component declarations and factories for a single registry update.
#[derive(Default)]
pub struct ComponentBatch {
    pub(crate) catalog: Arc<Catalog>,
    pub(crate) factories: BTreeMap<&'static str, Factory>,
}

impl ComponentBatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(
        &mut self,
        manifest: Manifest,
        start: impl for<'a> Fn(&mut StartContext<'a>) -> StartResult + Send + Sync + 'static,
    ) -> Result<(), AssemblyError> {
        self.register_factory(
            manifest,
            Factory {
                configuration: None,
                start: Arc::new(move |ctx, _| start(ctx)),
            },
        )
    }

    pub fn register_configured<C: Send + Sync + 'static>(
        &mut self,
        manifest: Manifest,
        start: impl for<'a> Fn(&mut StartContext<'a>, &C) -> StartResult + Send + Sync + 'static,
    ) -> Result<(), AssemblyError> {
        self.register_factory(
            manifest,
            Factory {
                configuration: Some(ConfigurationType::of::<C>()),
                start: Arc::new(move |ctx, configuration| {
                    let value = configuration
                        .and_then(Configuration::get::<C>)
                        .expect("validated configuration");
                    start(ctx, value)
                }),
            },
        )
    }

    fn register_factory(
        &mut self,
        manifest: Manifest,
        factory: Factory,
    ) -> Result<(), AssemblyError> {
        let id = manifest.id;
        Arc::make_mut(&mut self.catalog).register(manifest)?;
        self.factories.insert(id, factory);
        Ok(())
    }

    pub(crate) fn merged(&self, added: &Self) -> Result<Self, AssemblyError> {
        let mut catalog = self.catalog.as_ref().clone();
        for manifest in added.catalog.manifests() {
            catalog.register(manifest.clone())?;
        }
        let mut factories = self.factories.clone();
        factories.extend(
            added
                .factories
                .iter()
                .map(|(&id, factory)| (id, factory.clone())),
        );
        Ok(Self {
            catalog: Arc::new(catalog),
            factories,
        })
    }

    pub(crate) fn without(&self, removed: &BTreeSet<&'static str>) -> Self {
        let mut catalog = self.catalog.as_ref().clone();
        catalog.remove_components(removed);
        Self {
            catalog: Arc::new(catalog),
            factories: self
                .factories
                .iter()
                .filter(|(id, _)| !removed.contains(*id))
                .map(|(&id, factory)| (id, factory.clone()))
                .collect(),
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum UnregisterError {
    UnknownComponent(String),
    InUse {
        scope: String,
        component: &'static str,
    },
}

impl fmt::Display for UnregisterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownComponent(id) => write!(f, "component {id} is not registered"),
            Self::InUse { scope, component } => {
                write!(f, "component {component} is still held by scope {scope}")
            }
        }
    }
}

impl Error for UnregisterError {}
