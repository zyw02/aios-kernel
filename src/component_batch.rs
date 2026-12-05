use std::collections::BTreeMap;
use std::sync::Arc;

use crate::configuration::{Configuration, ConfigurationType};
use crate::{AssemblyError, Catalog, Manifest, StartContext, StartResult};

type Start =
    Arc<dyn for<'a> Fn(&mut StartContext<'a>, Option<&Configuration>) -> StartResult + Send + Sync>;

#[derive(Clone)]
pub(crate) struct Factory {
    pub(crate) configuration: Option<ConfigurationType>,
    pub(crate) start: Start,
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
}
