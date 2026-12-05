use std::num::NonZeroUsize;

use aios_kernel::{
    AssemblyError, CallError, ComponentBatch, ComponentSelection, Kernel, KernelBuilder, Manifest,
    ScopeLimits, Service, ServiceHandle, ServiceReference,
};
use composition_contracts::{ReadText, Report, TextSource};

pub const LOCAL_SOURCE: &str = "local-source";

struct LocalText(String);

impl ReadText for LocalText {
    fn text(&self) -> &str {
        &self.0
    }
}

pub fn reference_kernel() -> Result<Kernel, AssemblyError> {
    let mut builder = KernelBuilder::new();
    builder.register_configured(
        Manifest::new(LOCAL_SOURCE).provides_named::<TextSource>("primary", 1),
        |context, text: &String| {
            if text.trim().is_empty() {
                return Err("local source needs nonempty text".into());
            }
            context.publish_named::<TextSource>("primary", Box::new(LocalText(text.clone())))
        },
    )?;
    let mut components = ComponentBatch::new();
    composition_formatter::register(&mut components)?;
    let kernel = builder.build();
    kernel.register_components(components)?;
    Ok(kernel)
}

pub fn compact_limits() -> ScopeLimits {
    ScopeLimits {
        // Two active instances and two slots for a private replacement.
        component_instances: NonZeroUsize::new(4),
        concurrent_calls: Some(NonZeroUsize::MIN),
        preparations: NonZeroUsize::MIN,
        ..ScopeLimits::default()
    }
}

pub fn formatter_route(
    kernel: &Kernel,
    target: &str,
) -> Result<ComponentSelection<'static>, AssemblyError> {
    ComponentSelection::new(composition_formatter::ID).bind_dependency_by_name(
        &kernel.catalog(),
        ServiceReference {
            interface: TextSource::ID.name,
            major: TextSource::ID.major,
            name: Some("primary"),
        },
        Some(target),
    )
}

pub fn render(handle: &ServiceHandle<Report>) -> Result<String, CallError> {
    handle.call(|report, context| report.render(context))?
}
