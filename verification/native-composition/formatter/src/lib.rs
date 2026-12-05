use aios_kernel::{AssemblyError, CallContext, CallError, ComponentBatch, Manifest};
use composition_contracts::{RenderReport, Report, TextSource};

pub const ID: &str = "formatter";

pub fn register(batch: &mut ComponentBatch) -> Result<(), AssemblyError> {
    batch.register(
        Manifest::new(ID)
            .requires_named::<TextSource>("primary", 1)
            .provides::<Report>(0),
        |context| context.publish::<Report>(Box::new(Formatter)),
    )
}

struct Formatter;

impl RenderReport for Formatter {
    fn render(&self, context: CallContext<'_>) -> Result<String, CallError> {
        context.with_dependency_named::<TextSource, _>("primary", |source, _| {
            format!("Report: {}", source.text())
        })
    }
}
