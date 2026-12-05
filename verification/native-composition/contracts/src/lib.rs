use aios_kernel::{CallContext, CallError, Service, ServiceId};

pub struct TextSource;
impl Service for TextSource {
    const ID: ServiceId = ServiceId {
        name: "composition.text-source",
        major: 1,
    };
    type Api = dyn ReadText;
}

pub trait ReadText: Send + Sync {
    fn text(&self) -> &str;
}

pub struct Report;
impl Service for Report {
    const ID: ServiceId = ServiceId {
        name: "composition.report",
        major: 1,
    };
    type Api = dyn RenderReport;
}

pub trait RenderReport: Send + Sync {
    fn render(&self, context: CallContext<'_>) -> Result<String, CallError>;
}
