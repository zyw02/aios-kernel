use std::error::Error;
use std::time::Duration;

use aios_kernel::{CallContext, CallError, KernelBuilder, Manifest, Service, ServiceId};

struct Journal;
impl Service for Journal {
    const ID: ServiceId = ServiceId {
        name: "example.journal",
        major: 1,
    };
    type Api = dyn ReadJournal;
}

trait ReadJournal: Send + Sync {
    fn entries(&self) -> &[&str];
}

struct InMemoryJournal(Vec<&'static str>);

impl ReadJournal for InMemoryJournal {
    fn entries(&self) -> &[&str] {
        &self.0
    }
}

struct Report;
impl Service for Report {
    const ID: ServiceId = ServiceId {
        name: "example.report",
        major: 1,
    };
    type Api = dyn ReportService;
}

trait ReportService: Send + Sync {
    fn read(&self, ctx: CallContext<'_>) -> Result<String, CallError>;
}

struct Summary;

impl ReportService for Summary {
    fn read(&self, ctx: CallContext<'_>) -> Result<String, CallError> {
        ctx.with_dependency::<Journal, _>(|journal, _| {
            format!("{} entries", journal.entries().len())
        })
    }
}

#[cfg(feature = "example-expanded")]
struct DetailedReport;

#[cfg(feature = "example-expanded")]
impl ReportService for DetailedReport {
    fn read(&self, ctx: CallContext<'_>) -> Result<String, CallError> {
        ctx.with_dependency::<Journal, _>(|journal, _| journal.entries().join(", "))
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut builder = KernelBuilder::new();
    builder.register(Manifest::new("journal").provides::<Journal>(0), |ctx| {
        ctx.publish::<Journal>(Box::new(InMemoryJournal(vec!["opened", "verified"])))
    })?;
    builder.register(
        Manifest::new("summary")
            .requires::<Journal>(0)
            .provides::<Report>(0),
        |ctx| ctx.publish::<Report>(Box::new(Summary)),
    )?;
    #[cfg(feature = "example-expanded")]
    builder.register(
        Manifest::new("details")
            .requires::<Journal>(0)
            .provides::<Report>(0),
        |ctx| ctx.publish::<Report>(Box::new(DetailedReport)),
    )?;

    let kernel = builder.build();
    let initial = ["journal", "summary"];
    let (_, mut subscriber) = kernel.subscribe("local");
    kernel.commit(kernel.prepare("local", &initial)?)?;
    let previous = kernel.service::<Report>("local").expect("assembled report");
    assert_eq!(previous.call(|report, ctx| report.read(ctx))??, "2 entries");

    #[cfg(feature = "example-expanded")]
    {
        kernel.commit(kernel.prepare("local", &["journal", "details"])?)?;
        assert_eq!(
            previous.call(|report, ctx| report.read(ctx)),
            Err(CallError::Retired)
        );
        let current = kernel.service::<Report>("local").expect("assembled report");
        assert_eq!(
            current.call(|report, ctx| report.read(ctx))??,
            "opened, verified"
        );
    }

    let event_count = match kernel.poll_events(&mut subscriber)? {
        aios_kernel::EventBatch::Events(events) => events.len(),
        aios_kernel::EventBatch::Resync(_) => return Err("unexpected expired event history".into()),
    };
    assert_eq!(
        event_count,
        if cfg!(feature = "example-expanded") {
            2
        } else {
            1
        }
    );
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);

    println!("ready at revision {}", kernel.status("local").revision);
    if std::env::args().any(|arg| arg == "--hold") {
        std::io::stdin().read_line(&mut String::new())?;
    }
    Ok(())
}
