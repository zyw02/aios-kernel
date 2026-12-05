use std::num::NonZeroUsize;
use std::sync::mpsc;
use std::time::Duration;

use aios_kernel::{
    CallError, ComponentBatch, ComponentSelection, EventBatch, KernelBuilder, Manifest,
    PrepareError, ScopeLimits, Service, ServiceHandle, ServiceKey, ServiceReference,
    UnregisterError,
};
use composition_contracts::{ReadText, Report, TextSource};
use composition_expanded_source as expanded_source;
use composition_formatter as formatter;

const LOCAL_SOURCE: &str = "local-source";

struct LocalText(String);

impl ReadText for LocalText {
    fn text(&self) -> &str {
        &self.0
    }
}

fn render(handle: &ServiceHandle<Report>) -> Result<String, CallError> {
    handle.call(|report, context| report.render(context))?
}

#[test]
fn independent_packages_recompose_one_product_while_another_keeps_serving() {
    let mut builder = KernelBuilder::new();
    builder
        .register_configured(
            Manifest::new(LOCAL_SOURCE).provides_named::<TextSource>("primary", 1),
            |context, text: &String| {
                context.publish_named::<TextSource>("primary", Box::new(LocalText(text.clone())))
            },
        )
        .unwrap();
    let kernel = builder.build();
    kernel
        .open_scope(
            "compact",
            ScopeLimits {
                preparations: NonZeroUsize::MIN,
                background_tasks: NonZeroUsize::MIN,
                retired_assemblies: NonZeroUsize::MIN,
                ..ScopeLimits::default()
            },
        )
        .unwrap();
    kernel.open_scope("full", ScopeLimits::default()).unwrap();

    let mut components = ComponentBatch::new();
    formatter::register(&mut components).unwrap();
    kernel.register_components(components).unwrap();

    let compact = [
        ComponentSelection::configured(LOCAL_SOURCE, String::from("compact")),
        ComponentSelection::new(formatter::ID),
    ];
    let full = [
        ComponentSelection::configured(LOCAL_SOURCE, String::from("full baseline")),
        ComponentSelection::new(formatter::ID),
    ];
    for (scope, config) in [("compact", &compact), ("full", &full)] {
        let candidate = kernel.prepare_configured(scope, config).unwrap();
        assert_eq!(kernel.commit(candidate), Ok(1));
    }
    let compact_handle = kernel.service::<Report>("compact").unwrap();
    let full_handle = kernel.service::<Report>("full").unwrap();
    assert_eq!(render(&compact_handle).unwrap(), "Report: compact");
    assert_eq!(render(&full_handle).unwrap(), "Report: full baseline");
    let (_, mut compact_events) = kernel.subscribe("compact");
    let (_, mut full_events) = kernel.subscribe("full");

    let mut extension = ComponentBatch::new();
    expanded_source::register(&mut extension).unwrap();
    kernel.register_components(extension).unwrap();
    let catalog = kernel.catalog();
    let formatter = {
        let name_from_product_config = String::from("expanded");
        ComponentSelection::new(formatter::ID)
            .bind_dependency_by_name(
                &catalog,
                ServiceReference {
                    interface: "composition.text-source",
                    major: 1,
                    name: Some("primary"),
                },
                Some(&name_from_product_config),
            )
            .unwrap()
    };
    drop(catalog);

    let invalid = [
        formatter.clone(),
        ComponentSelection::configured(expanded_source::ID, String::new()),
    ];
    assert!(matches!(
        kernel.prepare_configured("full", &invalid),
        Err(PrepareError::Component {
            id: expanded_source::ID,
            ..
        })
    ));
    assert_eq!(
        kernel.poll_events(&mut full_events),
        Ok(EventBatch::Events(vec![]))
    );
    assert_eq!(render(&full_handle).unwrap(), "Report: full baseline");

    let modified = [
        formatter,
        ComponentSelection::configured(expanded_source::ID, String::from("full expanded")),
    ];
    let snapshot = kernel.registry("full").unwrap();
    let preview = kernel.preview_configured_at(&snapshot, &modified).unwrap();
    let candidate = kernel.prepare_preview(preview).unwrap();
    assert_eq!(render(&full_handle).unwrap(), "Report: full baseline");

    let timeout = Duration::from_secs(5);
    let (entered, ready) = mpsc::channel();
    let (resume, waiting) = mpsc::channel();
    std::thread::scope(|threads| {
        let worker = threads.spawn(|| {
            full_handle
                .call(move |report, context| {
                    entered.send(()).unwrap();
                    waiting.recv_timeout(timeout).unwrap();
                    report.render(context)
                })
                .unwrap()
                .unwrap()
        });
        ready.recv_timeout(timeout).unwrap();
        assert_eq!(kernel.commit(candidate), Ok(2));
        assert_eq!(render(&full_handle), Err(CallError::Retired));
        assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 1);
        resume.send(()).unwrap();
        assert_eq!(worker.join().unwrap(), "Report: full baseline");
    });

    let active = kernel.registry("full").unwrap();
    assert_eq!(
        active.dependency_target(formatter::ID, ServiceKey::named(TextSource::ID, "primary")),
        Some(ServiceKey::named(TextSource::ID, expanded_source::NAME))
    );
    assert_eq!(
        render(&kernel.service::<Report>("full").unwrap()).unwrap(),
        "Report: full expanded"
    );
    assert_eq!(
        kernel.unregister_components(&[expanded_source::ID]),
        Err(UnregisterError::InUse {
            scope: "full".into(),
            component: expanded_source::ID
        })
    );
    assert_eq!(render(&compact_handle).unwrap(), "Report: compact");
    assert_eq!(
        kernel.poll_events(&mut compact_events),
        Ok(EventBatch::Events(vec![]))
    );
    let EventBatch::Events(events) = kernel.poll_events(&mut full_events).unwrap() else {
        panic!("expected the published assembly change");
    };
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].revision, 2);

    let restored = kernel.prepare_configured("full", &full).unwrap();
    assert_eq!(kernel.commit(restored), Ok(3));
    assert_eq!(
        kernel
            .collect_scope_retired("full", timeout)
            .unwrap()
            .pending,
        0
    );
    kernel
        .unregister_components(&[expanded_source::ID])
        .unwrap();
    assert!(kernel.catalog().manifest(expanded_source::ID).is_none());
    assert_eq!(
        render(&kernel.service::<Report>("full").unwrap()).unwrap(),
        "Report: full baseline"
    );
    assert_eq!(render(&compact_handle).unwrap(), "Report: compact");
}
