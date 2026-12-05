use std::future::{Future, poll_fn};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use aios_kernel::{
    CallError, CommitEvent, ComponentBatch, ComponentSelection, EventBatch, Kernel, KernelBuilder,
    Manifest, PrepareError, ScopeChange, ScopeLimits, Service, ServiceHandle, ServiceKey,
    ServiceReference, UnregisterError,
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

fn kernel_with_local_source() -> Kernel {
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
    let mut components = ComponentBatch::new();
    formatter::register(&mut components).unwrap();
    kernel.register_components(components).unwrap();
    kernel
}

fn formatter_route(kernel: &Kernel, target: &str) -> ComponentSelection<'static> {
    ComponentSelection::new(formatter::ID)
        .bind_dependency_by_name(
            &kernel.catalog(),
            ServiceReference {
                interface: "composition.text-source",
                major: 1,
                name: Some("primary"),
            },
            Some(target),
        )
        .unwrap()
}

#[test]
fn independent_packages_recompose_one_product_while_another_keeps_serving() {
    let kernel = kernel_with_local_source();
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
    let formatter = {
        let name_from_product_config = String::from("expanded");
        formatter_route(&kernel, &name_from_product_config)
    };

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

#[test]
fn enhanced_recovers_asynchronously_while_standard_and_compact_keep_serving() {
    #[derive(Default)]
    struct Readiness {
        ready: bool,
        waker: Option<Waker>,
    }

    #[derive(Default)]
    struct Scheduled(AtomicBool);

    impl Wake for Scheduled {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    let kernel = kernel_with_local_source();
    let compact_limits = ScopeLimits {
        component_instances: NonZeroUsize::new(2),
        concurrent_calls: Some(NonZeroUsize::MIN),
        preparations: NonZeroUsize::MIN,
        ..ScopeLimits::default()
    };
    kernel.open_scope("compact", compact_limits).unwrap();
    kernel
        .open_scope("standard", ScopeLimits::default())
        .unwrap();
    kernel
        .open_scope("enhanced", ScopeLimits::default())
        .unwrap();
    let mut sources = ComponentBatch::new();
    expanded_source::register(&mut sources).unwrap();
    kernel.register_components(sources).unwrap();

    let compact = [
        ComponentSelection::configured(LOCAL_SOURCE, String::from("compact")),
        ComponentSelection::new(formatter::ID),
    ];
    let standard = [
        ComponentSelection::configured(expanded_source::ID, String::from("standard")),
        formatter_route(&kernel, expanded_source::NAME),
    ];
    let spare_selection =
        ComponentSelection::configured(expanded_source::ID, String::from("enhanced spare"));
    let enhanced = [
        ComponentSelection::configured(LOCAL_SOURCE, String::from("enhanced primary")),
        ComponentSelection::new(formatter::ID),
        spare_selection.clone(),
    ];
    for (scope, selection) in [
        ("compact", compact.as_slice()),
        ("standard", standard.as_slice()),
        ("enhanced", enhanced.as_slice()),
    ] {
        let prepared = kernel.prepare_configured(scope, selection).unwrap();
        assert_eq!(kernel.commit(prepared), Ok(1));
    }
    let compact_report = kernel.service::<Report>("compact").unwrap();
    let standard_report = kernel.service::<Report>("standard").unwrap();
    let enhanced_report = kernel.service::<Report>("enhanced").unwrap();
    let spare_source = kernel
        .service_named::<TextSource>("enhanced", expanded_source::NAME)
        .unwrap();
    assert_eq!(
        render(&enhanced_report).unwrap(),
        "Report: enhanced primary"
    );
    let (_, mut compact_events) = kernel.subscribe("compact");
    let (_, mut standard_events) = kernel.subscribe("standard");
    let (_, mut enhanced_events) = kernel.subscribe("enhanced");
    let mut check_other_products = || {
        for (scope, handle, cursor, expected) in [
            (
                "compact",
                &compact_report,
                &mut compact_events,
                "Report: compact",
            ),
            (
                "standard",
                &standard_report,
                &mut standard_events,
                "Report: standard",
            ),
        ] {
            assert_eq!(render(handle).unwrap(), expected);
            assert_eq!(kernel.status(scope).revision, 1);
            assert_eq!(
                kernel.poll_events(cursor),
                Ok(EventBatch::Events(Vec::new()))
            );
        }
        assert_eq!(kernel.scope_limits("compact"), Some(compact_limits));
        assert_eq!(
            kernel.scope_usage("compact").unwrap().component_instances,
            2
        );
    };
    check_other_products();

    let readiness = Arc::new(Mutex::new(Readiness::default()));
    let signal = readiness.clone();
    let mut extension = ComponentBatch::new();
    expanded_source::register_recovery(&mut extension, move || {
        let signal = signal.clone();
        Box::pin(poll_fn(move |context| {
            let mut signal = signal.lock().unwrap();
            if signal.ready {
                Poll::Ready(Ok(()))
            } else {
                signal.waker = Some(context.waker().clone());
                Poll::Pending
            }
        }))
    })
    .unwrap();
    kernel.register_components(extension).unwrap();
    let desired = [
        spare_selection,
        formatter_route(&kernel, expanded_source::RECOVERY_NAME),
        ComponentSelection::configured(
            expanded_source::RECOVERY_ID,
            String::from("enhanced recovered"),
        ),
    ];
    let available = [
        formatter::ID,
        expanded_source::ID,
        expanded_source::RECOVERY_ID,
    ];
    let scheduled = Arc::new(Scheduled::default());
    let waker = Waker::from(scheduled.clone());
    let mut context = Context::from_waker(&waker);
    let mut recovery =
        std::pin::pin!(kernel.reconcile_configured_async("enhanced", &desired, &available, None,));
    assert!(recovery.as_mut().poll(&mut context).is_pending());
    assert!(!scheduled.0.load(Ordering::Relaxed));
    assert_eq!(
        render(&enhanced_report),
        Err(CallError::Withdrawn(formatter::ID))
    );
    assert!(kernel.service::<Report>("enhanced").is_none());
    assert!(
        kernel
            .service_named::<TextSource>("enhanced", expanded_source::RECOVERY_NAME)
            .is_none()
    );
    assert_eq!(
        spare_source
            .call(|source, _| source.text().to_owned())
            .unwrap(),
        "enhanced spare"
    );
    assert_eq!(
        kernel.poll_events(&mut enhanced_events),
        Ok(EventBatch::Events(vec![CommitEvent {
            scope: "enhanced".into(),
            revision: 2,
            components: vec![expanded_source::ID],
            change: ScopeChange::Withdrawal(vec![LOCAL_SOURCE, formatter::ID]),
        }]))
    );
    check_other_products();

    let notify = {
        let mut readiness = readiness.lock().unwrap();
        readiness.ready = true;
        readiness.waker.take().unwrap()
    };
    notify.wake();
    assert!(scheduled.0.load(Ordering::Relaxed));
    let Poll::Ready(Ok(report)) = recovery.as_mut().poll(&mut context) else {
        panic!("the recovered product should publish after readiness");
    };
    assert!(report.suspended.is_empty());
    assert_eq!(report.revision, 3);
    assert_eq!(
        render(&kernel.service::<Report>("enhanced").unwrap()).unwrap(),
        "Report: enhanced recovered"
    );
    assert_eq!(
        spare_source
            .call(|source, _| source.text().to_owned())
            .unwrap(),
        "enhanced spare"
    );
    let registry = kernel.registry("enhanced").unwrap();
    assert_eq!(
        registry.dependency_target(formatter::ID, ServiceKey::named(TextSource::ID, "primary")),
        Some(ServiceKey::named(
            TextSource::ID,
            expanded_source::RECOVERY_NAME
        ))
    );
    assert!(matches!(
        kernel.poll_events(&mut enhanced_events),
        Ok(EventBatch::Events(events)) if matches!(events.as_slice(), [event]
            if event.revision == 3 && event.change == ScopeChange::Assembly)
    ));
    check_other_products();

    kernel.close_scope("enhanced");
    assert_eq!(
        kernel
            .collect_scope_retired("enhanced", Duration::ZERO)
            .unwrap()
            .pending,
        0
    );
    assert!(kernel.registry("enhanced").is_none());
    kernel
        .unregister_components(&[expanded_source::RECOVERY_ID])
        .unwrap();
    check_other_products();
}
