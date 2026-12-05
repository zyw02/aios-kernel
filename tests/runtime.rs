use std::future::{Future, pending, poll_fn};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, Weak, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use aios_kernel::{
    AssemblyError, AvailabilityError, CallContext, CallError, CapacityBlocker, CleanupFailure,
    CommitError, ComponentBatch, ComponentChange, ComponentSelection, ComponentState, EventBatch,
    EventError, EventWaitError, ExclusiveResourceConflict, Kernel, KernelBuilder, Manifest,
    OpenScopeError, PreparationCancellation, PrepareError, ReconcileError, RestartReason,
    RetirementWaitError, ScopeChange, ScopeClosure, ScopeLimits, ScopePhase, Service, ServiceId,
    ServiceKey, ServiceReference, StaleRegistry, Suspension, SuspensionReason, UnregisterError,
};

struct Store;
impl Service for Store {
    const ID: ServiceId = ServiceId {
        name: "test.store",
        major: 1,
    };
    type Api = String;
}

struct View;
impl Service for View {
    const ID: ServiceId = ServiceId {
        name: "test.view",
        major: 1,
    };
    type Api = usize;
}

struct Bridge;
impl Service for Bridge {
    const ID: ServiceId = ServiceId {
        name: "test.bridge",
        major: 1,
    };
    type Api = ();
}

struct Health;
impl Service for Health {
    const ID: ServiceId = ServiceId {
        name: "test.health",
        major: 1,
    };
    type Api = bool;
}

fn register_store(builder: &mut KernelBuilder, id: &'static str, value: &'static str) {
    builder
        .register(Manifest::new(id).provides::<Store>(1), move |ctx| {
            ctx.publish::<Store>(Box::new(value.to_owned()))
        })
        .unwrap();
}

#[test]
fn private_candidate_is_visible_only_after_commit_and_in_its_scope() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "store-a", "a");
    register_store(&mut builder, "store-b", "b");
    let kernel = builder.build();
    let prepared = kernel.prepare("scope-a", &["store-a"]).unwrap();
    assert!(kernel.service::<Store>("scope-a").is_none());
    assert_eq!(kernel.commit(prepared).unwrap(), 1);

    let prepared = kernel.prepare("scope-b", &["store-b"]).unwrap();
    assert_eq!(kernel.commit(prepared).unwrap(), 1);
    let read = |scope| {
        kernel
            .service::<Store>(scope)
            .unwrap()
            .call(|value, _| value.clone())
            .unwrap()
    };
    assert_eq!(read("scope-a"), "a");
    assert_eq!(read("scope-b"), "b");
}

#[test]
fn a_live_catalog_update_preserves_preparing_assemblies_and_registers_new_dependencies() {
    let timeout = Duration::from_secs(5);
    let (entered, waiting) = mpsc::channel();
    let (resume, finishing) = mpsc::channel();
    let finishing = Mutex::new(finishing);
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "base", "base");
    builder
        .register(Manifest::new("health").provides::<Health>(0), move |ctx| {
            entered.send(())?;
            finishing.lock().unwrap().recv_timeout(timeout)?;
            ctx.publish::<Health>(Box::new(true))
        })
        .unwrap();
    let kernel = builder.build();
    let initial = kernel
        .reconcile("scope", &["base"], &["base", "health"])
        .unwrap();
    assert_eq!(initial.revision, 1);
    let running = kernel.service::<Store>("scope").unwrap();
    let original_catalog = kernel.catalog();
    assert!(original_catalog.manifest("history").is_none());

    let mut added = ComponentBatch::new();
    added
        .register(
            Manifest::new("history").provides_named::<Store>("history", 1),
            |ctx| ctx.publish_named::<Store>("history", Box::new("saved".into())),
        )
        .unwrap();
    added
        .register_configured(
            Manifest::new("reader")
                .requires_named::<Store>("history", 1)
                .provides::<View>(0),
            |ctx, offset: &usize| {
                let saved =
                    ctx.with_dependency_named::<Store, _>("history", |value, _| value.len())?;
                ctx.publish::<View>(Box::new(saved + offset))
            },
        )
        .unwrap();

    std::thread::scope(|threads| {
        let preparing = threads.spawn(|| kernel.prepare("scope", &["base", "health"]));
        waiting.recv_timeout(timeout).unwrap();
        kernel.register_components(added).unwrap();
        assert!(original_catalog.manifest("history").is_none());
        assert!(original_catalog.manifest("reader").is_none());
        let current_catalog = kernel.catalog();
        assert!(current_catalog.manifest("history").is_some());
        assert!(current_catalog.manifest("reader").is_some());
        assert!(kernel.service::<Health>("scope").is_none());
        assert_eq!(kernel.status("scope").revision, 1);
        resume.send(()).unwrap();
        let candidate = preparing.join().unwrap().unwrap();
        assert_eq!(kernel.commit(candidate), Ok(2));
    });

    assert_eq!(kernel.configuration_type("reader"), Some("usize"));
    let inspection = kernel.registry("scope").unwrap();
    let desired = [
        ComponentSelection::new("base"),
        ComponentSelection::new("health"),
        ComponentSelection::new("history"),
        ComponentSelection::configured("reader", 10_usize),
    ];
    let suspended = kernel.reconcile_recorded_at(&inspection, &desired).unwrap();
    assert_eq!(suspended.revision, 2);
    assert_eq!(
        suspended.suspended,
        [
            Suspension {
                component: "history",
                reason: SuspensionReason::Unavailable
            },
            Suspension {
                component: "reader",
                reason: SuspensionReason::Unavailable
            },
        ]
    );

    let observation = kernel.begin_availability_observation(&inspection).unwrap();
    kernel
        .report_availability(observation, &["base", "health", "reader"])
        .unwrap();
    let waiting_for_history = kernel.reconcile_recorded_at(&inspection, &desired).unwrap();
    assert_eq!(waiting_for_history.revision, 2);
    assert_eq!(
        waiting_for_history.suspended[1].reason,
        SuspensionReason::WaitingFor("history")
    );

    let observation = kernel.begin_availability_observation(&inspection).unwrap();
    kernel
        .report_availability(observation, &["base", "health", "history", "reader"])
        .unwrap();
    let composed = kernel.reconcile_recorded_at(&inspection, &desired).unwrap();
    assert_eq!(composed.revision, 3);
    assert!(composed.suspended.is_empty());
    assert_eq!(running.call(|value, _| value.clone()), Ok("base".into()));
    assert_eq!(
        kernel
            .service::<View>("scope")
            .unwrap()
            .call(|value, _| *value),
        Ok(15)
    );
}

#[test]
fn failure_in_a_runtime_batch_keeps_every_declaration_out_of_the_catalog() {
    struct DifferentStore;
    impl Service for DifferentStore {
        const ID: ServiceId = Store::ID;
        type Api = bool;
    }

    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "base", "base");
    let kernel = builder.build();
    let before = kernel.catalog();
    let mut rejected = ComponentBatch::new();
    rejected
        .register(Manifest::new("a-optional"), |_| Ok(()))
        .unwrap();
    rejected
        .register(
            Manifest::new("z-incompatible").provides_named::<DifferentStore>("extra", 0),
            |ctx| ctx.publish_named::<DifferentStore>("extra", Box::new(true)),
        )
        .unwrap();
    assert_eq!(
        kernel.register_components(rejected),
        Err(AssemblyError::ServiceContractMismatch {
            service: Store::ID,
            registered_by: "base",
            component: "z-incompatible",
        })
    );
    assert!(Arc::ptr_eq(&before, &kernel.catalog()));
    assert_eq!(
        kernel.plan(&["a-optional"]).unwrap_err(),
        AssemblyError::UnknownComponent("a-optional".into())
    );
    let mut corrected = ComponentBatch::new();
    corrected
        .register(Manifest::new("a-optional"), |_| Ok(()))
        .unwrap();
    corrected
        .register(
            Manifest::new("z-incompatible").provides_named::<Store>("extra", 0),
            |ctx| ctx.publish_named::<Store>("extra", Box::new("compatible".into())),
        )
        .unwrap();
    kernel.register_components(corrected).unwrap();
    assert!(kernel.plan(&["a-optional", "z-incompatible"]).is_ok());
}

#[test]
fn unregister_requires_release_by_live_preparing_and_retiring_assemblies() {
    struct FactoryDrop(Arc<AtomicBool>);
    impl Drop for FactoryDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    let released = Arc::new(AtomicBool::new(false));
    let factory_drop = FactoryDrop(released.clone());
    let mut builder = KernelBuilder::new();
    builder
        .register(Manifest::new("driver").provides::<Store>(1), move |ctx| {
            assert!(!factory_drop.0.load(Ordering::Relaxed));
            ctx.publish::<Store>(Box::new("driver".into()))
        })
        .unwrap();
    for id in ["independent", "unused"] {
        builder.register(Manifest::new(id), |_| Ok(())).unwrap();
    }
    let kernel = builder.build();
    let original = kernel.catalog();
    let selected = ["unused", "driver"];
    let assert_busy = |scope: &str| {
        assert_eq!(
            kernel.unregister_components(&selected),
            Err(UnregisterError::InUse {
                scope: scope.into(),
                component: "driver",
            })
        );
        assert!(Arc::ptr_eq(&kernel.catalog(), &original));
        assert!(!released.load(Ordering::Relaxed));
    };

    let candidate = kernel.prepare("candidate", &["driver"]).unwrap();
    let concurrent_candidate = kernel.prepare("candidate", &["driver"]).unwrap();
    assert_busy("candidate");
    drop(candidate);
    assert_busy("candidate");
    drop(concurrent_candidate);
    assert_eq!(
        kernel.commit(kernel.prepare("live", &["driver"]).unwrap()),
        Ok(1)
    );
    assert_busy("live");

    let previous = kernel.service::<Store>("live").unwrap();
    let mut call = Box::pin(previous.call_async(|_, _| Box::pin(pending::<()>())));
    let mut context = Context::from_waker(Waker::noop());
    assert!(call.as_mut().poll(&mut context).is_pending());
    assert_eq!(kernel.commit(kernel.prepare("live", &[]).unwrap()), Ok(2));
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 1);
    assert_busy("live");
    drop(call);
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);

    let independent = kernel.prepare("other", &["independent"]).unwrap();
    kernel.unregister_components(&selected).unwrap();
    assert!(released.load(Ordering::Relaxed));
    let current = kernel.catalog();
    assert!(current.manifest("driver").is_none());
    assert!(current.manifest("unused").is_none());
    assert!(original.manifest("driver").is_some());
    assert_eq!(previous.call(|_, _| ()), Err(CallError::Retired));
    assert_eq!(kernel.commit(independent), Ok(1));
}

#[test]
fn registering_a_removed_component_requires_new_availability_evidence() {
    struct Incompatible;
    impl Service for Incompatible {
        const ID: ServiceId = Store::ID;
        type Api = bool;
    }

    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "plugin", "original");
    builder.register(Manifest::new("host"), |_| Ok(())).unwrap();
    let kernel = builder.build();
    let initial = kernel
        .reconcile("scope", &["host"], &["host", "plugin"])
        .unwrap();
    assert_eq!(initial.revision, 1);
    let inspection = kernel.registry("scope").unwrap();
    let obsolete = kernel.begin_availability_observation(&inspection).unwrap();
    kernel.unregister_components(&["plugin"]).unwrap();

    let mut incompatible = ComponentBatch::new();
    incompatible
        .register(Manifest::new("plugin").provides::<Incompatible>(1), |ctx| {
            ctx.publish::<Incompatible>(Box::new(true))
        })
        .unwrap();
    assert!(matches!(
        kernel.register_components(incompatible),
        Err(AssemblyError::ServiceContractMismatch {
            service: Store::ID,
            ..
        })
    ));

    let mut corrected = ComponentBatch::new();
    corrected
        .register(Manifest::new("plugin").provides::<Store>(1), |ctx| {
            ctx.publish::<Store>(Box::new("replacement".into()))
        })
        .unwrap();
    kernel.register_components(corrected).unwrap();
    let desired = ["host", "plugin"];
    assert_eq!(
        kernel.report_availability(obsolete, &desired),
        Err(AvailabilityError::StaleObservation)
    );
    assert!(matches!(
        kernel.prepare_at(&inspection, &desired),
        Err(PrepareError::Unavailable("plugin"))
    ));
    let current = kernel.begin_availability_observation(&inspection).unwrap();
    assert_eq!(
        kernel
            .report_availability(current, &desired)
            .unwrap()
            .revision,
        1
    );
    assert_eq!(
        kernel.commit(kernel.prepare_at(&inspection, &desired).unwrap()),
        Ok(2)
    );
    assert_eq!(
        kernel
            .service::<Store>("scope")
            .unwrap()
            .call(|value, _| value.clone()),
        Ok("replacement".into())
    );
}

#[test]
fn failed_candidate_disposes_owned_effects_and_preserves_active_assembly() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "live", "live");
    let provider_log = log.clone();
    builder
        .register(
            Manifest::new("candidate").provides::<Store>(1),
            move |ctx| {
                let log = provider_log.clone();
                ctx.defer(move |_| {
                    log.lock().unwrap().push("provider");
                    Ok(())
                });
                ctx.publish::<Store>(Box::new("candidate".into()))
            },
        )
        .unwrap();
    let consumer_log = log.clone();
    builder
        .register(Manifest::new("broken").requires::<Store>(1), move |ctx| {
            let log = consumer_log.clone();
            ctx.defer(move |ctx| {
                assert_eq!(
                    ctx.with_dependency::<Store, _>(|value, _| value.clone())?,
                    "candidate"
                );
                log.lock().unwrap().push("consumer");
                Ok(())
            });
            Err("startup failed".into())
        })
        .unwrap();
    let kernel = builder.build();
    kernel
        .commit(kernel.prepare("main", &["live"]).unwrap())
        .unwrap();
    let result = kernel.prepare("main", &["broken", "candidate"]);
    assert!(
        matches!(result, Err(PrepareError::Component { id: "broken", ref reason, ref cleanup }) if reason == "startup failed" && cleanup.is_empty())
    );
    assert_eq!(*log.lock().unwrap(), ["consumer", "provider"]);
    assert_eq!(kernel.status("main").revision, 1);
    assert_eq!(
        kernel
            .service::<Store>("main")
            .unwrap()
            .call(|value, _| value.clone())
            .unwrap(),
        "live"
    );
}

#[test]
fn stale_and_foreign_candidates_cannot_activate() {
    let kernel = KernelBuilder::new().build();
    let stale = kernel.prepare("scope", &[]).unwrap();
    let new = kernel.prepare("scope", &[]).unwrap();
    kernel.commit(new).unwrap();
    assert_eq!(
        kernel.commit(stale),
        Err(CommitError::Stale {
            expected: 0,
            current: 1
        })
    );

    let foreign = KernelBuilder::new().build();
    let candidate = kernel.prepare("scope", &[]).unwrap();
    assert_eq!(foreign.commit(candidate), Err(CommitError::ForeignKernel));
    assert_eq!(foreign.status("scope").revision, 0);
    assert_eq!(kernel.status("scope").revision, 1);
}

#[test]
fn old_handle_rejects_new_calls_and_inflight_dependencies_keep_their_original_view() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "old", "old");
    register_store(&mut builder, "new", "new");
    builder
        .register(
            Manifest::new("bridge")
                .requires::<Store>(1)
                .provides::<Bridge>(0),
            |ctx| ctx.publish::<Bridge>(Box::new(())),
        )
        .unwrap();
    builder
        .register(
            Manifest::new("view")
                .requires::<Bridge>(0)
                .provides::<View>(0),
            |ctx| ctx.publish::<View>(Box::new(17)),
        )
        .unwrap();
    let kernel = builder.build();
    kernel
        .commit(kernel.prepare("scope", &["old", "bridge", "view"]).unwrap())
        .unwrap();
    let old_handle = kernel.service::<View>("scope").unwrap();
    let inflight = kernel.service::<View>("scope").unwrap();
    let (entered, ready) = mpsc::channel();
    let (resume, wait) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        inflight
            .call(|_, ctx| {
                entered.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(2)).unwrap();
                ctx.with_dependency::<Bridge, _>(|_, ctx| {
                    ctx.with_dependency::<Store, _>(|value, _| value.clone())
                        .unwrap()
                })
                .unwrap()
            })
            .unwrap()
    });
    ready.recv_timeout(Duration::from_secs(2)).unwrap();
    kernel
        .commit(kernel.prepare("scope", &["new", "bridge", "view"]).unwrap())
        .unwrap();
    assert_eq!(old_handle.call(|value, _| *value), Err(CallError::Retired));
    let current = kernel.service::<View>("scope").unwrap();
    assert_eq!(
        current
            .call(|_, ctx| {
                ctx.with_dependency::<Bridge, _>(|_, ctx| {
                    ctx.with_dependency::<Store, _>(|value, _| value.clone())
                        .unwrap()
                })
                .unwrap()
            })
            .unwrap(),
        "new"
    );
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 1);
    resume.send(()).unwrap();
    assert_eq!(worker.join().unwrap(), "old");
    let report = kernel.collect_retired(Duration::ZERO);
    assert_eq!(report.pending, 0);
    assert_eq!(report.cleaned[0].revision, 1);
    assert!(report.cleaned[0].failures.is_empty());
}

#[test]
fn async_calls_keep_their_original_named_dependency_during_reconfiguration() {
    let mut builder = KernelBuilder::new();
    for (id, value) in [("old", "old"), ("new", "new")] {
        builder
            .register(
                Manifest::new(id).provides_named::<Store>("current", 1),
                move |ctx| ctx.publish_named::<Store>("current", Box::new(value.into())),
            )
            .unwrap();
    }
    builder
        .register(
            Manifest::new("view")
                .requires_named::<Store>("current", 1)
                .provides::<View>(0),
            |ctx| ctx.publish::<View>(Box::new(1)),
        )
        .unwrap();
    let kernel = builder.build();
    assert_eq!(
        kernel.commit(kernel.prepare("scope", &["old", "view"]).unwrap()),
        Ok(1)
    );
    let previous = kernel.service::<View>("scope").unwrap();
    let ready = Arc::new(AtomicBool::new(false));
    let resume = ready.clone();
    let call = previous.call_async(move |value, call| {
        Box::pin(async move {
            poll_fn(|_| {
                if resume.load(Ordering::Relaxed) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            assert_eq!(*value, 1);
            call.with_dependency_named_async::<Store, _>("current", |store, _| {
                Box::pin(async move { store.clone() })
            })
            .await
        })
    });
    fn assert_send<T: Send>(_: &T) {}
    assert_send(&call);
    let mut call = std::pin::pin!(call);
    let mut context = Context::from_waker(Waker::noop());
    assert!(call.as_mut().poll(&mut context).is_pending());

    assert_eq!(
        kernel.commit(kernel.prepare("scope", &["new", "view"]).unwrap()),
        Ok(2)
    );
    let report = kernel.collect_retired(Duration::ZERO);
    assert_eq!(report.pending_retirements[0].active_calls, 1);
    assert_eq!(previous.call(|_, _| ()), Err(CallError::Retired));
    let current = kernel.service_named::<Store>("scope", "current").unwrap();
    assert_eq!(current.call(|store, _| store.clone()), Ok("new".into()));

    ready.store(true, Ordering::Relaxed);
    assert_eq!(
        call.as_mut().poll(&mut context),
        Poll::Ready(Ok(Ok("old".into())))
    );
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);
}

#[test]
fn swapping_dependency_routes_rebuilds_consumers_and_preserves_admitted_views() {
    let mut builder = KernelBuilder::new();
    for (name, value) in [("short", "s"), ("long", "long")] {
        builder
            .register(
                Manifest::new(name).provides_named::<Store>(name, 1),
                move |ctx| ctx.publish_named::<Store>(name, Box::new(value.into())),
            )
            .unwrap();
    }
    let cleaned = Arc::new(AtomicUsize::new(0));
    let cleanup_value = cleaned.clone();
    builder
        .register(
            Manifest::new("view")
                .requires_named::<Store>("first", 1)
                .requires_named::<Store>("second", 1)
                .provides::<View>(0),
            move |ctx| {
                let first = ctx.with_dependency_named::<Store, _>("first", |s, _| s.len())?;
                let second = ctx.with_dependency_named::<Store, _>("second", |s, _| s.len())?;
                let cleaned = cleanup_value.clone();
                ctx.defer(move |call| {
                    let first = call.with_dependency_named::<Store, _>("first", |s, _| s.len())?;
                    cleaned.store(first, Ordering::Relaxed);
                    Ok(())
                });
                ctx.publish::<View>(Box::new(first * 10 + second))
            },
        )
        .unwrap();
    let kernel = builder.build();
    let selection = |first, second| {
        [
            ComponentSelection::new("short"),
            ComponentSelection::new("long"),
            ComponentSelection::new("view")
                .bind_dependency::<Store>(Some("first"), Some(first))
                .bind_dependency::<Store>(Some("second"), Some(second)),
        ]
    };
    let initial = selection("short", "long");
    let first = ServiceKey::named(Store::ID, "first");
    let short = ServiceKey::named(Store::ID, "short");
    let long = ServiceKey::named(Store::ID, "long");
    assert_eq!(
        kernel
            .plan_configured(&initial)
            .unwrap()
            .dependency_target("view", first),
        Some(short)
    );
    assert_eq!(
        kernel.commit(kernel.prepare_configured("scope", &initial).unwrap()),
        Ok(1)
    );
    let snapshot = kernel.registry("scope").unwrap();
    let short_handle = kernel.service_named::<Store>("scope", "short").unwrap();
    let previous = kernel.service::<View>("scope").unwrap();
    assert_eq!(previous.call(|value, _| *value), Ok(14));
    let ready = Arc::new(AtomicBool::new(false));
    let resume = ready.clone();
    let mut call = std::pin::pin!(previous.call_async(move |_, call| {
        Box::pin(async move {
            poll_fn(|_| {
                if resume.load(Ordering::Relaxed) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            call.with_dependency_named_async::<Store, _>("first", |store, _| {
                Box::pin(async move { store.clone() })
            })
            .await
        })
    }));
    let mut context = Context::from_waker(Waker::noop());
    assert!(call.as_mut().poll(&mut context).is_pending());

    let swapped = selection("long", "short");
    let report = kernel.reconcile_recorded_at(&snapshot, &swapped).unwrap();
    assert_eq!(report.revision, 2);
    let current = kernel.registry("scope").unwrap();
    assert_eq!(snapshot.dependency_target("view", first), Some(short));
    assert_eq!(current.dependency_target("view", first), Some(long));
    assert_eq!(short_handle.call(|s, _| s.clone()), Ok("s".into()));
    assert_eq!(previous.call(|_, _| ()), Err(CallError::Retired));
    let view = kernel.service::<View>("scope").unwrap();
    assert_eq!(view.call(|value, _| *value), Ok(41));
    assert_eq!(
        view.call(|_, ctx| ctx.with_dependency_named::<Store, _>("long", |_, _| ())),
        Ok(Err(CallError::NamedService {
            name: "long",
            error: Box::new(CallError::UndeclaredDependency {
                component: "view",
                service: Store::ID,
            }),
        }))
    );
    assert_eq!(
        kernel
            .reconcile_recorded_at(&current, &swapped)
            .unwrap()
            .revision,
        2
    );

    ready.store(true, Ordering::Relaxed);
    assert_eq!(
        call.as_mut().poll(&mut context),
        Poll::Ready(Ok(Ok("s".into())))
    );
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);
    assert_eq!(cleaned.load(Ordering::Relaxed), 1);
}

#[test]
fn a_group_reorders_independently_of_its_providers_and_pins_admitted_order() {
    let mut builder = KernelBuilder::new();
    for (name, value) in [("short", "s"), ("long", "long")] {
        builder
            .register(
                Manifest::new(name).provides_named::<Store>(name, 1),
                move |ctx| ctx.publish_named::<Store>(name, Box::new(value.into())),
            )
            .unwrap();
    }
    register_store(&mut builder, "unselected-member", "default");
    builder
        .register(
            Manifest::new("view")
                .uses_group::<Store>("steps", 1)
                .provides::<View>(0),
            |ctx| {
                let size = ctx
                    .dependency_group::<Store>("steps")?
                    .try_fold(0, |number, member| {
                        member.call(|store, _| number * 10 + store.len())
                    })?;
                ctx.publish::<View>(Box::new(size))
            },
        )
        .unwrap();
    let kernel = builder.build();
    let selection = |members: &[Option<&'static str>]| {
        [
            ComponentSelection::new("short"),
            ComponentSelection::new("long"),
            ComponentSelection::new("unselected-member"),
            ComponentSelection::new("view").bind_group::<Store>("steps", members),
        ]
    };
    let original = selection(&[Some("short"), Some("long")]);
    let reversed = selection(&[Some("long"), Some("short")]);
    let group = ServiceKey::named(Store::ID, "steps");
    let short = ServiceKey::named(Store::ID, "short");
    let long = ServiceKey::named(Store::ID, "long");
    assert_eq!(
        kernel
            .plan_configured(&original)
            .unwrap()
            .group_targets("view", group),
        Some([short, long].as_slice())
    );
    assert_eq!(
        kernel.commit(kernel.prepare_configured("scope", &original).unwrap()),
        Ok(1)
    );
    let previous = kernel.registry("scope").unwrap();
    let short_service = kernel.service_named::<Store>("scope", "short").unwrap();
    let old = kernel.service::<View>("scope").unwrap();
    assert_eq!(old.call(|start, _| *start), Ok(14));

    let resume = Arc::new(AtomicBool::new(false));
    let ready = resume.clone();
    let mut call = std::pin::pin!(old.call_async(move |_, ctx| {
        Box::pin(async move {
            let members = ctx.dependency_group::<Store>("steps")?;
            poll_fn(|_| {
                if ready.load(Ordering::Relaxed) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            let mut observed = Vec::new();
            for member in members {
                observed.push(
                    member
                        .call_async(|store, _| Box::pin(async move { store.clone() }))
                        .await?,
                );
            }
            Ok::<_, CallError>(observed)
        })
    }));
    let mut context = Context::from_waker(Waker::noop());
    assert!(call.as_mut().poll(&mut context).is_pending());
    assert_eq!(
        kernel
            .reconcile_recorded_at(&previous, &reversed)
            .unwrap()
            .revision,
        2
    );
    let current = kernel.registry("scope").unwrap();
    assert_eq!(
        previous.group_targets("view", group),
        Some([short, long].as_slice())
    );
    assert_eq!(
        current.group_targets("view", group),
        Some([long, short].as_slice())
    );
    assert_eq!(short_service.call(|store, _| store.clone()), Ok("s".into()));
    assert_eq!(old.call(|_, _| ()), Err(CallError::Retired));
    let view = kernel.service::<View>("scope").unwrap();
    assert_eq!(view.call(|start, _| *start), Ok(41));
    assert_eq!(
        view.call(|_, ctx| ctx.with_dependency_named::<Store, _>("short", |_, _| ())),
        Ok(Err(CallError::NamedService {
            name: "short",
            error: Box::new(CallError::UndeclaredDependency {
                component: "view",
                service: Store::ID,
            }),
        }))
    );
    resume.store(true, Ordering::Relaxed);
    assert_eq!(
        call.as_mut().poll(&mut context),
        Poll::Ready(Ok(Ok(vec!["s".into(), "long".into()])))
    );
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);

    let lost = kernel.begin_availability_observation(&current).unwrap();
    let remaining = ["short", "view", "unselected-member"];
    let status = kernel.report_availability(lost, &remaining).unwrap();
    assert_eq!(status.components, ["short", "unselected-member"]);
    assert_eq!(view.call(|_, _| ()), Err(CallError::Withdrawn("view")));
    let degraded = kernel.registry("scope").unwrap();
    assert_eq!(
        kernel
            .reconcile_recorded_at(&degraded, &reversed)
            .unwrap()
            .suspended,
        [
            Suspension {
                component: "long",
                reason: SuspensionReason::Unavailable
            },
            Suspension {
                component: "view",
                reason: SuspensionReason::WaitingFor("long")
            },
        ]
    );
}

#[test]
fn group_plans_validate_members_and_allow_an_explicitly_empty_collection() {
    let mut builder = KernelBuilder::new();
    builder
        .register(
            Manifest::new("legacy").provides_named::<Store>("legacy", 0),
            |ctx| ctx.publish_named::<Store>("legacy", Box::new("legacy".into())),
        )
        .unwrap();
    register_store(&mut builder, "store", "current");
    builder
        .register(
            Manifest::new("consumer").uses_group::<Store>("steps", 1),
            |ctx| {
                assert_eq!(ctx.dependency_group::<Store>("steps")?.len(), 0);
                Ok(())
            },
        )
        .unwrap();
    let kernel = builder.build();
    let mut selected = [
        ComponentSelection::new("legacy"),
        ComponentSelection::new("consumer"),
        ComponentSelection::new("store"),
    ];
    let group = ServiceKey::named(Store::ID, "steps");
    assert_eq!(
        kernel
            .plan_configured(&selected)
            .unwrap()
            .group_targets("consumer", group),
        Some([].as_slice())
    );
    selected[1] = ComponentSelection::new("consumer").bind_group::<Store>("steps", &[]);
    assert_eq!(
        kernel.commit(kernel.prepare_configured("scope", &selected).unwrap()),
        Ok(1)
    );

    selected[1] = ComponentSelection::new("consumer").bind_group::<Store>("steps", &[None, None]);
    assert!(matches!(
        kernel.plan_configured(&selected),
        Err(PrepareError::Plan(AssemblyError::DuplicateGroupMember {
            component: "consumer", member, ..
        })) if member == ServiceKey::unnamed(Store::ID)
    ));
    selected[1] =
        ComponentSelection::new("consumer").bind_group::<Store>("steps", &[None, Some("legacy")]);
    assert!(matches!(
        kernel.plan_configured(&selected),
        Err(PrepareError::Plan(AssemblyError::NamedService { name: "legacy", error }))
        if matches!(*error, AssemblyError::VersionMismatch { provider: "legacy", .. })
    ));
    selected[1] =
        ComponentSelection::new("consumer").bind_group::<Store>("steps", &[Some("absent")]);
    assert!(matches!(
        kernel.plan_configured(&selected),
        Err(PrepareError::Plan(AssemblyError::NamedService { name: "absent", error }))
        if matches!(*error, AssemblyError::MissingService { component: "consumer", .. })
    ));
    selected[1] = ComponentSelection::new("consumer").bind_dependency::<Store>(Some("steps"), None);
    assert!(matches!(
        kernel.plan_configured(&selected),
        Err(PrepareError::Plan(AssemblyError::DependencyKindConflict { component: "consumer", key }))
        if key == group
    ));
}

#[test]
fn runtime_configured_names_produce_the_same_bindings_as_typed_selections() {
    let mut builder = KernelBuilder::new();
    for (name, value) in [("short", "s"), ("long", "long")] {
        builder
            .register(
                Manifest::new(name).provides_named::<Store>(name, 1),
                move |ctx| ctx.publish_named::<Store>(name, Box::new(value.into())),
            )
            .unwrap();
    }
    builder
        .register(
            Manifest::new("view")
                .requires_named::<Store>("source", 1)
                .uses_group::<Store>("steps", 1)
                .provides::<View>(0),
            |ctx| {
                let source =
                    ctx.with_dependency_named::<Store, _>("source", |store, _| store.len())?;
                let total = ctx
                    .dependency_group::<Store>("steps")?
                    .try_fold(source, |total, member| {
                        member.call(|store, _| total * 10 + store.len())
                    })?;
                ctx.publish::<View>(Box::new(total))
            },
        )
        .unwrap();
    let kernel = builder.build();
    let by_name = {
        let catalog = kernel.catalog();
        let interface = String::from("test.store");
        let source = String::from("source");
        let steps = String::from("steps");
        let short = String::from("short");
        let long = String::from("long");
        let reference = |name| ServiceReference {
            interface: &interface,
            major: 1,
            name: Some(name),
        };
        [
            ComponentSelection::new("short"),
            ComponentSelection::new("long"),
            ComponentSelection::new("view")
                .bind_dependency_by_name(&catalog, reference(&source), Some(&long))
                .unwrap()
                .bind_group_by_name(&catalog, reference(&steps), &[Some(&short), Some(&long)])
                .unwrap(),
        ]
    };
    let typed = [
        ComponentSelection::new("short"),
        ComponentSelection::new("long"),
        ComponentSelection::new("view")
            .bind_dependency::<Store>(Some("source"), Some("long"))
            .bind_group::<Store>("steps", &[Some("short"), Some("long")]),
    ];
    assert_eq!(
        kernel.plan_configured(&by_name).unwrap(),
        kernel.plan_configured(&typed).unwrap()
    );
    assert_eq!(
        kernel.commit(kernel.prepare_configured("scope", &by_name).unwrap()),
        Ok(1)
    );
    let observed = kernel.registry("scope").unwrap();
    assert_eq!(
        kernel
            .reconcile_recorded_at(&observed, &typed)
            .unwrap()
            .revision,
        1
    );
    let view = kernel.service::<View>("scope").unwrap();
    assert_eq!(view.call(|value, _| *value), Ok(414));
}

#[test]
fn optional_dependency_routes_keep_their_targets_after_provider_loss() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "default", "default");
    builder
        .register(
            Manifest::new("optional").provides_named::<Store>("history", 2),
            |ctx| ctx.publish_named::<Store>("history", Box::new("history".into())),
        )
        .unwrap();
    builder
        .register(
            Manifest::new("view")
                .uses_optional::<Store>(2)
                .provides::<View>(0),
            |ctx| ctx.publish::<View>(Box::new(0)),
        )
        .unwrap();
    let kernel = builder.build();
    let reference = ServiceReference {
        interface: Store::ID.name,
        major: Store::ID.major,
        name: None,
    };
    let mut choices = [
        ComponentSelection::new("default"),
        ComponentSelection::new("optional"),
        ComponentSelection::new("view")
            .bind_dependency_by_name(&kernel.catalog(), reference, Some("history"))
            .unwrap(),
    ];
    let mut invalid = choices.clone();
    invalid[2] = invalid[2]
        .clone()
        .bind_dependency::<Store>(Some("unknown"), None);
    assert!(matches!(
        kernel.plan_configured(&invalid),
        Err(PrepareError::Plan(
            AssemblyError::UndeclaredDependencyRoute {
                component: "view",
                key: ServiceKey {
                    name: Some("unknown"),
                    ..
                },
            }
        ))
    ));
    invalid[2] = choices[2].clone().bind_dependency::<Store>(None, None);
    assert!(matches!(
        kernel.plan_configured(&invalid),
        Err(PrepareError::Plan(AssemblyError::VersionMismatch {
            component: "view",
            provider: "default",
            required_minor: 2,
            offered_minor: 1,
            ..
        }))
    ));
    assert_eq!(
        kernel.commit(kernel.prepare_configured("scope", &choices).unwrap()),
        Ok(1)
    );
    let read = || {
        kernel
            .service::<View>("scope")
            .unwrap()
            .call(|_, call| call.with_dependency::<Store, _>(|store, _| store.clone()))
            .unwrap()
    };
    assert_eq!(read(), Ok("history".into()));
    let initial = kernel.registry("scope").unwrap();
    let lost = kernel.begin_availability_observation(&initial).unwrap();
    kernel
        .report_availability(lost, &["default", "view"])
        .unwrap();
    assert_eq!(read(), Err(CallError::Withdrawn("optional")));
    let observed = kernel.registry("scope").unwrap();
    let report = kernel.reconcile_recorded_at(&observed, &choices).unwrap();
    assert_eq!(report.revision, 3);
    let current = kernel.registry("scope").unwrap();
    assert_eq!(
        current.dependency_target("view", ServiceKey::unnamed(Store::ID)),
        Some(ServiceKey::named(Store::ID, "history"))
    );
    assert_eq!(read(), Err(CallError::Unavailable(Store::ID)));
    assert!(kernel.service::<Store>("scope").is_some());

    choices.swap(1, 2);
    let without_provider = &choices[..2];
    assert_eq!(
        kernel
            .reconcile_recorded_at(&current, without_provider)
            .unwrap()
            .revision,
        3
    );
}

#[test]
fn dropping_an_async_call_unpins_the_retiring_instance_after_dropping_its_future() {
    struct Guard {
        released: Arc<AtomicBool>,
        entered: mpsc::Sender<()>,
        resume: mpsc::Receiver<()>,
    }
    impl Drop for Guard {
        fn drop(&mut self) {
            self.entered.send(()).unwrap();
            self.resume.recv_timeout(Duration::from_secs(5)).unwrap();
            self.released.store(true, Ordering::Relaxed);
        }
    }

    let released = Arc::new(AtomicBool::new(false));
    let observed = released.clone();
    let mut builder = KernelBuilder::new();
    builder
        .register(Manifest::new("store").provides::<Store>(1), move |ctx| {
            let observed = observed.clone();
            ctx.defer(move |_| {
                assert!(observed.load(Ordering::Relaxed));
                Ok(())
            });
            ctx.publish::<Store>(Box::new("store".into()))
        })
        .unwrap();
    let kernel = builder.build();
    assert_eq!(
        kernel.commit(kernel.prepare("scope", &["store"]).unwrap()),
        Ok(1)
    );
    let handle = kernel.service::<Store>("scope").unwrap();
    let mut waiting =
        Box::pin(handle.call_async(|_, _| Box::pin(async { panic!("a retired call ran") })));
    let (entered, dropping) = mpsc::channel();
    let (resume, can_finish) = mpsc::channel();
    let mut admitted = Box::pin(handle.call_async(move |_, _| {
        Box::pin(async move {
            let _guard = Guard {
                released,
                entered,
                resume: can_finish,
            };
            pending::<()>().await;
        })
    }));
    let mut context = Context::from_waker(Waker::noop());
    assert!(admitted.as_mut().poll(&mut context).is_pending());
    kernel.close_scope("scope");
    assert_eq!(
        waiting.as_mut().poll(&mut context),
        Poll::Ready(Err(CallError::Retired))
    );
    std::thread::scope(|threads| {
        let cancelling = threads.spawn(move || drop(admitted));
        dropping.recv_timeout(Duration::from_secs(5)).unwrap();
        let report = kernel.collect_retired(Duration::ZERO);
        assert_eq!(report.pending_retirements[0].active_calls, 1);
        assert!(report.cleaned.is_empty());
        resume.send(()).unwrap();
        cancelling.join().unwrap();
    });
    let report = kernel.collect_retired(Duration::ZERO);
    assert_eq!(report.pending, 0);
    assert_eq!(report.closed_scopes[0].scope, "scope");
    assert!(report.cleaned[0].failures.is_empty());
}

#[test]
fn async_calls_cannot_enter_a_dependency_after_its_fault_is_reported() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "store", "data");
    builder
        .register(
            Manifest::new("view")
                .requires::<Store>(1)
                .provides::<View>(0),
            |ctx| ctx.publish::<View>(Box::new(1)),
        )
        .unwrap();
    let kernel = builder.build();
    let desired = ["store", "view"];
    assert_eq!(
        kernel.commit(kernel.prepare("scope", &desired).unwrap()),
        Ok(1)
    );
    let snapshot = kernel.registry("scope").unwrap();
    let handle = kernel.service::<View>("scope").unwrap();
    let ready = Arc::new(AtomicBool::new(false));
    let resume = ready.clone();
    let mut call = std::pin::pin!(handle.call_async(move |_, call| {
        Box::pin(async move {
            poll_fn(|_| {
                if resume.load(Ordering::Relaxed) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            call.with_dependency_async::<Store, _>(|_, _| {
                Box::pin(async { panic!("entered a withdrawn dependency") })
            })
            .await
        })
    }));
    let mut context = Context::from_waker(Waker::noop());
    assert!(call.as_mut().poll(&mut context).is_pending());
    let report = kernel.begin_availability_observation(&snapshot).unwrap();
    let status = kernel.report_availability(report, &[]).unwrap();
    assert!(status.components.is_empty());
    ready.store(true, Ordering::Relaxed);
    assert_eq!(
        call.as_mut().poll(&mut context),
        Poll::Ready(Ok(Err(CallError::Withdrawn("store"))))
    );
}

#[test]
fn scope_call_limit_counts_async_calls_through_retirement() {
    let mut builder = KernelBuilder::new();
    builder.scope_call_limit(NonZeroUsize::MIN);
    register_store(&mut builder, "old", "old");
    register_store(&mut builder, "new", "new");
    builder
        .register(
            Manifest::new("view")
                .requires::<Store>(1)
                .provides::<View>(0),
            |ctx| ctx.publish::<View>(Box::new(1)),
        )
        .unwrap();
    let kernel = builder.build();
    assert_eq!(
        kernel.commit(kernel.prepare("scope", &["old"]).unwrap()),
        Ok(1)
    );
    assert_eq!(
        kernel.commit(kernel.prepare("other", &["old"]).unwrap()),
        Ok(1)
    );
    let old = kernel.service::<Store>("scope").unwrap();
    let other = kernel.service::<Store>("other").unwrap();
    let mut call = Box::pin(old.call_async(|_, _| Box::pin(pending::<()>())));
    let mut context = Context::from_waker(Waker::noop());
    assert!(call.as_mut().poll(&mut context).is_pending());
    assert_eq!(old.call(|_, _| ()), Err(CallError::ScopeCallLimit(1)));
    assert_eq!(other.call(|_, _| ()), Ok(()));

    assert_eq!(
        kernel.commit(kernel.prepare("scope", &["new", "view"]).unwrap()),
        Ok(2)
    );
    let current = kernel.service::<View>("scope").unwrap();
    let mut rejected = Box::pin(current.call_async(|_, _| Box::pin(async {})));
    assert_eq!(
        rejected.as_mut().poll(&mut context),
        Poll::Ready(Err(CallError::ScopeCallLimit(1)))
    );
    assert_eq!(old.call(|_, _| ()), Err(CallError::Retired));
    assert_eq!(other.call(|_, _| ()), Ok(()));

    drop(call);
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);
    assert_eq!(
        current.call(|_, ctx| ctx.with_dependency::<Store, _>(|value, _| value.clone())),
        Ok(Ok("new".into()))
    );
}

#[test]
fn kernel_call_limit_rolls_back_rejected_and_unwound_admissions() {
    let mut builder = KernelBuilder::new();
    builder.scope_call_limit(NonZeroUsize::MIN);
    builder.kernel_call_limit(NonZeroUsize::MIN);
    register_store(&mut builder, "store", "data");
    let kernel = builder.build();
    for scope in ["first", "second"] {
        assert_eq!(
            kernel.commit(kernel.prepare(scope, &["store"]).unwrap()),
            Ok(1)
        );
    }
    let first = kernel.service::<Store>("first").unwrap();
    let second = kernel.service::<Store>("second").unwrap();
    assert_eq!(
        first.call(|_, _| second.call(|_, _| ())),
        Ok(Err(CallError::KernelCallLimit(1)))
    );
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = second.call::<()>(|_, _| panic!("component panic"));
    }));
    assert!(failed.is_err());
    assert_eq!(first.call(|_, _| ()), Ok(()));
    assert_eq!(second.call(|_, _| ()), Ok(()));
}

#[test]
fn component_cannot_fetch_an_undeclared_dependency() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "store", "value");
    builder
        .register(Manifest::new("view").provides::<View>(0), |ctx| {
            ctx.publish::<View>(Box::new(17))
        })
        .unwrap();
    let kernel = builder.build();
    kernel
        .commit(kernel.prepare("scope", &["store", "view"]).unwrap())
        .unwrap();
    assert_eq!(
        kernel
            .service::<View>("scope")
            .unwrap()
            .call(|_, ctx| { ctx.with_dependency::<Store, _>(|value, _| value.clone()) })
            .unwrap(),
        Err(CallError::UndeclaredDependency {
            component: "view",
            service: Store::ID
        })
    );
}

#[test]
fn named_services_share_an_interface_and_switch_independent_bindings() {
    let mut builder = KernelBuilder::new();
    for (id, text) in [("active-old", "old"), ("active-new", "replacement")] {
        builder
            .register(
                Manifest::new(id).provides_named::<Store>("active", 1),
                move |ctx| ctx.publish_named::<Store>("active", Box::new(text.into())),
            )
            .unwrap();
    }
    builder
        .register(
            Manifest::new("archive")
                .provides::<Store>(1)
                .provides_named::<Store>("archive", 1)
                .provides_named::<Store>("private", 1),
            |ctx| {
                ctx.publish::<Store>(Box::new("default".into()))?;
                ctx.publish_named::<Store>("private", Box::new("private".into()))?;
                ctx.publish_named::<Store>("archive", Box::new("saved".into()))
            },
        )
        .unwrap();
    builder
        .register(
            Manifest::new("view")
                .requires_named::<Store>("active", 1)
                .requires_named::<Store>("archive", 1)
                .provides::<View>(0),
            |ctx| {
                let current =
                    ctx.with_dependency_named::<Store, _>("active", |value, _| value.len())?;
                let saved =
                    ctx.with_dependency_named::<Store, _>("archive", |value, _| value.len())?;
                ctx.publish::<View>(Box::new(current + saved))
            },
        )
        .unwrap();
    let kernel = builder.build();
    let publish = |active| {
        let selection = [active, "archive", "view"];
        kernel
            .commit(kernel.prepare("scope", &selection).unwrap())
            .unwrap()
    };
    assert_eq!(publish("active-old"), 1);
    let snapshot = kernel.registry("scope").unwrap();
    let old = kernel
        .service_named_at::<Store>(&snapshot, "active")
        .unwrap()
        .unwrap();
    let archive = kernel.service_named::<Store>("scope", "archive").unwrap();
    let default = kernel.service::<Store>("scope").unwrap();
    let view = kernel.service::<View>("scope").unwrap();
    assert!(kernel.service_named::<Store>("scope", "absent").is_none());
    assert_eq!(
        snapshot
            .services
            .iter()
            .find(|entry| entry.binding.name == Some("active"))
            .unwrap()
            .binding
            .provider,
        "active-old"
    );
    assert_eq!(old.call(|value, _| value.clone()), Ok("old".into()));
    assert_eq!(archive.call(|value, _| value.clone()), Ok("saved".into()));
    assert_eq!(default.call(|value, _| value.clone()), Ok("default".into()));
    let total = view
        .call(|value, ctx| {
            assert!(matches!(
                ctx.with_dependency_named::<Store, _>("private", |_, _| ()),
                Err(CallError::NamedService { name: "private", error })
                    if matches!(*error, CallError::UndeclaredDependency { component: "view", service: Store::ID })
            ));
            assert_eq!(
                ctx.with_dependency::<Store, _>(|_, _| ()),
                Err(CallError::UndeclaredDependency { component: "view", service: Store::ID })
            );
            *value
        })
        .unwrap();
    assert_eq!(total, 8);

    assert_eq!(publish("active-new"), 2);
    assert!(matches!(
        kernel.service_named_at::<Store>(&snapshot, "active"),
        Err(StaleRegistry)
    ));
    assert_eq!(old.call(|_, _| ()), Err(CallError::Retired));
    assert_eq!(view.call(|_, _| ()), Err(CallError::Retired));
    assert_eq!(archive.call(|value, _| value.clone()), Ok("saved".into()));
    assert_eq!(default.call(|value, _| value.clone()), Ok("default".into()));
    assert_eq!(
        kernel
            .service::<View>("scope")
            .unwrap()
            .call(|value, _| *value),
        Ok(16)
    );
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);
}

#[test]
fn a_factory_must_publish_the_exact_named_address_it_declared() {
    let mut builder = KernelBuilder::new();
    builder
        .register(
            Manifest::new("archive").provides_named::<Store>("archive", 0),
            |ctx| ctx.publish::<Store>(Box::new("unnamed".into())),
        )
        .unwrap();
    let kernel = builder.build();
    assert!(matches!(
        kernel.prepare("scope", &["archive"]),
        Err(PrepareError::Component { id: "archive", reason, .. })
            if reason.contains("did not declare export")
    ));
    assert!(kernel.service::<Store>("scope").is_none());
    assert!(kernel.service_named::<Store>("scope", "archive").is_none());
}

#[test]
fn cleanup_failure_does_not_skip_remaining_callbacks() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let mut builder = KernelBuilder::new();
    let observed = log.clone();
    builder
        .register(Manifest::new("effects"), move |ctx| {
            let log = observed.clone();
            ctx.defer(move |_| {
                log.lock().unwrap().push("first");
                Ok(())
            });
            ctx.defer(|_| Err("cleanup failed".into()));
            Ok(())
        })
        .unwrap();
    let kernel = builder.build();
    kernel
        .commit(kernel.prepare("scope", &["effects"]).unwrap())
        .unwrap();
    kernel
        .commit(kernel.prepare("scope", &[]).unwrap())
        .unwrap();
    let report = kernel.collect_retired(Duration::ZERO);
    assert_eq!(report.pending, 0);
    assert_eq!(report.cleaned[0].failures[0].reason, "cleanup failed");
    assert_eq!(*log.lock().unwrap(), ["first"]);
}

#[test]
fn availability_changes_suspend_and_restore_transitive_dependents() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "store", "data");
    builder
        .register(
            Manifest::new("view")
                .requires::<Store>(1)
                .requires::<Health>(0)
                .provides::<View>(0),
            |ctx| ctx.publish::<View>(Box::new(17)),
        )
        .unwrap();
    builder
        .register(Manifest::new("consumer").requires::<View>(0), |_| Ok(()))
        .unwrap();
    builder
        .register(Manifest::new("independent").provides::<Health>(0), |ctx| {
            ctx.publish::<Health>(Box::new(true))
        })
        .unwrap();
    let kernel = builder.build();
    let configured = ["consumer", "independent", "view", "store"];

    kernel.reconcile("scope", &configured, &configured).unwrap();
    let stale_view = kernel.service::<View>("scope").unwrap();
    let report = kernel
        .reconcile("scope", &configured, &["consumer", "independent", "view"])
        .unwrap();
    assert_eq!(report.revision, 3);
    assert_eq!(
        report.suspended,
        [
            Suspension {
                component: "store",
                reason: SuspensionReason::Unavailable
            },
            Suspension {
                component: "view",
                reason: SuspensionReason::WaitingFor("store")
            },
            Suspension {
                component: "consumer",
                reason: SuspensionReason::WaitingFor("view")
            },
        ]
    );
    assert_eq!(kernel.status("scope").components, ["independent"]);
    let registry = kernel.registry("scope").unwrap();
    assert_eq!(registry.revision(), 3);
    assert_eq!(registry.services.len(), 1);
    assert_eq!(registry.services[0].binding.service, Health::ID);
    assert!(registry.services[0].binding.consumers.is_empty());
    assert_eq!(registry.components[0].activation_revision, 1);
    assert_eq!(stale_view.call(|value, _| *value), Err(CallError::Retired));

    let unchanged = kernel
        .reconcile("scope", &configured, &["consumer", "independent", "view"])
        .unwrap();
    assert_eq!(unchanged.revision, 3);
    let restored = kernel.reconcile("scope", &configured, &configured).unwrap();
    assert_eq!(restored.revision, 4);
    assert!(restored.suspended.is_empty());
    assert_eq!(
        kernel
            .service::<View>("scope")
            .unwrap()
            .call(|value, _| *value),
        Ok(17)
    );
}

#[test]
fn losing_an_optional_provider_preserves_admission_and_rebuilds_changed_bindings() {
    let mut builder = KernelBuilder::new();
    builder
        .register(
            Manifest::new("store")
                .provides::<Store>(1)
                .provides_named::<Store>("history", 1),
            |ctx| {
                ctx.publish::<Store>(Box::new("content".into()))?;
                ctx.publish_named::<Store>("history", Box::new("historical".into()))
            },
        )
        .unwrap();
    builder
        .register(
            Manifest::new("view")
                .uses_optional::<Store>(1)
                .provides::<View>(0),
            |ctx| {
                let size = match ctx.with_dependency::<Store, _>(|value, _| value.len()) {
                    Ok(size) => size,
                    Err(CallError::Unavailable(Store::ID)) => 0,
                    Err(error) => return Err(error.into()),
                };
                ctx.publish::<View>(Box::new(size))
            },
        )
        .unwrap();
    builder
        .register(
            Manifest::new("bridge")
                .requires::<Store>(1)
                .uses_optional_named::<Store>("history", 1)
                .provides::<Bridge>(0),
            |ctx| ctx.publish::<Bridge>(Box::new(())),
        )
        .unwrap();
    let kernel = builder.build();
    let selection = ["store", "bridge", "view"];
    assert_eq!(
        kernel.commit(kernel.prepare("scope", &selection).unwrap()),
        Ok(1)
    );
    let initial = kernel.registry("scope").unwrap();
    let prior = kernel.service::<View>("scope").unwrap();
    assert_eq!(prior.call(|value, _| *value), Ok(7));

    let lost = kernel.begin_availability_observation(&initial).unwrap();
    let status = kernel
        .report_availability(lost, &["bridge", "view"])
        .unwrap();
    assert_eq!(status.components, ["view"]);
    assert!(kernel.service::<Bridge>("scope").is_none());
    assert_eq!(
        prior.call(|_, ctx| ctx.with_dependency::<Store, _>(|_, _| ())),
        Ok(Err(CallError::Withdrawn("store")))
    );

    let desired = selection.map(ComponentSelection::new);
    let observed_loss = kernel.registry("scope").unwrap();
    let fallback = kernel
        .reconcile_recorded_at(&observed_loss, &desired)
        .unwrap();
    assert_eq!(fallback.revision, 3);
    assert_eq!(
        fallback.suspended,
        [
            Suspension {
                component: "store",
                reason: SuspensionReason::Unavailable
            },
            Suspension {
                component: "bridge",
                reason: SuspensionReason::WaitingFor("store")
            },
        ]
    );
    assert_eq!(prior.call(|_, _| ()), Err(CallError::Retired));
    let degraded = kernel.service::<View>("scope").unwrap();
    assert_eq!(degraded.call(|value, _| *value), Ok(0));

    let current = kernel.registry("scope").unwrap();
    let recovered = kernel.begin_availability_observation(&current).unwrap();
    assert_eq!(
        kernel
            .report_availability(recovered, &selection)
            .unwrap()
            .revision,
        3
    );
    let recovered = kernel.reconcile_recorded_at(&current, &desired).unwrap();
    assert_eq!(recovered.revision, 4);
    assert!(recovered.suspended.is_empty());
    assert_eq!(degraded.call(|_, _| ()), Err(CallError::Retired));
    assert_eq!(
        kernel
            .service::<View>("scope")
            .unwrap()
            .call(|value, _| *value),
        Ok(7)
    );
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);
}

#[test]
fn observed_dependency_loss_revokes_callers_before_a_failing_replacement() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "store", "data");
    builder
        .register(Manifest::new("replacement").provides::<Store>(1), |_| {
            Err("replacement failed".into())
        })
        .unwrap();
    builder
        .register(
            Manifest::new("view")
                .requires::<Store>(1)
                .provides::<View>(0),
            |ctx| ctx.publish::<View>(Box::new(17)),
        )
        .unwrap();
    builder
        .register(Manifest::new("health").provides::<Health>(0), |ctx| {
            ctx.publish::<Health>(Box::new(true))
        })
        .unwrap();
    let kernel = builder.build();
    let original = ["store", "view", "health"];
    kernel
        .commit(kernel.prepare("scope", &original).unwrap())
        .unwrap();
    let before_fault = kernel.registry("scope").unwrap();
    let stale = kernel.prepare("scope", &original).unwrap();
    let view = kernel.service::<View>("scope").unwrap();
    let health = kernel.service::<Health>("scope").unwrap();
    let (_, mut cursor) = kernel.subscribe("scope");

    let (cancelled, check_cancelled) = mpsc::channel();
    view.call(|_, ctx| {
        ctx.spawn_task("wait for dependency", move |cancel| {
            cancelled.send(cancel.wait(Duration::from_secs(5)))?;
            Ok(())
        })
    })
    .unwrap()
    .unwrap();

    let replacement = ["replacement", "view", "health"];
    let result = kernel.reconcile("scope", &replacement, &replacement);
    assert!(matches!(
        result,
        Err(ReconcileError::Prepare(PrepareError::Component {
            id: "replacement",
            ..
        }))
    ));
    assert!(kernel.service::<Store>("scope").is_none());
    assert_eq!(
        view.call(|value, _| *value),
        Err(CallError::Withdrawn("view"))
    );
    assert_eq!(health.call(|value, _| *value), Ok(true));
    assert!(
        check_cancelled
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
    );
    assert_eq!(kernel.status("scope").components, ["health"]);
    let fault = kernel.registry("scope").unwrap();
    assert_eq!(fault.revision(), 2);
    assert_eq!(
        fault
            .components
            .iter()
            .map(|entry| (entry.component, entry.state))
            .collect::<Vec<_>>(),
        [
            ("health", ComponentState::Active),
            ("store", ComponentState::Withdrawn),
            ("view", ComponentState::Withdrawn),
        ]
    );
    assert_eq!(
        fault
            .services
            .iter()
            .map(|entry| (entry.binding.service, entry.available))
            .collect::<Vec<_>>(),
        [(Health::ID, true), (Store::ID, false), (View::ID, false)]
    );
    assert!(matches!(
        kernel.service_at::<Store>(&before_fault),
        Err(StaleRegistry)
    ));
    assert!(kernel.service_at::<Store>(&fault).unwrap().is_none());
    assert_eq!(
        kernel.commit(stale),
        Err(CommitError::Stale {
            expected: 1,
            current: 2
        })
    );
    assert!(matches!(
        kernel.prepare("scope", &original),
        Err(PrepareError::Unavailable("store"))
    ));
    let EventBatch::Events(events) = kernel.poll_events(&mut cursor).unwrap() else {
        panic!("expected withdrawal notification");
    };
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].revision, 2);
    assert_eq!(events[0].components, ["health"]);
    assert_eq!(
        events[0].change,
        ScopeChange::Withdrawal(vec!["store", "view"])
    );
}

#[test]
fn registry_lookup_uses_the_inspected_revision_and_scope_incarnation() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "old", "old");
    builder
        .register(Manifest::new("new").provides::<Store>(2), |ctx| {
            ctx.publish::<Store>(Box::new("new".into()))
        })
        .unwrap();
    let kernel = builder.build();
    assert_eq!(
        kernel.catalog().manifest("new").unwrap().exports[0].minor(),
        2
    );
    let candidate = kernel.prepare("main", &["old"]).unwrap();
    assert!(kernel.registry("main").is_none());
    kernel.commit(candidate).unwrap();
    let before = kernel.registry("main").unwrap();

    let candidate = kernel.prepare_at(&before, &["new"]).unwrap();
    let current = kernel.registry("main").unwrap();
    assert_eq!(current.revision(), 1);
    assert_eq!(current.scope(), "main");
    assert_eq!(current.services[0].binding.provider, "old");
    let handle = kernel.service_at::<Store>(&current).unwrap().unwrap();
    assert_eq!(handle.call(|text, _| text.clone()), Ok("old".into()));
    kernel.commit(candidate).unwrap();

    let current = kernel.registry("main").unwrap();
    assert_eq!(current.revision(), 2);
    assert_eq!(current.services[0].binding.provider, "new");
    assert_eq!(current.services[0].binding.offered_minor, 2);
    assert!(matches!(
        kernel.service_at::<Store>(&before),
        Err(StaleRegistry)
    ));
    assert!(matches!(
        kernel.prepare_at(&before, &["old"]),
        Err(PrepareError::StaleRegistry)
    ));
    assert_eq!(kernel.close_scope_at(&before), Err(StaleRegistry));
    assert_eq!(handle.call(|text, _| text.clone()), Err(CallError::Retired));
    assert_eq!(
        kernel
            .service_at::<Store>(&current)
            .unwrap()
            .unwrap()
            .call(|text, _| text.clone()),
        Ok("new".into())
    );

    assert!(matches!(
        kernel.close_scope_at(&current),
        Ok(ScopeClosure::Draining { .. })
    ));
    let closing = kernel.registry("main").unwrap();
    assert_eq!(closing.phase, ScopePhase::Closing);
    assert!(closing.services.is_empty());
    assert!(matches!(
        kernel.service_at::<Store>(&current),
        Err(StaleRegistry)
    ));
    assert_eq!(
        kernel.collect_retired(Duration::ZERO).closed_scopes[0].scope,
        "main"
    );
    assert!(kernel.registry("main").is_none());
    assert_eq!(
        kernel.commit(kernel.prepare("main", &["old"]).unwrap()),
        Ok(1)
    );
    assert!(matches!(
        kernel.service_at::<Store>(&before),
        Err(StaleRegistry)
    ));
    assert!(matches!(
        kernel.prepare_at(&before, &["new"]),
        Err(PrepareError::StaleRegistry)
    ));
    assert_eq!(kernel.close_scope_at(&before), Err(StaleRegistry));
    assert_eq!(kernel.status("main").components, ["old"]);
}

#[test]
fn reopening_one_product_scope_preserves_the_others_bindings_and_rejects_old_authority() {
    let mut builder = KernelBuilder::new();
    builder
        .register_configured(
            Manifest::new("store").provides::<Store>(1),
            |ctx, value: &String| ctx.publish::<Store>(Box::new(value.clone())),
        )
        .unwrap();
    let kernel = builder.build();
    let original = [ComponentSelection::configured("store", String::from("old"))];
    let neighbor = [ComponentSelection::configured(
        "store",
        String::from("neighbor"),
    )];
    for (scope, selected) in [("reset", &original), ("neighbor", &neighbor)] {
        kernel.open_scope(scope, ScopeLimits::default()).unwrap();
        assert_eq!(
            kernel.commit(kernel.prepare_configured(scope, selected).unwrap()),
            Ok(1)
        );
    }
    let before = kernel.registry("reset").unwrap();
    let old = kernel.service_at::<Store>(&before).unwrap().unwrap();
    let neighbor = kernel.service::<Store>("neighbor").unwrap();
    let (_, mut old_events) = kernel.subscribe("reset");
    let (_, mut neighbor_events) = kernel.subscribe("neighbor");
    assert_eq!(old.call(|value, _| value.clone()), Ok("old".into()));
    assert_eq!(
        neighbor.call(|value, _| value.clone()),
        Ok("neighbor".into())
    );

    assert_eq!(
        kernel.commit(kernel.prepare_configured_at(&before, &original).unwrap()),
        Ok(2)
    );
    assert!(matches!(
        kernel.service_at::<Store>(&before),
        Err(StaleRegistry)
    ));
    let after_retention = kernel.registry("reset").unwrap();
    assert_eq!(after_retention.components[0].activation_revision, 1);
    let finished = Arc::new(AtomicBool::new(false));
    let ready = finished.clone();
    let mut in_flight = Box::pin(old.call_async(move |value, _| {
        Box::pin(poll_fn(move |_| {
            if ready.load(Ordering::Relaxed) {
                Poll::Ready(value.clone())
            } else {
                Poll::Pending
            }
        }))
    }));
    let mut context = Context::from_waker(Waker::noop());
    assert!(in_flight.as_mut().poll(&mut context).is_pending());
    assert!(matches!(
        kernel.close_scope_at(&after_retention),
        Ok(ScopeClosure::Draining { .. })
    ));
    assert_eq!(old.call(|_, _| ()), Err(CallError::Retired));
    assert_eq!(
        kernel.poll_events(&mut old_events),
        Err(EventError::ScopeClosed)
    );
    let draining = kernel
        .collect_scope_retired_at(&before, Duration::ZERO)
        .unwrap();
    assert_eq!(draining.pending, 1);
    assert_eq!(draining.pending_retirements[0].active_calls, 1);
    assert!(matches!(
        kernel.open_scope("reset", ScopeLimits::default()),
        Err(OpenScopeError::NameInUse(_))
    ));
    assert_eq!(
        neighbor.call(|value, _| value.clone()),
        Ok("neighbor".into())
    );
    finished.store(true, Ordering::Relaxed);
    assert_eq!(
        in_flight.as_mut().poll(&mut context),
        Poll::Ready(Ok("old".into()))
    );
    let closed = kernel
        .collect_scope_retired_at(&before, Duration::ZERO)
        .unwrap();
    assert_eq!(closed.pending, 0);
    assert_eq!(closed.closed_scopes[0].scope, "reset");

    let replacement = [ComponentSelection::configured("store", String::from("new"))];
    kernel.open_scope("reset", ScopeLimits::default()).unwrap();
    assert_eq!(
        kernel.commit(kernel.prepare_configured("reset", &replacement).unwrap()),
        Ok(1)
    );
    let current = kernel.registry("reset").unwrap();
    assert_eq!(current.revision(), before.revision());
    assert_eq!(current.components, before.components);
    assert_eq!(old.call(|_, _| ()), Err(CallError::Retired));
    assert_eq!(
        kernel.poll_events(&mut old_events),
        Err(EventError::ScopeClosed)
    );
    assert!(matches!(
        kernel.service_at::<Store>(&before),
        Err(StaleRegistry)
    ));
    assert!(matches!(
        kernel.preview_configured_at(&before, &original),
        Err(PrepareError::StaleRegistry)
    ));
    assert_eq!(kernel.close_scope_at(&before), Err(StaleRegistry));
    assert!(matches!(
        kernel.collect_scope_retired_at(&before, Duration::ZERO),
        Err(StaleRegistry)
    ));
    assert_eq!(
        kernel
            .service_at::<Store>(&current)
            .unwrap()
            .unwrap()
            .call(|value, _| value.clone()),
        Ok("new".into())
    );
    assert_eq!(
        neighbor.call(|value, _| value.clone()),
        Ok("neighbor".into())
    );
    assert_eq!(
        kernel.poll_events(&mut neighbor_events),
        Ok(EventBatch::Events(vec![]))
    );
}

#[test]
fn explicit_empty_scopes_allow_guarded_control_before_the_first_commit() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "store", "ready");
    let kernel = builder.build();
    let limits = ScopeLimits::default();
    kernel.open_scope("product", limits).unwrap();
    let first = kernel.registry("product").unwrap();
    assert_eq!(first.revision(), 0);
    assert_eq!(first.phase, ScopePhase::Open);
    assert!(first.components.is_empty());
    assert!(kernel.service_at::<Store>(&first).unwrap().is_none());

    let other_kernel = KernelBuilder::new().build();
    other_kernel.open_scope("product", limits).unwrap();
    assert_eq!(
        other_kernel
            .collect_scope_retired_at(&first, Duration::ZERO)
            .unwrap_err(),
        StaleRegistry
    );
    assert!(matches!(
        kernel.close_scope_at(&first),
        Ok(ScopeClosure::Draining {
            preparations: 0,
            retirements: 0
        })
    ));
    let report = kernel
        .collect_scope_retired_at(&first, Duration::ZERO)
        .unwrap();
    assert_eq!(report.closed_scopes[0].scope, "product");

    kernel.open_scope("product", limits).unwrap();
    let replacement = kernel.registry("product").unwrap();
    assert_eq!(replacement.revision(), 0);
    assert_eq!(kernel.close_scope_at(&first), Err(StaleRegistry));
    assert!(matches!(
        kernel.prepare_at(&first, &["store"]),
        Err(PrepareError::StaleRegistry)
    ));
    let candidate = kernel.prepare_at(&replacement, &["store"]).unwrap();
    assert!(kernel.registry("product").unwrap().services.is_empty());
    assert_eq!(kernel.commit(candidate), Ok(1));
    assert_eq!(kernel.close_scope_at(&replacement), Err(StaleRegistry));
    let current = kernel.registry("product").unwrap();
    kernel.close_scope_at(&current).unwrap();
    assert_eq!(
        kernel
            .collect_scope_retired_at(&first, Duration::ZERO)
            .unwrap_err(),
        StaleRegistry
    );
    assert_eq!(kernel.scope_usage("product").unwrap().retirements, 1);
    let report = kernel
        .collect_scope_retired_at(&replacement, Duration::ZERO)
        .unwrap();
    assert_eq!(report.cleaned[0].revision, 1);
    assert_eq!(report.closed_scopes[0].scope, "product");
    assert!(kernel.registry("product").is_none());
}

#[test]
fn latest_availability_blocks_prepared_components_even_without_an_active_assembly() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "store", "data");
    builder
        .register(Manifest::new("unrelated"), |_| Ok(()))
        .unwrap();
    let kernel = builder.build();
    let candidate = kernel.prepare("scope", &["store"]).unwrap();
    let result = kernel.reconcile("scope", &["unknown"], &[]);
    assert!(matches!(
        result,
        Err(ReconcileError::Prepare(PrepareError::Plan(_)))
    ));
    assert_eq!(kernel.status("scope").revision, 0);
    assert_eq!(
        kernel.commit(candidate),
        Err(CommitError::Unavailable("store"))
    );
    kernel.reconcile("scope", &[], &["store"]).unwrap();
    let before_outage = kernel.prepare("scope", &["store"]).unwrap();
    kernel.reconcile("scope", &[], &[]).unwrap();
    kernel.reconcile("scope", &[], &["store"]).unwrap();
    assert_eq!(kernel.status("scope").revision, 0);
    assert_eq!(
        kernel.commit(before_outage),
        Err(CommitError::AvailabilityChanged("store"))
    );

    let fresh = kernel.prepare("scope", &["store"]).unwrap();
    kernel
        .reconcile("scope", &[], &["store", "unrelated"])
        .unwrap();
    assert_eq!(kernel.commit(fresh), Ok(1));
}

#[test]
fn asynchronous_availability_rejects_delayed_results_without_stopping_healthy_services() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "store", "data");
    builder
        .register(Manifest::new("health").provides::<Health>(0), |ctx| {
            ctx.publish::<Health>(Box::new(true))
        })
        .unwrap();
    let kernel = builder.build();
    assert_eq!(
        kernel.commit(kernel.prepare("scope", &["store"]).unwrap()),
        Ok(1)
    );
    let snapshot = kernel.registry("scope").unwrap();
    let delayed = kernel.begin_availability_observation(&snapshot).unwrap();
    let recent = kernel.begin_availability_observation(&snapshot).unwrap();
    let selected = ["store", "health"];
    assert_eq!(
        kernel.commit(kernel.prepare("scope", &selected).unwrap()),
        Ok(2)
    );
    let store = kernel.service::<Store>("scope").unwrap();
    let health = kernel.service::<Health>("scope").unwrap();

    let status = kernel.report_availability(recent, &["health"]).unwrap();
    assert_eq!(status.revision, 3);
    assert_eq!(status.components, ["health"]);
    assert_eq!(
        kernel.report_availability(delayed, &selected),
        Err(AvailabilityError::StaleObservation)
    );
    assert_eq!(
        store.call(|value, _| value.clone()),
        Err(CallError::Withdrawn("store"))
    );
    assert_eq!(health.call(|value, _| *value), Ok(true));
    assert!(matches!(
        kernel.prepare("scope", &selected),
        Err(PrepareError::Unavailable("store"))
    ));

    let desired = selected.map(ComponentSelection::new);
    let degraded = kernel.registry("scope").unwrap();
    let partial = kernel.reconcile_recorded_at(&degraded, &desired).unwrap();
    assert_eq!(partial.revision, 4);
    assert_eq!(
        partial.suspended,
        [Suspension {
            component: "store",
            reason: SuspensionReason::Unavailable,
        }]
    );
    let before_recovery = kernel.registry("scope").unwrap();
    let restored = kernel.begin_availability_observation(&snapshot).unwrap();
    let status = kernel.report_availability(restored, &selected).unwrap();
    assert_eq!(status.revision, 4);
    assert_eq!(status.components, ["health"]);
    assert_eq!(
        kernel.reconcile_recorded_at(&degraded, &desired),
        Err(ReconcileError::Prepare(PrepareError::StaleRegistry))
    );
    let restored = kernel
        .reconcile_recorded_at(&before_recovery, &desired)
        .unwrap();
    assert_eq!(restored.revision, 5);
    assert!(restored.suspended.is_empty());
    assert_eq!(
        store.call(|value, _| value.clone()),
        Err(CallError::Retired)
    );
    assert_eq!(health.call(|value, _| *value), Ok(true));
    assert!(kernel.service::<Store>("scope").is_some());
}

#[test]
fn recorded_reconciliation_rejects_a_plan_when_a_suspended_component_recovers() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "store", "recovered");
    let starts = AtomicUsize::new(0);
    let cleanups = Arc::new(AtomicUsize::new(0));
    let (entered, starting) = mpsc::channel();
    let (resume, finishing) = mpsc::channel();
    let finishing = Mutex::new(finishing);
    let timeout = Duration::from_secs(5);
    let observe_cleanups = cleanups.clone();
    builder
        .register(Manifest::new("health").provides::<Health>(0), move |ctx| {
            let cleanups = observe_cleanups.clone();
            ctx.defer(move |_| {
                cleanups.fetch_add(1, Ordering::Relaxed);
                Ok(())
            });
            if starts.fetch_add(1, Ordering::Relaxed) == 0 {
                entered.send(())?;
                finishing.lock().unwrap().recv_timeout(timeout)?;
            }
            ctx.publish::<Health>(Box::new(true))
        })
        .unwrap();
    let kernel = builder.build();
    assert_eq!(kernel.commit(kernel.prepare("scope", &[]).unwrap()), Ok(1));
    let snapshot = kernel.registry("scope").unwrap();
    let report = kernel.begin_availability_observation(&snapshot).unwrap();
    kernel.report_availability(report, &["health"]).unwrap();
    let desired = ["store", "health"].map(ComponentSelection::new);
    std::thread::scope(|threads| {
        let preparing = threads.spawn(|| kernel.reconcile_recorded_at(&snapshot, &desired));
        starting.recv_timeout(timeout).unwrap();
        let report = kernel.begin_availability_observation(&snapshot).unwrap();
        let recovered = kernel
            .report_availability(report, &["store", "health"])
            .unwrap();
        assert_eq!(recovered.revision, 1);
        assert!(recovered.components.is_empty());
        resume.send(()).unwrap();
        assert_eq!(
            preparing.join().unwrap(),
            Err(ReconcileError::Prepare(PrepareError::AvailabilityChanged(
                "store"
            )))
        );
    });
    assert_eq!(cleanups.load(Ordering::Relaxed), 1);
    assert!(kernel.service::<Health>("scope").is_none());
    assert_eq!(
        kernel.reconcile_recorded_at(&snapshot, &desired).unwrap(),
        aios_kernel::ReconcileReport {
            revision: 2,
            suspended: Vec::new(),
        }
    );
    assert!(kernel.service::<Health>("scope").is_some());
    assert!(kernel.service::<Store>("scope").is_some());
}

#[test]
fn availability_tickets_cannot_override_combined_reports_or_cross_scope_incarnations() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "store", "value");
    let kernel = builder.build();
    let selected = ["store"];
    let assemble = || {
        assert_eq!(
            kernel.commit(kernel.prepare("scope", &selected).unwrap()),
            Ok(1)
        );
        kernel.registry("scope").unwrap()
    };
    let old_scope = assemble();
    let earlier = kernel.begin_availability_observation(&old_scope).unwrap();
    assert_eq!(
        kernel
            .reconcile("scope", &selected, &selected)
            .unwrap()
            .revision,
        1
    );
    assert_eq!(
        kernel.report_availability(earlier, &[]),
        Err(AvailabilityError::StaleObservation)
    );
    let late = kernel.begin_availability_observation(&old_scope).unwrap();
    kernel.close_scope("scope");
    let closing = kernel.begin_availability_observation(&old_scope).unwrap();
    assert!(
        kernel
            .report_availability(closing, &[])
            .unwrap()
            .components
            .is_empty()
    );
    assert_eq!(
        kernel.collect_retired(Duration::ZERO).closed_scopes[0].scope,
        "scope"
    );

    let new_scope = assemble();
    assert!(matches!(
        kernel.begin_availability_observation(&old_scope),
        Err(AvailabilityError::StaleScope)
    ));
    assert_eq!(
        kernel.report_availability(late, &[]),
        Err(AvailabilityError::StaleScope)
    );
    assert_eq!(kernel.status("scope").components, selected);
    let current = kernel.begin_availability_observation(&new_scope).unwrap();
    assert_eq!(
        kernel.report_availability(current, &[]).unwrap().revision,
        2
    );
    assert!(kernel.service::<Store>("scope").is_none());
}

#[test]
fn reported_loss_also_blocks_fresh_dependency_calls_from_a_draining_assembly() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "old", "old");
    register_store(&mut builder, "new", "new");
    builder
        .register(
            Manifest::new("view")
                .requires::<Store>(1)
                .provides::<View>(0),
            |ctx| ctx.publish::<View>(Box::new(17)),
        )
        .unwrap();
    let kernel = builder.build();
    kernel
        .commit(kernel.prepare("scope", &["old", "view"]).unwrap())
        .unwrap();
    let view = kernel.service::<View>("scope").unwrap();
    let (entered, ready) = mpsc::channel();
    let (resume, wait) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        view.call(|_, ctx| {
            entered.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            ctx.with_dependency::<Store, _>(|value, _| value.clone())
        })
        .unwrap()
    });
    ready.recv_timeout(Duration::from_secs(5)).unwrap();
    let new = ["new", "view"];
    kernel
        .commit(kernel.prepare("scope", &new).unwrap())
        .unwrap();
    assert_eq!(kernel.reconcile("scope", &new, &new).unwrap().revision, 2);
    resume.send(()).unwrap();
    assert_eq!(worker.join().unwrap(), Err(CallError::Withdrawn("old")));
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);
}

#[test]
fn parallel_candidates_share_task_budget_without_sharing_ownership() {
    let (entered, observed) = mpsc::channel();
    let timeout = Duration::from_secs(5);
    let mut builder = KernelBuilder::new();
    builder.task_limit(NonZeroUsize::new(2).unwrap());
    builder
        .register_configured(Manifest::new("worker"), move |ctx, origin: &u8| {
            let id = *origin;
            let entered = entered.clone();
            ctx.spawn_on_activation("worker", move |cancel| {
                entered.send(id)?;
                if cancel.wait(timeout) {
                    Ok(())
                } else {
                    Err("shutdown never reached the worker".into())
                }
            })?;
            Ok(())
        })
        .unwrap();
    let kernel = builder.build();
    let prepare =
        |id| kernel.prepare_configured("scope", &[ComponentSelection::configured("worker", id)]);
    let stale = prepare(1u8).unwrap();
    let winner = prepare(2u8).unwrap();
    assert!(matches!(
        prepare(3u8),
        Err(PrepareError::Component { id: "worker", reason, .. })
            if reason == CallError::TaskLimit(2).to_string()
    ));
    assert_eq!(observed.try_recv(), Err(mpsc::TryRecvError::Empty));

    assert_eq!(kernel.commit(winner), Ok(1));
    assert_eq!(observed.recv_timeout(timeout).unwrap(), 2);
    assert_eq!(kernel.commit(kernel.prepare("scope", &[]).unwrap()), Ok(2));
    let report = kernel.collect_retired(timeout);
    assert_eq!(report.pending, 0);
    assert!(report.cleaned[0].task_failures.is_empty());

    assert_eq!(
        kernel.commit(stale),
        Err(CommitError::Stale {
            expected: 0,
            current: 2
        })
    );
    let discarded = prepare(3u8).unwrap();
    let retry = prepare(4u8).unwrap();
    drop(discarded);
    drop(retry);
    assert_eq!(observed.try_recv(), Err(mpsc::TryRecvError::Empty));
}

#[test]
fn managed_task_service_operations_follow_owner_identity_and_call_admission() {
    type Operation =
        Box<dyn for<'view> FnOnce(CallContext<'view>) -> Result<String, CallError> + Send>;
    fn read(context: CallContext<'_>) -> Result<String, CallError> {
        context.with_dependency::<Store, _>(|source, _| source.clone())
    }

    let timeout = Duration::from_secs(5);
    let (submit, operations) = mpsc::channel::<Operation>();
    let (observed, results) = mpsc::channel();
    let operations = Mutex::new(Some(operations));
    let mut builder = KernelBuilder::new();
    builder.scope_call_limit(NonZeroUsize::MIN);
    register_store(&mut builder, "old", "old value");
    register_store(&mut builder, "new", "new value");
    builder
        .register(Manifest::new("health").provides::<Health>(0), |ctx| {
            ctx.publish::<Health>(Box::new(true))
        })
        .unwrap();
    builder
        .register(Manifest::new("monitor").requires::<Store>(1), move |ctx| {
            // Only the original monitor consumes this test's operations.
            if let Some(requests) = operations.lock().unwrap().take() {
                let observed = observed.clone();
                ctx.spawn_on_activation("monitor", move |task| {
                    for run in requests {
                        observed.send(task.with_services(run).and_then(|result| result))?;
                    }
                    Ok(())
                })?;
            }
            Ok(())
        })
        .unwrap();
    let kernel = builder.build();
    let original = ["old", "monitor"];
    kernel
        .commit(kernel.prepare("scope", &original).unwrap())
        .unwrap();
    let read_from_task = || {
        submit.send(Box::new(read)).unwrap();
        results.recv_timeout(timeout).unwrap()
    };
    assert_eq!(read_from_task(), Ok("old value".into()));

    let original_with_health = ["old", "monitor", "health"];
    kernel
        .commit(kernel.prepare("scope", &original_with_health).unwrap())
        .unwrap();
    assert_eq!(read_from_task(), Ok("old value".into()));
    submit
        .send(Box::new(|context| {
            context.with_dependency::<Health, _>(|value, _| value.to_string())
        }))
        .unwrap();
    assert_eq!(
        results.recv_timeout(timeout).unwrap(),
        Err(CallError::UndeclaredDependency {
            component: "monitor",
            service: Health::ID
        })
    );

    let store = kernel.service::<Store>("scope").unwrap();
    store
        .call(|_, _| assert_eq!(read_from_task(), Err(CallError::ScopeCallLimit(1))))
        .unwrap();

    let (entered, ready) = mpsc::channel();
    let (resume, waiting) = mpsc::channel();
    submit
        .send(Box::new(move |context| {
            entered.send(()).unwrap();
            waiting.recv_timeout(timeout).unwrap();
            read(context)
        }))
        .unwrap();
    ready.recv_timeout(timeout).unwrap();
    let replacement = ["new", "monitor", "health"];
    kernel
        .commit(kernel.prepare("scope", &replacement).unwrap())
        .unwrap();
    resume.send(()).unwrap();
    assert_eq!(
        results.recv_timeout(timeout).unwrap(),
        Ok("old value".into())
    );
    assert_eq!(read_from_task(), Err(CallError::Retired));
    let current = kernel.service::<Store>("scope").unwrap();
    assert_eq!(current.call(|value, _| value.clone()).unwrap(), "new value");

    drop(submit);
    assert_eq!(
        kernel
            .collect_scope_retired("scope", timeout)
            .unwrap()
            .pending,
        0
    );
}

#[test]
fn dropping_a_task_service_future_retains_its_view_and_quota_through_destruction() {
    #[derive(Debug, Eq, PartialEq)]
    enum Step {
        Created,
        Admitted,
        Dropping(String),
        Finished,
    }
    struct DropNotice<'call> {
        value: &'call str,
        progress: mpsc::Sender<Step>,
        commands: Arc<Mutex<mpsc::Receiver<()>>>,
    }
    impl Drop for DropNotice<'_> {
        fn drop(&mut self) {
            self.progress
                .send(Step::Dropping(self.value.to_owned()))
                .unwrap();
            self.commands
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
        }
    }

    let timeout = Duration::from_secs(5);
    let (progress, observed) = mpsc::channel();
    let (advance, commands) = mpsc::channel();
    let commands = Arc::new(Mutex::new(commands));
    let mut builder = KernelBuilder::new();
    builder.scope_call_limit(NonZeroUsize::MIN);
    register_store(&mut builder, "old", "old data");
    register_store(&mut builder, "new", "new data");
    builder
        .register(Manifest::new("worker").requires::<Store>(1), move |start| {
            let progress = progress.clone();
            let commands = commands.clone();
            start.spawn_on_activation("async operation", move |task| {
                let drop_progress = progress.clone();
                let drop_commands = commands.clone();
                let mut operation = Box::pin(task.with_services_async(move |context| {
                    Box::pin(async move {
                        context
                            .with_dependency_async::<Store, _>(move |store, _| {
                                Box::pin(async move {
                                    let _notice = DropNotice {
                                        value: store.as_str(),
                                        progress: drop_progress,
                                        commands: drop_commands,
                                    };
                                    pending::<()>().await;
                                })
                            })
                            .await
                    })
                }));
                let mut late = Box::pin(task.with_services_async(|_| {
                    Box::pin(async {
                        panic!("a retired task entered a new service operation");
                    })
                }));
                let mut cx = Context::from_waker(Waker::noop());
                progress.send(Step::Created)?;
                commands.lock().unwrap().recv_timeout(timeout)?;
                assert!(operation.as_mut().poll(&mut cx).is_pending());
                progress.send(Step::Admitted)?;
                commands.lock().unwrap().recv_timeout(timeout)?;
                drop(operation);
                assert!(matches!(
                    late.as_mut().poll(&mut cx),
                    Poll::Ready(Err(CallError::Retired))
                ));
                progress.send(Step::Finished)?;
                Ok(())
            })?;
            Ok(())
        })
        .unwrap();

    let kernel = builder.build();
    kernel
        .commit(kernel.prepare("scope", &["old", "worker"]).unwrap())
        .unwrap();
    assert_eq!(observed.recv_timeout(timeout).unwrap(), Step::Created);
    let old = kernel.service::<Store>("scope").unwrap();
    assert_eq!(old.call(|value, _| value.clone()).unwrap(), "old data");
    let usage = kernel.scope_usage("scope").unwrap();
    assert_eq!(usage.in_flight_calls, 0);
    assert_eq!(usage.managed_tasks, 1);
    advance.send(()).unwrap();
    assert_eq!(observed.recv_timeout(timeout).unwrap(), Step::Admitted);
    assert_eq!(old.call(|_, _| ()), Err(CallError::ScopeCallLimit(1)));
    assert_eq!(kernel.scope_usage("scope").unwrap().in_flight_calls, 1);

    kernel
        .commit(kernel.prepare("scope", &["new"]).unwrap())
        .unwrap();
    advance.send(()).unwrap();
    assert_eq!(
        observed.recv_timeout(timeout).unwrap(),
        Step::Dropping("old data".into())
    );
    let current = kernel.service::<Store>("scope").unwrap();
    assert_eq!(current.call(|_, _| ()), Err(CallError::ScopeCallLimit(1)));
    let usage = kernel.scope_usage("scope").unwrap();
    assert_eq!(usage.revision, 2);
    assert_eq!(usage.retirements, 1);
    assert_eq!(usage.in_flight_calls, 1);
    assert_eq!(usage.managed_tasks, 1);
    let report = kernel
        .collect_scope_retired("scope", Duration::ZERO)
        .unwrap();
    assert_eq!(report.pending_retirements[0].active_calls, 1);
    assert_eq!(report.pending_retirements[0].tasks[0].component, "worker");

    advance.send(()).unwrap();
    assert_eq!(observed.recv_timeout(timeout).unwrap(), Step::Finished);
    let report = kernel.collect_scope_retired("scope", timeout).unwrap();
    assert_eq!(report.pending, 0);
    assert!(report.cleaned[0].task_failures.is_empty());
    let usage = kernel.scope_usage("scope").unwrap();
    assert_eq!(usage.retirements, 0);
    assert_eq!(usage.in_flight_calls, 0);
    assert_eq!(usage.managed_tasks, 0);
    assert_eq!(current.call(|value, _| value.clone()).unwrap(), "new data");
}

#[test]
fn awaiting_retired_work_tracks_calls_and_tasks_of_the_inspected_retirements() {
    struct RetirementWake {
        kernel: Weak<Kernel>,
        count: AtomicUsize,
    }
    impl Wake for RetirementWake {
        fn wake(self: Arc<Self>) {
            let _ = self.kernel.upgrade().unwrap().scope_usage("main");
            self.count.fetch_add(1, Ordering::Relaxed);
        }
    }

    let (dispatch, background) = mpsc::channel();
    let cleaned = Arc::new(AtomicBool::new(false));
    let mark_cleaned = cleaned.clone();
    let mut builder = KernelBuilder::new();
    builder.async_task_executor(move |task| dispatch.send(task).unwrap());
    builder
        .register(Manifest::new("old").provides::<Store>(1), move |ctx| {
            ctx.spawn_on_activation_async("drain", |_| Box::pin(pending()))?;
            let mark_cleaned = mark_cleaned.clone();
            ctx.defer(move |_| {
                mark_cleaned.store(true, Ordering::Relaxed);
                Ok(())
            });
            ctx.publish::<Store>(Box::new("old".into()))
        })
        .unwrap();
    register_store(&mut builder, "replacement", "ready");
    let kernel = Arc::new(builder.build());
    kernel
        .open_scope(
            "main",
            ScopeLimits {
                async_event_waits: NonZeroUsize::MIN,
                ..ScopeLimits::default()
            },
        )
        .unwrap();
    assert_eq!(
        kernel.commit(kernel.prepare("main", &["old"]).unwrap()),
        Ok(1)
    );
    let snapshot = kernel.registry("main").unwrap();
    let old = kernel.service::<Store>("main").unwrap();
    let mut old_call = Box::pin(old.call_async(|_, _| Box::pin(pending::<()>())));
    let mut old_task = background.try_recv().unwrap();
    let mut noop = Context::from_waker(Waker::noop());
    assert!(old_call.as_mut().poll(&mut noop).is_pending());
    assert!(old_task.as_mut().poll(&mut noop).is_pending());
    assert_eq!(
        kernel.commit(kernel.prepare("main", &["replacement"]).unwrap()),
        Ok(2)
    );

    let wake = Arc::new(RetirementWake {
        kernel: Arc::downgrade(&kernel),
        count: AtomicUsize::new(0),
    });
    let waker = Waker::from(wake.clone());
    let mut context = Context::from_waker(&waker);
    let mut cancelled = Box::pin(kernel.wait_retired_work(&snapshot));
    assert!(cancelled.as_mut().poll(&mut context).is_pending());
    let (_, mut cursor) = kernel.subscribe_registry("main").unwrap();
    assert_eq!(
        std::pin::pin!(kernel.wait_events_async(&mut cursor)).poll(&mut context),
        Poll::Ready(Err(EventWaitError::AsyncWaitLimit(1)))
    );
    drop(cancelled);
    assert_eq!(kernel.scope_usage("main").unwrap().async_event_waits, 0);
    let mut drain = Box::pin(kernel.wait_retired_work(&snapshot));
    fn assert_send(_: &impl Send) {}
    assert_send(&drain);
    assert!(drain.as_mut().poll(&mut context).is_pending());
    assert_eq!(
        std::pin::pin!(kernel.wait_retired_work(&snapshot)).poll(&mut context),
        Poll::Ready(Err(RetirementWaitError::AsyncWaitLimit(1)))
    );

    let replacement = kernel.service::<Store>("main").unwrap();
    let mut new_call = Box::pin(replacement.call_async(|_, _| Box::pin(pending::<()>())));
    assert!(new_call.as_mut().poll(&mut noop).is_pending());
    assert_eq!(kernel.commit(kernel.prepare("main", &[]).unwrap()), Ok(3));
    assert_eq!(wake.count.load(Ordering::Relaxed), 0);

    drop(old_call);
    assert_eq!(wake.count.load(Ordering::Relaxed), 1);
    assert!(drain.as_mut().poll(&mut context).is_pending());
    assert!(old_task.as_mut().poll(&mut noop).is_ready());
    assert_eq!(wake.count.load(Ordering::Relaxed), 2);
    assert_eq!(drain.as_mut().poll(&mut context), Poll::Ready(Ok(())));
    assert!(!cleaned.load(Ordering::Relaxed));
    assert_eq!(kernel.scope_usage("main").unwrap().async_event_waits, 0);
    let report = kernel
        .collect_scope_retired_at(&snapshot, Duration::ZERO)
        .unwrap();
    assert!(cleaned.load(Ordering::Relaxed));
    assert_eq!(report.cleaned[0].revision, 1);
    assert_eq!(report.pending, 1);
    assert_eq!(report.pending_retirements[0].revision, 2);

    drop(new_call);
    kernel.close_scope("main");
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);
    kernel.open_scope("main", ScopeLimits::default()).unwrap();
    assert_eq!(
        std::pin::pin!(kernel.wait_retired_work(&snapshot)).poll(&mut context),
        Poll::Ready(Err(RetirementWaitError::StaleScope))
    );
}

#[test]
fn asynchronous_tasks_dispatch_after_commit_and_drain_on_the_host_executor() {
    struct TaskWake {
        kernel: Weak<Kernel>,
        wakes: AtomicUsize,
    }
    impl Wake for TaskWake {
        fn wake(self: Arc<Self>) {
            assert_eq!(self.kernel.upgrade().unwrap().status("product").revision, 2);
            self.wakes.fetch_add(1, Ordering::Relaxed);
        }
    }

    struct Disposal<'service> {
        borrowed: &'service str,
        entered: mpsc::Sender<String>,
        resume: Arc<Mutex<mpsc::Receiver<()>>>,
    }
    impl Drop for Disposal<'_> {
        fn drop(&mut self) {
            self.entered.send(self.borrowed.into()).unwrap();
            self.resume
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
        }
    }

    let (submit, scheduled) = mpsc::channel();
    let observed_kernel = Arc::new(Mutex::new(Weak::<Kernel>::new()));
    let host_kernel = observed_kernel.clone();
    let (disposing, disposed) = mpsc::channel();
    let (resume, release) = mpsc::channel();
    let release = Arc::new(Mutex::new(release));
    let host = std::thread::current().id();
    let mut builder = KernelBuilder::new();
    builder.async_task_executor(move |job| {
        let kernel = host_kernel.lock().unwrap().upgrade().unwrap();
        let revision = kernel.status("product").revision;
        submit.send((revision, job)).unwrap();
    });
    register_store(&mut builder, "old", "old data");
    register_store(&mut builder, "replacement", "new data");
    builder
        .register(Manifest::new("worker").requires::<Store>(1), move |ctx| {
            let disposing = disposing.clone();
            let release = release.clone();
            ctx.spawn_on_activation_async("shared executor", move |task| {
                assert_eq!(std::thread::current().id(), host);
                Box::pin(async move {
                    task.with_services_async(move |services| {
                        Box::pin(async move {
                            services
                                .with_dependency_async::<Store, _>(move |store, _| {
                                    Box::pin(async move {
                                        let _disposal = Disposal {
                                            borrowed: store,
                                            entered: disposing,
                                            resume: release,
                                        };
                                        pending::<()>().await;
                                    })
                                })
                                .await
                        })
                    })
                    .await??;
                    Ok(())
                })
            })?;
            Ok(())
        })
        .unwrap();
    let kernel = Arc::new(builder.build());
    *observed_kernel.lock().unwrap() = Arc::downgrade(&kernel);
    kernel
        .open_scope(
            "product",
            ScopeLimits {
                background_tasks: NonZeroUsize::MIN,
                ..ScopeLimits::default()
            },
        )
        .unwrap();

    let selected = ["old", "worker"];
    let abandoned = kernel.prepare("product", &selected).unwrap();
    assert_eq!(kernel.scope_usage("product").unwrap().managed_tasks, 1);
    assert!(scheduled.try_recv().is_err());
    drop(abandoned);
    assert_eq!(kernel.scope_usage("product").unwrap().managed_tasks, 0);
    assert!(scheduled.try_recv().is_err());
    kernel
        .commit(kernel.prepare("product", &selected).unwrap())
        .unwrap();

    let (revision, mut running) = scheduled.try_recv().unwrap();
    assert_eq!(revision, 1);
    let wake = Arc::new(TaskWake {
        kernel: Arc::downgrade(&kernel),
        wakes: AtomicUsize::new(0),
    });
    let waker = Waker::from(wake.clone());
    assert!(
        running
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    let old = kernel.service::<Store>("product").unwrap();
    assert_eq!(
        old.call(|_, ctx| ctx.spawn_task("threaded", |_| Ok(()))),
        Ok(Err(CallError::TaskLimit(1)))
    );

    kernel
        .commit(kernel.prepare("product", &["replacement"]).unwrap())
        .unwrap();
    assert_eq!(wake.wakes.load(Ordering::Relaxed), 1);
    let canceller = std::thread::spawn(move || {
        assert!(
            running
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
    });
    let timeout = Duration::from_secs(5);
    assert_eq!(disposed.recv_timeout(timeout).unwrap(), "old data");
    let usage = kernel.scope_usage("product").unwrap();
    assert_eq!((usage.in_flight_calls, usage.managed_tasks), (1, 1));
    let report = kernel
        .collect_scope_retired("product", Duration::ZERO)
        .unwrap();
    assert_eq!(
        report.pending_retirements[0].tasks[0].name,
        "shared executor"
    );

    resume.send(()).unwrap();
    canceller.join().unwrap();
    let report = kernel.collect_scope_retired("product", timeout).unwrap();
    assert_eq!(report.pending, 0);
    assert!(report.cleaned[0].task_failures.is_empty());
    let new = kernel.service::<Store>("product").unwrap();
    assert_eq!(new.call(|store, _| store.clone()), Ok("new data".into()));
    new.call(|_, ctx| {
        ctx.spawn_task_async("live request", move |_| {
            Box::pin(async move {
                assert_eq!(std::thread::current().id(), host);
                Ok(())
            })
        })
    })
    .unwrap()
    .unwrap();
    let (revision, mut live) = scheduled.try_recv().unwrap();
    assert_eq!(revision, 2);
    assert!(
        live.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    );
    assert_eq!(kernel.scope_usage("product").unwrap().managed_tasks, 0);
}

#[test]
fn executor_loss_and_poll_panics_withdraw_only_the_critical_async_task_owner() {
    let (submit, scheduled) = mpsc::channel();
    let mut builder = KernelBuilder::new();
    builder.async_task_executor(move |job| submit.send(job).unwrap());
    register_store(&mut builder, "store", "ready");
    let kernel = builder.build();
    kernel
        .commit(kernel.prepare("healthy", &["store"]).unwrap())
        .unwrap();
    let healthy = kernel.service::<Store>("healthy").unwrap();

    for (scope, failure) in [
        (
            "executor-drops",
            "executor dropped the task before completion",
        ),
        (
            "executor-aborts",
            "executor dropped the task before completion",
        ),
        ("poll-panics", "component panicked: test async task panic"),
    ] {
        kernel
            .commit(kernel.prepare(scope, &["store"]).unwrap())
            .unwrap();
        let (_, mut events) = kernel.subscribe(scope);
        let handle = kernel.service::<Store>(scope).unwrap();
        handle
            .call(|_, ctx| {
                ctx.spawn_critical_task_async("critical async", move |_| {
                    Box::pin(async move {
                        if scope == "poll-panics" {
                            panic!("test async task panic");
                        }
                        pending().await
                    })
                })
            })
            .unwrap()
            .unwrap();
        let mut job = scheduled.try_recv().unwrap();
        if scope == "poll-panics" {
            assert!(
                job.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_ready()
            );
        }
        if scope == "executor-aborts" {
            assert!(
                job.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        drop(job);
        assert_eq!(kernel.scope_usage(scope).unwrap().managed_tasks, 0);
        assert_eq!(handle.call(|_, _| ()), Err(CallError::Withdrawn("store")));
        let EventBatch::Events(events) = kernel.poll_events(&mut events).unwrap() else {
            panic!("expected a critical task event");
        };
        let ScopeChange::CriticalTaskFailure {
            failure: recorded,
            withdrawn,
        } = &events[0].change
        else {
            panic!("expected the critical task failure");
        };
        assert_eq!(recorded.reason, failure);
        assert_eq!(withdrawn, &["store"]);
        assert_eq!(healthy.call(|store, _| store.clone()), Ok("ready".into()));
    }
}

#[test]
fn kernel_task_budget_spans_scopes_preparation_and_retirement() {
    let timeout = Duration::from_secs(5);
    let (started, ready) = mpsc::channel();
    let (cancelled, cancellation) = mpsc::channel();
    let (finish, done) = mpsc::channel();
    let done = Arc::new(Mutex::new(Some(done)));
    let mut builder = KernelBuilder::new();
    builder.kernel_task_limit(NonZeroUsize::MIN);
    register_store(&mut builder, "store", "still serving");
    builder
        .register(Manifest::new("worker"), move |ctx| {
            let (started, cancelled, done) = (started.clone(), cancelled.clone(), done.clone());
            ctx.spawn_on_activation("held across phases", move |signal| {
                let done = done.lock().unwrap().take().expect("one admitted worker");
                started.send(())?;
                assert!(signal.wait(timeout));
                cancelled.send(())?;
                done.recv_timeout(timeout)?;
                Ok(())
            })?;
            Ok(())
        })
        .unwrap();
    let kernel = builder.build();
    kernel
        .commit(kernel.prepare("device", &["store"]).unwrap())
        .unwrap();
    let service = kernel.service::<Store>("device").unwrap();
    let attempt = || {
        service
            .call(|store, ctx| {
                assert_eq!(store, "still serving");
                ctx.spawn_task("device work", |_| Ok(()))
            })
            .unwrap()
    };

    let candidate = kernel.prepare("edge", &["worker"]).unwrap();
    assert_eq!(attempt(), Err(CallError::KernelTaskLimit(1)));
    assert_eq!(ready.try_recv(), Err(mpsc::TryRecvError::Empty));
    drop(candidate);

    let replacement = kernel.prepare("edge", &["worker"]).unwrap();
    kernel.commit(replacement).unwrap();
    ready.recv_timeout(timeout).unwrap();
    assert_eq!(attempt(), Err(CallError::KernelTaskLimit(1)));
    kernel.commit(kernel.prepare("edge", &[]).unwrap()).unwrap();
    cancellation.recv_timeout(timeout).unwrap();
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 1);
    assert_eq!(attempt(), Err(CallError::KernelTaskLimit(1)));

    finish.send(()).unwrap();
    assert_eq!(kernel.collect_retired(timeout).pending, 0);
    assert_eq!(attempt(), Ok(()));
    kernel
        .commit(kernel.prepare("device", &[]).unwrap())
        .unwrap();
    assert_eq!(kernel.collect_retired(timeout).pending, 0);
}

#[test]
fn startup_failure_returns_already_reserved_tasks_to_the_scope() {
    let (entered, observed) = mpsc::channel();
    let mut builder = KernelBuilder::new();
    builder.task_limit(NonZeroUsize::MIN);
    builder.kernel_task_limit(NonZeroUsize::MIN);
    builder
        .register(Manifest::new("a-worker"), move |ctx| {
            let entered = entered.clone();
            ctx.spawn_on_activation("worker", move |_| {
                entered.send(())?;
                Ok(())
            })?;
            Ok(())
        })
        .unwrap();
    builder
        .register(Manifest::new("z-worker"), |ctx| {
            ctx.spawn_on_activation("worker", |_| Ok(()))?;
            Ok(())
        })
        .unwrap();
    let kernel = builder.build();
    assert_eq!(kernel.commit(kernel.prepare("scope", &[]).unwrap()), Ok(1));
    assert!(matches!(
        kernel.prepare("scope", &["a-worker", "z-worker"]),
        Err(PrepareError::Component { id: "z-worker", reason, .. })
            if reason == CallError::TaskLimit(1).to_string()
    ));
    assert_eq!(kernel.status("scope").revision, 1);
    assert_eq!(observed.try_recv(), Err(mpsc::TryRecvError::Empty));
    assert_eq!(
        kernel.commit(kernel.prepare("scope", &["a-worker"]).unwrap()),
        Ok(2)
    );
    observed.recv_timeout(Duration::from_secs(5)).unwrap();
}

#[test]
fn critical_activation_failure_revokes_reused_services_and_private_dependency_access() {
    struct Watch;
    impl Service for Watch {
        const ID: ServiceId = ServiceId {
            name: "test.watch",
            major: 1,
        };
        type Api = aios_kernel::ComponentEvents;
    }

    let timeout = Duration::from_secs(5);
    let (fail, failure) = mpsc::channel::<()>();
    let failure = Mutex::new(Some(failure));
    let (start, starting) = mpsc::channel();
    let (continue_start, continue_preparing) = mpsc::channel::<()>();
    let continue_preparing = Mutex::new(continue_preparing);
    let mut builder = KernelBuilder::new();
    builder
        .register(Manifest::new("store").provides::<Store>(1), move |ctx| {
            if let Some(failure) = failure.lock().unwrap().take() {
                ctx.spawn_critical_on_activation("listener", move |_| {
                    failure.recv_timeout(timeout)?;
                    Err("listener stopped".into())
                })?;
            }
            ctx.publish::<Store>(Box::new("value".into()))
        })
        .unwrap();
    builder
        .register(
            Manifest::new("watch")
                .observes_lifecycle()
                .provides::<Watch>(0),
            |ctx| ctx.publish::<Watch>(Box::new(ctx.events())),
        )
        .unwrap();
    builder
        .register(
            Manifest::new("view")
                .requires::<Store>(1)
                .provides::<View>(0),
            |ctx| ctx.publish::<View>(Box::new(1)),
        )
        .unwrap();
    builder
        .register(Manifest::new("probe").requires::<Store>(1), move |ctx| {
            start.send(())?;
            continue_preparing.lock().unwrap().recv_timeout(timeout)?;
            ctx.with_dependency::<Store, _>(|_, _| panic!("entered the failed service"))?;
            Ok(())
        })
        .unwrap();
    builder
        .register(Manifest::new("extra"), |_| Ok(()))
        .unwrap();
    let kernel = builder.build();
    assert_eq!(
        kernel.commit(
            kernel
                .prepare("scope", &["store", "view", "watch", "extra"])
                .unwrap()
        ),
        Ok(1)
    );
    let view = kernel.service::<View>("scope").unwrap();
    let store = kernel.service::<Store>("scope").unwrap();
    let watch = kernel.service::<Watch>("scope").unwrap();
    let mut lifecycle = watch
        .call(|events, _| events.subscribe_lifecycle())
        .unwrap()
        .unwrap();
    assert!(matches!(lifecycle.poll().unwrap(), EventBatch::Events(_)));

    let ready = Arc::new(AtomicBool::new(false));
    let resume = ready.clone();
    let mut old_call = std::pin::pin!(view.call_async(move |_, call| {
        Box::pin(async move {
            poll_fn(|_| {
                if resume.load(Ordering::Relaxed) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            call.with_dependency::<Store, _>(|_, _| ())
        })
    }));
    let mut context = Context::from_waker(Waker::noop());
    assert!(old_call.as_mut().poll(&mut context).is_pending());

    let desired = ["store", "view", "watch"];
    assert_eq!(
        kernel.commit(kernel.prepare("scope", &desired).unwrap()),
        Ok(2)
    );
    lifecycle.poll().unwrap();
    let stale = kernel.prepare("scope", &desired).unwrap();
    std::thread::scope(|threads| {
        let candidate =
            threads.spawn(|| kernel.prepare("scope", &["store", "view", "watch", "probe"]));
        starting.recv_timeout(timeout).unwrap();
        fail.send(()).unwrap();
        let EventBatch::Events(events) = lifecycle.wait(timeout).unwrap() else {
            panic!("expected the critical task failure as a lifecycle event");
        };
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].revision, 3);
        assert_eq!(events[0].components, ["watch"]);
        assert!(matches!(
            &events[0].change,
            ScopeChange::CriticalTaskFailure { failure, withdrawn }
            if failure.task.name == "listener"
                && failure.reason == "listener stopped"
                && withdrawn == &["store", "view"]
        ));

        continue_start.send(()).unwrap();
        assert!(matches!(
            candidate.join().unwrap(),
            Err(PrepareError::Component { id: "probe", reason, .. })
                if reason == CallError::Withdrawn("store").to_string()
        ));
    });
    assert_eq!(store.call(|_, _| ()), Err(CallError::Withdrawn("store")));
    assert_eq!(view.call(|_, _| ()), Err(CallError::Withdrawn("view")));
    assert!(kernel.service::<Store>("scope").is_none());
    ready.store(true, Ordering::Relaxed);
    assert_eq!(
        old_call.as_mut().poll(&mut context),
        Poll::Ready(Ok(Err(CallError::Withdrawn("store"))))
    );
    assert_eq!(
        kernel.commit(stale),
        Err(CommitError::Stale {
            expected: 2,
            current: 3
        })
    );
    let snapshot = kernel.registry("scope").unwrap();
    assert_eq!(
        kernel
            .reconcile_recorded_at(&snapshot, &desired.map(ComponentSelection::new))
            .unwrap()
            .revision,
        4
    );
    assert!(kernel.service::<Store>("scope").is_some());
    assert!(kernel.service::<View>("scope").is_some());
    let reaped = kernel.collect_retired(timeout);
    assert_eq!(reaped.pending, 0);
    assert_eq!(
        reaped
            .cleaned
            .iter()
            .map(|entry| entry.task_failures.len())
            .sum::<usize>(),
        1
    );
}

#[test]
fn retired_critical_task_failure_leaves_a_replacement_with_the_same_id_active() {
    let mut builder = KernelBuilder::new();
    builder
        .register_configured(
            Manifest::new("store").provides::<Store>(1),
            |ctx, text: &String| ctx.publish::<Store>(Box::new(text.clone())),
        )
        .unwrap();
    let kernel = builder.build();
    let old = [ComponentSelection::configured("store", String::from("old"))];
    assert_eq!(
        kernel.commit(kernel.prepare_configured("scope", &old).unwrap()),
        Ok(1)
    );
    let store = kernel.service::<Store>("scope").unwrap();
    let (started, ready) = mpsc::channel();
    let (fail, failure) = mpsc::channel::<()>();
    let timeout = Duration::from_secs(5);
    store
        .call(|_, ctx| {
            ctx.spawn_critical_task("old monitor", move |_| {
                started.send(())?;
                failure.recv_timeout(timeout)?;
                panic!("old monitor failed after replacement");
            })
        })
        .unwrap()
        .unwrap();
    ready.recv_timeout(timeout).unwrap();
    let new = [ComponentSelection::configured("store", String::from("new"))];
    assert_eq!(
        kernel.commit(kernel.prepare_configured("scope", &new).unwrap()),
        Ok(2)
    );
    let (_, mut cursor) = kernel.subscribe("scope");
    fail.send(()).unwrap();
    let report = kernel.collect_retired(timeout);
    assert_eq!(report.pending, 0);
    assert_eq!(
        report.cleaned[0].task_failures[0].reason,
        "component panicked: old monitor failed after replacement"
    );
    assert_eq!(
        kernel.poll_events(&mut cursor).unwrap(),
        EventBatch::Events(vec![])
    );
    assert_eq!(kernel.status("scope").revision, 2);
    let replacement = kernel.service::<Store>("scope").unwrap();
    assert_eq!(replacement.call(|value, _| value.clone()), Ok("new".into()));
}

#[test]
fn retirement_signals_background_tasks_and_keeps_cleanup_pending_until_they_finish() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let observed = log.clone();
    let mut builder = KernelBuilder::new();
    builder.task_limit(std::num::NonZeroUsize::MIN);
    builder
        .register(Manifest::new("work").provides::<View>(0), move |ctx| {
            let log = observed.clone();
            ctx.defer(move |_| {
                log.lock().unwrap().push("cleaned");
                Ok(())
            });
            ctx.publish::<View>(Box::new(17))
        })
        .unwrap();
    let kernel = builder.build();
    kernel
        .commit(kernel.prepare("scope", &["work"]).unwrap())
        .unwrap();
    let (started, ready) = mpsc::channel();
    let (cancelled, observe_cancel) = mpsc::channel();
    let (done, finish) = mpsc::channel();
    kernel
        .service::<View>("scope")
        .unwrap()
        .call(|_, ctx| {
            ctx.spawn_task("cooperative", move |signal| {
                started.send(())?;
                assert!(signal.wait(Duration::from_secs(2)));
                cancelled.send(())?;
                finish.recv_timeout(Duration::from_secs(2))?;
                Err("task failure".into())
            })
        })
        .unwrap()
        .unwrap();
    ready.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(
        kernel
            .service::<View>("scope")
            .unwrap()
            .call(|_, ctx| { ctx.spawn_task("over budget", |_| Ok(())) })
            .unwrap(),
        Err(CallError::TaskLimit(1))
    );
    kernel
        .commit(kernel.prepare("scope", &[]).unwrap())
        .unwrap();
    observe_cancel.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(log.lock().unwrap().is_empty());

    let pending = kernel.collect_retired(Duration::ZERO);
    assert_eq!(pending.pending, 1);
    assert_eq!(pending.pending_retirements[0].active_calls, 0);
    assert_eq!(pending.pending_retirements[0].tasks[0].component, "work");
    assert_eq!(pending.pending_retirements[0].tasks[0].name, "cooperative");
    done.send(()).unwrap();

    let cleaned = kernel.collect_retired(Duration::from_secs(2));
    assert_eq!(cleaned.pending, 0);
    let failure = &cleaned.cleaned[0].task_failures[0];
    assert_eq!(failure.task.name, "cooperative");
    assert_eq!(failure.reason, "task failure");
    assert_eq!(*log.lock().unwrap(), ["cleaned"]);
}

#[test]
fn product_scope_limits_apply_only_to_their_scope_and_survive_an_aborted_prepare() {
    let mut builder = KernelBuilder::new();
    builder.scope_limit(NonZeroUsize::new(2).unwrap());
    builder.preparation_limit(NonZeroUsize::new(3).unwrap());
    register_store(&mut builder, "store", "ready");
    let kernel = builder.build();
    let compact = ScopeLimits {
        preparations: NonZeroUsize::MIN,
        concurrent_calls: Some(NonZeroUsize::MIN),
        background_tasks: NonZeroUsize::MIN,
        retired_assemblies: NonZeroUsize::MIN,
        ..ScopeLimits::default()
    };
    let full = ScopeLimits {
        concurrent_calls: NonZeroUsize::new(2),
        ..ScopeLimits::default()
    };
    kernel.open_scope("compact", compact).unwrap();
    kernel.open_scope("full", full).unwrap();
    assert_eq!(kernel.scope_limits("full"), Some(full));
    assert_eq!(
        kernel.open_scope("compact", full),
        Err(OpenScopeError::NameInUse("compact".into()))
    );
    assert_eq!(
        kernel.open_scope("third", full),
        Err(OpenScopeError::ScopeLimit(2))
    );

    let selected = ["store"];
    let compact_candidate = kernel.prepare("compact", &selected).unwrap();
    assert!(matches!(
        kernel.prepare("compact", &selected),
        Err(PrepareError::ScopePreparationLimit { scope, limit: 1 }) if scope == "compact"
    ));
    let full_candidate = kernel.prepare("full", &selected).unwrap();
    let other_full_candidate = kernel.prepare("full", &selected).unwrap();
    assert_eq!(kernel.scope_usage("compact").unwrap().preparations, 1);
    assert_eq!(kernel.scope_usage("full").unwrap().preparations, 2);
    assert!(matches!(
        kernel.prepare("full", &selected),
        Err(PrepareError::PreparationLimit(3))
    ));
    drop(compact_candidate);
    drop(other_full_candidate);
    assert_eq!(kernel.scope_limits("compact"), Some(compact));
    assert_eq!(kernel.scope_usage("compact").unwrap().preparations, 0);
    assert_eq!(kernel.scope_usage("full").unwrap().preparations, 1);
    kernel.commit(full_candidate).unwrap();
    kernel
        .commit(kernel.prepare("compact", &selected).unwrap())
        .unwrap();

    let compact_store = kernel.service::<Store>("compact").unwrap();
    let full_store = kernel.service::<Store>("full").unwrap();
    assert_eq!(
        compact_store
            .call(|_, _| compact_store.call(|_, _| ()))
            .unwrap(),
        Err(CallError::ScopeCallLimit(1))
    );
    assert_eq!(
        full_store
            .call(|_, _| full_store.call(|value, _| value.clone()))
            .unwrap(),
        Ok("ready".into())
    );

    let (finish, done) = mpsc::channel();
    compact_store
        .call(|_, context| {
            context.spawn_task("holds slot", move |_| {
                done.recv_timeout(Duration::from_secs(5))?;
                Ok(())
            })
        })
        .unwrap()
        .unwrap();
    assert_eq!(
        compact_store
            .call(|_, context| context.spawn_task("extra", |_| Ok(())))
            .unwrap(),
        Err(CallError::TaskLimit(1))
    );
    full_store
        .call(|_, context| context.spawn_task("independent", |_| Ok(())))
        .unwrap()
        .unwrap();
    finish.send(()).unwrap();

    let replace = |scope| kernel.commit(kernel.prepare(scope, &selected).unwrap());
    assert_eq!(replace("compact"), Ok(2));
    assert_eq!(
        replace("compact"),
        Err(CommitError::RetirementBacklog {
            pending: 1,
            limit: 1
        })
    );
    assert_eq!(replace("full"), Ok(2));
    assert_eq!(replace("full"), Ok(3));

    kernel.close_scope("compact");
    let usage = kernel.scope_usage("compact").unwrap();
    assert_eq!(usage.phase, ScopePhase::Closing);
    assert_eq!(usage.retirements, 2);
    assert_eq!(
        kernel.open_scope("compact", full),
        Err(OpenScopeError::NameInUse("compact".into()))
    );
    let report = kernel
        .collect_scope_retired("compact", Duration::from_secs(5))
        .unwrap();
    assert_eq!(report.closed_scopes.len(), 1);
    assert_eq!(kernel.scope_limits("compact"), None);
    assert_eq!(kernel.scope_usage("compact"), None);
    kernel.open_scope("compact", full).unwrap();
    assert_eq!(kernel.scope_limits("compact"), Some(full));
    let usage = kernel.scope_usage("compact").unwrap();
    assert_eq!(usage.phase, ScopePhase::Open);
    assert_eq!(usage.revision, 0);
    assert_eq!(usage.lifecycle_events, 0);
    assert_eq!(kernel.status("full").revision, 3);
}

#[test]
fn instance_limits_charge_reservations_and_draining_instances_once() {
    let (entered, cleanup_started) = mpsc::channel();
    let (resume, release) = mpsc::channel();
    let release = Arc::new(Mutex::new(release));
    let starts = Arc::new(AtomicUsize::new(0));
    let mut builder = KernelBuilder::new();
    builder.kernel_instance_limit(NonZeroUsize::new(3).unwrap());
    builder
        .register(Manifest::new("old").provides::<Store>(1), move |ctx| {
            let entered = entered.clone();
            let release = release.clone();
            ctx.defer(move |_| {
                entered.send(())?;
                release
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))?;
                Ok(())
            });
            ctx.publish::<Store>(Box::new("old value".into()))
        })
        .unwrap();
    let replacement_starts = starts.clone();
    builder
        .register(
            Manifest::new("replacement").provides::<Store>(1),
            move |ctx| {
                replacement_starts.fetch_add(1, Ordering::Relaxed);
                ctx.publish::<Store>(Box::new("new value".into()))
            },
        )
        .unwrap();
    let extra_starts = starts.clone();
    builder
        .register(Manifest::new("extra"), move |_| {
            extra_starts.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
    register_store(&mut builder, "other-store", "independent");

    let kernel = Arc::new(builder.build());
    kernel
        .open_scope(
            "compact",
            ScopeLimits {
                component_instances: NonZeroUsize::new(2),
                ..ScopeLimits::default()
            },
        )
        .unwrap();
    let selected = ["old"];
    kernel
        .commit(kernel.prepare("compact", &selected).unwrap())
        .unwrap();
    assert_eq!(
        kernel.scope_usage("compact").unwrap().component_instances,
        1
    );
    assert!(matches!(
        kernel.prepare("compact", &["replacement", "extra"]),
        Err(PrepareError::ScopeInstanceLimit { scope, limit: 2, requested: 2 })
            if scope == "compact"
    ));
    assert_eq!(starts.load(Ordering::Relaxed), 0);

    let private = kernel.prepare("compact", &["old", "extra"]).unwrap();
    assert_eq!(
        kernel.scope_usage("compact").unwrap().component_instances,
        2
    );
    assert!(matches!(
        kernel.prepare("compact", &["replacement"]),
        Err(PrepareError::ScopeInstanceLimit {
            limit: 2,
            requested: 1,
            ..
        })
    ));
    kernel
        .commit(kernel.prepare("full", &["other-store"]).unwrap())
        .unwrap();
    let with_extra = ["other-store", "extra"];
    assert!(matches!(
        kernel.prepare("full", &with_extra),
        Err(PrepareError::KernelInstanceLimit {
            limit: 3,
            requested: 1
        })
    ));
    assert_eq!(kernel.scope_usage("full").unwrap().component_instances, 1);
    assert_eq!(starts.load(Ordering::Relaxed), 1);
    // An unchanged candidate only holds an additional reference to the instance.
    drop(kernel.prepare("full", &["other-store"]).unwrap());
    drop(private);
    assert_eq!(
        kernel.scope_usage("compact").unwrap().component_instances,
        1
    );

    let old = kernel.service::<Store>("compact").unwrap();
    let mut call = Box::pin(old.call_async(|_, _| Box::pin(pending::<()>())));
    assert!(
        call.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    kernel
        .commit(kernel.prepare("compact", &["replacement"]).unwrap())
        .unwrap();
    assert_eq!(
        kernel.scope_usage("compact").unwrap().component_instances,
        2
    );
    let report = kernel
        .collect_scope_retired("compact", Duration::ZERO)
        .unwrap();
    assert_eq!(report.pending_retirements[0].active_calls, 1);
    assert!(matches!(
        kernel.prepare("full", &with_extra),
        Err(PrepareError::KernelInstanceLimit {
            limit: 3,
            requested: 1
        })
    ));
    drop(call);

    let collecting = kernel.clone();
    let cleanup = std::thread::spawn(move || {
        collecting
            .collect_scope_retired("compact", Duration::ZERO)
            .unwrap()
    });
    cleanup_started
        .recv_timeout(Duration::from_secs(5))
        .unwrap();
    assert_eq!(
        kernel.scope_usage("compact").unwrap().component_instances,
        2
    );
    assert!(matches!(
        kernel.prepare("full", &with_extra),
        Err(PrepareError::KernelInstanceLimit {
            limit: 3,
            requested: 1
        })
    ));
    resume.send(()).unwrap();
    let report = cleanup.join().unwrap();
    assert_eq!(report.pending, 0);
    assert!(report.cleaned[0].failures.is_empty());
    assert_eq!(
        kernel.scope_usage("compact").unwrap().component_instances,
        1
    );
    assert_eq!(starts.load(Ordering::Relaxed), 2);
    kernel
        .commit(kernel.prepare("full", &with_extra).unwrap())
        .unwrap();
    assert_eq!(kernel.scope_usage("full").unwrap().component_instances, 2);
}

#[test]
fn startup_failure_releases_unused_instance_reservations_and_cleaned_instances() {
    let cleaned = Arc::new(AtomicBool::new(false));
    let observed_cleanup = cleaned.clone();
    let mut builder = KernelBuilder::new();
    let limit = NonZeroUsize::new(3).unwrap();
    builder
        .scope_instance_limit(limit)
        .kernel_instance_limit(limit);
    register_store(&mut builder, "provider", "value");
    builder
        .register(
            Manifest::new("broken")
                .requires::<Store>(1)
                .provides::<View>(1),
            move |ctx| {
                let observed_cleanup = observed_cleanup.clone();
                ctx.defer(move |_| {
                    observed_cleanup.store(true, Ordering::Relaxed);
                    Err("broken component cleanup failed".into())
                });
                Err("startup failed".into())
            },
        )
        .unwrap();
    builder
        .register(Manifest::new("consumer").requires::<View>(1), |_| {
            panic!("a consumer of a failed component must not start");
        })
        .unwrap();
    builder
        .register(Manifest::new("idle-a"), |_| Ok(()))
        .unwrap();
    builder
        .register(Manifest::new("idle-b"), |_| Ok(()))
        .unwrap();
    let kernel = builder.build();
    assert!(matches!(
        kernel.prepare("device", &["provider", "broken", "consumer"]),
        Err(PrepareError::Component { id: "broken", cleanup, .. }) if cleanup.len() == 1
    ));
    assert!(cleaned.load(Ordering::Relaxed));
    let healthy = kernel
        .prepare("device", &["provider", "idle-a", "idle-b"])
        .unwrap();
    assert_eq!(
        kernel.scope_limits("device").unwrap().component_instances,
        Some(limit)
    );
    assert_eq!(kernel.scope_usage("device").unwrap().component_instances, 3);
    drop(healthy);
    assert!(kernel.scope_usage("device").is_none());
}

#[test]
fn scope_retirement_excludes_other_ready_or_running_cleanups() {
    let timeout = Duration::from_secs(5);
    let (entered, ready) = mpsc::channel();
    let (finish, finishing) = mpsc::channel();
    let finishing = Arc::new(Mutex::new(finishing));
    let mut builder = KernelBuilder::new();
    builder
        .register(Manifest::new("slow"), move |ctx| {
            let entered = entered.clone();
            let finishing = finishing.clone();
            ctx.defer(move |_| {
                entered.send(())?;
                finishing.lock().unwrap().recv_timeout(timeout)?;
                Ok(())
            });
            Ok(())
        })
        .unwrap();
    register_store(&mut builder, "fast", "ready");
    let kernel = builder.build();
    assert!(
        kernel
            .collect_scope_retired("absent", Duration::ZERO)
            .is_none()
    );

    kernel
        .commit(kernel.prepare("a-slow", &["slow"]).unwrap())
        .unwrap();
    kernel
        .commit(kernel.prepare("b-fast", &["fast"]).unwrap())
        .unwrap();
    let uncommitted = kernel.prepare("c-empty", &[]).unwrap();
    for scope in ["a-slow", "b-fast", "c-empty"] {
        kernel.close_scope(scope);
    }
    drop(uncommitted);
    let fast = kernel
        .collect_scope_retired("b-fast", Duration::ZERO)
        .unwrap();
    assert_eq!(fast.pending, 0);
    assert_eq!(fast.cleaned.len(), 1);
    assert_eq!(fast.cleaned[0].scope, "b-fast");
    assert_eq!(fast.closed_scopes.len(), 1);
    assert_eq!(fast.closed_scopes[0].scope, "b-fast");
    assert_eq!(ready.try_recv(), Err(mpsc::TryRecvError::Empty));
    assert!(matches!(
        kernel.prepare("c-empty", &[]),
        Err(PrepareError::ScopeClosing(_))
    ));

    std::thread::scope(|threads| {
        let slow = threads.spawn(|| {
            kernel
                .collect_scope_retired("a-slow", Duration::ZERO)
                .unwrap()
        });
        ready.recv_timeout(timeout).unwrap();

        kernel
            .commit(kernel.prepare("b-fast", &["fast"]).unwrap())
            .unwrap();
        kernel.close_scope("b-fast");
        let fast = kernel
            .collect_scope_retired("b-fast", Duration::ZERO)
            .unwrap();
        assert_eq!(fast.cleaned.len(), 1);
        assert_eq!(fast.closed_scopes.len(), 1);
        assert_eq!(fast.closed_scopes[0].scope, "b-fast");
        assert!(kernel.registry("a-slow").is_some());

        finish.send(()).unwrap();
        let slow = slow.join().unwrap();
        assert_eq!(slow.cleaned.len(), 1);
        assert!(slow.cleaned[0].failures.is_empty());
        assert_eq!(slow.closed_scopes.len(), 1);
        assert_eq!(slow.closed_scopes[0].scope, "a-slow");
    });

    let remaining = kernel.collect_retired(Duration::ZERO);
    assert_eq!(remaining.closed_scopes.len(), 1);
    assert_eq!(remaining.closed_scopes[0].scope, "c-empty");
}

#[test]
fn retirement_backlog_blocks_only_changes_in_the_affected_scope() {
    let mut builder = KernelBuilder::new();
    builder.retirement_limit(std::num::NonZeroUsize::MIN);
    register_store(&mut builder, "old", "old");
    register_store(&mut builder, "current", "current");
    let kernel = builder.build();
    kernel
        .commit(kernel.prepare("main", &["old"]).unwrap())
        .unwrap();
    kernel
        .commit(kernel.prepare("main", &["current"]).unwrap())
        .unwrap();
    let current = kernel.service::<Store>("main").unwrap();

    let next = kernel.prepare("main", &["old"]).unwrap();
    assert_eq!(
        kernel.commit(next),
        Err(CommitError::RetirementBacklog {
            pending: 1,
            limit: 1
        })
    );
    assert_eq!(kernel.status("main").revision, 2);
    assert_eq!(current.call(|value, _| value.clone()), Ok("current".into()));
    assert_eq!(
        kernel.commit(kernel.prepare("other", &["old"]).unwrap()),
        Ok(1)
    );

    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);
    assert_eq!(
        kernel.commit(kernel.prepare("main", &["old"]).unwrap()),
        Ok(3)
    );
}

#[test]
fn unrelated_switch_preserves_instance_handle_and_accounted_background_work() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let mut builder = KernelBuilder::new();
    builder.task_limit(std::num::NonZeroUsize::MIN);
    let observed = log.clone();
    builder
        .register(Manifest::new("store").provides::<Store>(1), move |ctx| {
            let log = observed.clone();
            ctx.defer(move |_| {
                log.lock().unwrap().push("store cleaned");
                Ok(())
            });
            ctx.publish::<Store>(Box::new("retained".into()))
        })
        .unwrap();
    let observed = log.clone();
    builder
        .register(
            Manifest::new("view")
                .requires::<Store>(1)
                .provides::<View>(0),
            move |ctx| {
                observed.lock().unwrap().push("view started");
                let log = observed.clone();
                ctx.defer(move |ctx| {
                    assert_eq!(
                        ctx.with_dependency::<Store, _>(|value, _| value.clone())?,
                        "retained"
                    );
                    log.lock().unwrap().push("view cleaned");
                    Ok(())
                });
                ctx.publish::<View>(Box::new(17))
            },
        )
        .unwrap();
    let observed = log.clone();
    builder
        .register(Manifest::new("unrelated"), move |ctx| {
            let log = observed.clone();
            ctx.defer(move |_| {
                log.lock().unwrap().push("unrelated cleaned");
                Ok(())
            });
            Ok(())
        })
        .unwrap();
    let kernel = builder.build();
    kernel
        .commit(
            kernel
                .prepare("scope", &["store", "view", "unrelated"])
                .unwrap(),
        )
        .unwrap();
    let handle = kernel.service::<View>("scope").unwrap();
    let (probe, check) = mpsc::channel();
    let (observation, observed) = mpsc::channel();
    let (finish, done) = mpsc::channel();
    let timeout = Duration::from_secs(5);
    handle
        .call(|_, ctx| {
            ctx.spawn_task("retained task", move |signal| {
                check.recv_timeout(timeout)?;
                observation.send(signal.is_cancelled())?;
                observation.send(signal.wait(timeout))?;
                done.recv_timeout(timeout)?;
                Err("retained failure".into())
            })
        })
        .unwrap()
        .unwrap();

    kernel
        .commit(kernel.prepare("scope", &["store", "view"]).unwrap())
        .unwrap();
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);
    assert_eq!(handle.call(|value, _| *value), Ok(17));
    assert_eq!(*log.lock().unwrap(), ["view started", "unrelated cleaned"]);
    assert_eq!(
        handle
            .call(|_, ctx| ctx.spawn_task("over scope budget", |_| Ok(())))
            .unwrap(),
        Err(CallError::TaskLimit(1))
    );
    probe.send(()).unwrap();
    assert!(!observed.recv_timeout(timeout).unwrap());

    kernel
        .commit(kernel.prepare("scope", &[]).unwrap())
        .unwrap();
    assert!(observed.recv_timeout(timeout).unwrap());
    assert_eq!(handle.call(|value, _| *value), Err(CallError::Retired));
    let pending = kernel.collect_retired(Duration::ZERO);
    assert_eq!(pending.pending, 1);
    assert_eq!(
        pending.pending_retirements[0].tasks[0].name,
        "retained task"
    );
    assert_eq!(*log.lock().unwrap(), ["view started", "unrelated cleaned"]);
    finish.send(()).unwrap();
    let cleaned = kernel.collect_retired(timeout);
    assert_eq!(cleaned.pending, 0);
    assert_eq!(cleaned.cleaned[0].revision, 2);
    assert_eq!(
        cleaned.cleaned[0].task_failures[0].reason,
        "retained failure"
    );
    assert_eq!(
        *log.lock().unwrap(),
        [
            "view started",
            "unrelated cleaned",
            "view cleaned",
            "store cleaned"
        ]
    );
}

#[test]
fn stale_candidate_releases_shared_dependency_after_its_own_cleanup() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let observed = log.clone();
    let mut builder = KernelBuilder::new();
    builder
        .register(Manifest::new("store").provides::<Store>(1), move |ctx| {
            let log = observed.clone();
            ctx.defer(move |_| {
                log.lock().unwrap().push("store");
                Ok(())
            });
            ctx.publish::<Store>(Box::new("shared".into()))
        })
        .unwrap();
    let observed = log.clone();
    builder
        .register(Manifest::new("new").requires::<Store>(1), move |ctx| {
            let log = observed.clone();
            ctx.defer(move |ctx| {
                let value = ctx.with_dependency::<Store, _>(|value, _| value.clone())?;
                assert_eq!(value, "shared");
                log.lock().unwrap().push("new");
                Ok(())
            });
            Ok(())
        })
        .unwrap();
    let kernel = builder.build();
    kernel
        .commit(kernel.prepare("scope", &["store"]).unwrap())
        .unwrap();
    let candidate = kernel.prepare("scope", &["store", "new"]).unwrap();
    kernel
        .commit(kernel.prepare("scope", &[]).unwrap())
        .unwrap();
    let pending = kernel.collect_retired(Duration::ZERO);
    assert_eq!(pending.pending, 1);
    assert_eq!(
        pending.pending_retirements[0].retained_components,
        ["store"]
    );
    assert!(log.lock().unwrap().is_empty());
    assert!(matches!(
        kernel.commit(candidate),
        Err(CommitError::Stale { .. })
    ));
    assert_eq!(*log.lock().unwrap(), ["new"]);
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);
    assert_eq!(*log.lock().unwrap(), ["new", "store"]);
}

#[test]
fn capacity_counts_startup_until_candidate_cleanup_finishes() {
    let mut builder = KernelBuilder::new();
    builder.scope_limit(NonZeroUsize::MIN);
    builder.preparation_limit(NonZeroUsize::MIN);
    builder.scope_preparation_limit(NonZeroUsize::MIN);
    let (entered, ready) = mpsc::channel();
    let (continue_start, resume) = mpsc::channel();
    let (cleanup_entered, cleanup_ready) = mpsc::channel();
    let (continue_cleanup, cleanup_resume) = mpsc::channel();
    let resume = Mutex::new(resume);
    let cleanup_resume = Mutex::new(Some(cleanup_resume));
    let timeout = Duration::from_secs(5);
    builder
        .register(Manifest::new("slow"), move |ctx| {
            let cleanup_resume = cleanup_resume.lock().unwrap().take().unwrap();
            let cleanup_entered = cleanup_entered.clone();
            ctx.defer(move |_| {
                cleanup_entered.send(())?;
                cleanup_resume.recv_timeout(timeout)?;
                Ok(())
            });
            entered.send(())?;
            resume.lock().unwrap().recv_timeout(timeout)?;
            Err("startup failure".into())
        })
        .unwrap();
    let kernel = Arc::new(builder.build());
    let worker_kernel = kernel.clone();
    let worker = std::thread::spawn(move || worker_kernel.prepare("main", &["slow"]));
    ready.recv_timeout(timeout).unwrap();
    assert!(matches!(
        kernel.prepare("main", &[]),
        Err(PrepareError::ScopePreparationLimit { limit: 1, .. })
    ));
    assert!(matches!(
        kernel.prepare("other", &[]),
        Err(PrepareError::PreparationLimit(1))
    ));
    continue_start.send(()).unwrap();
    cleanup_ready.recv_timeout(timeout).unwrap();
    assert!(matches!(
        kernel.prepare("other", &[]),
        Err(PrepareError::PreparationLimit(1))
    ));
    continue_cleanup.send(()).unwrap();
    assert!(matches!(
        worker.join().unwrap(),
        Err(PrepareError::Component { id: "slow", .. })
    ));

    let unused = kernel.prepare("other", &[]).unwrap();
    drop(unused);
    assert_eq!(kernel.commit(kernel.prepare("main", &[]).unwrap()), Ok(1));
}

#[test]
fn newer_commit_stops_following_startups_and_reports_interrupted_cleanup() {
    const RESOURCE: &str = "device.stage";
    let timeout = Duration::from_secs(5);
    let (entered, ready) = mpsc::channel();
    let (continue_start, resume) = mpsc::channel();
    let resume = Mutex::new(resume);
    let continued = Arc::new(AtomicBool::new(false));
    let activated = Arc::new(AtomicBool::new(false));
    let mut builder = KernelBuilder::new();
    builder.task_limit(NonZeroUsize::MIN);
    register_store(&mut builder, "winner", "available");
    let task_ran = activated.clone();
    builder
        .register(
            Manifest::new("slow")
                .provides::<Store>(1)
                .reserves_exclusively(RESOURCE),
            move |ctx| {
                ctx.defer(|_| Err("device reset failed".into()));
                let task_ran = task_ran.clone();
                ctx.spawn_on_activation("private work", move |_| {
                    task_ran.store(true, Ordering::Relaxed);
                    Ok(())
                })?;
                entered.send(())?;
                resume.lock().unwrap().recv_timeout(timeout)?;
                ctx.publish::<Store>(Box::new("private".into()))
            },
        )
        .unwrap();
    let dependent_started = continued.clone();
    builder
        .register(Manifest::new("dependent").requires::<Store>(1), move |_| {
            dependent_started.store(true, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
    builder
        .register(Manifest::new("new-setting"), |_| Ok(()))
        .unwrap();
    let kernel = builder.build();
    assert_eq!(
        kernel.commit(kernel.prepare("main", &["winner"]).unwrap()),
        Ok(1)
    );

    std::thread::scope(|threads| {
        let worker = threads.spawn(|| kernel.prepare("main", &["slow", "dependent"]));
        ready.recv_timeout(timeout).unwrap();
        assert_eq!(
            kernel.commit(kernel.prepare("main", &["winner", "new-setting"]).unwrap()),
            Ok(2)
        );
        continue_start.send(()).unwrap();
        let Err(PrepareError::Interrupted { cause, cleanup }) = worker.join().unwrap() else {
            panic!("expected stale preparation with a cleanup failure");
        };
        assert_eq!(
            *cause,
            PrepareError::Stale {
                expected: 1,
                current: 2
            }
        );
        assert_eq!(
            cleanup,
            [CleanupFailure {
                component: "slow",
                reason: "device reset failed".into()
            }]
        );
    });
    assert!(!continued.load(Ordering::Relaxed));
    assert!(!activated.load(Ordering::Relaxed));
    assert!(kernel.exclusive_resource_failure(RESOURCE).is_some());
    let current = kernel.service::<Store>("main").unwrap();
    assert_eq!(current.call(|store, _| store.clone()).unwrap(), "available");
    current
        .call(|_, context| context.spawn_task("reused task slot", |_| Ok(())))
        .unwrap()
        .unwrap();
    assert_eq!(kernel.status("main").revision, 2);
    kernel.close_scope("main");
    assert_eq!(
        kernel
            .collect_scope_retired("main", timeout)
            .unwrap()
            .pending,
        0
    );
}

#[test]
fn host_cancellation_wakes_startup_and_rolls_back_only_its_candidate() {
    let (entered, started) = mpsc::channel();
    let cleanup_ran = Arc::new(AtomicBool::new(false));
    let activation_ran = Arc::new(AtomicBool::new(false));
    let follower_ran = Arc::new(AtomicBool::new(false));
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "store", "still serving");
    let cleaned = cleanup_ran.clone();
    let activated = activation_ran.clone();
    builder
        .register(Manifest::new("slow").provides::<Store>(1), move |ctx| {
            let cleaned = cleaned.clone();
            ctx.defer(move |_| {
                cleaned.store(true, Ordering::Relaxed);
                Err("startup cleanup failed".into())
            });
            let activated = activated.clone();
            ctx.spawn_on_activation("staged work", move |_| {
                activated.store(true, Ordering::Relaxed);
                Ok(())
            })?;
            assert!(!ctx.preparation_cancelled());
            entered.send(())?;
            assert!(ctx.wait_for_preparation_cancellation(Duration::from_secs(5)));
            assert!(ctx.preparation_cancelled());
            Err("component ended its cancelled startup".into())
        })
        .unwrap();
    let reached = follower_ran.clone();
    builder
        .register(Manifest::new("follower").requires::<Store>(1), move |_| {
            reached.store(true, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
    let kernel = Arc::new(builder.build());
    kernel
        .commit(kernel.prepare("device", &["store"]).unwrap())
        .unwrap();
    let handle = kernel.service::<Store>("device").unwrap();
    let (_, mut events) = kernel.subscribe("device");

    let control = PreparationCancellation::new();
    let preparing = kernel.clone();
    let signal = control.clone();
    let worker = std::thread::spawn(move || {
        let selected = [
            ComponentSelection::new("slow"),
            ComponentSelection::new("follower"),
        ];
        preparing.prepare_configured_cancellable("device", &selected, &signal)
    });
    started.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(kernel.scope_usage("device").unwrap().component_instances, 3);
    assert_eq!(kernel.scope_usage("device").unwrap().managed_tasks, 1);
    assert!(matches!(
        kernel.prepare_configured_cancellable("unrelated", &[], &control),
        Err(PrepareError::CancellationAlreadyUsed)
    ));
    assert_eq!(
        handle.call(|value, _| value.clone()),
        Ok("still serving".into())
    );
    assert!(control.cancel());
    assert!(!control.cancel());
    let Err(PrepareError::Interrupted { cause, cleanup }) = worker.join().unwrap() else {
        panic!("cancellation must report failed cleanup");
    };
    assert_eq!(*cause, PrepareError::Cancelled);
    assert_eq!(
        cleanup,
        [CleanupFailure {
            component: "slow",
            reason: "startup cleanup failed".into()
        }]
    );
    assert!(cleanup_ran.load(Ordering::Relaxed));
    assert!(!activation_ran.load(Ordering::Relaxed));
    assert!(!follower_ran.load(Ordering::Relaxed));
    let usage = kernel.scope_usage("device").unwrap();
    assert_eq!(
        (
            usage.revision,
            usage.preparations,
            usage.component_instances,
            usage.managed_tasks
        ),
        (1, 0, 1, 0)
    );
    assert_eq!(
        handle.call(|value, _| value.clone()),
        Ok("still serving".into())
    );
    assert_eq!(
        kernel.poll_events(&mut events).unwrap(),
        EventBatch::Events(Vec::new())
    );
}

#[test]
fn cancelled_ready_preview_reports_cleanup_and_keeps_the_published_services() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "store", "before");
    let owner = Arc::new(Mutex::new(Weak::<Kernel>::new()));
    let observer = owner.clone();
    builder
        .register(
            Manifest::new("candidate").provides::<Store>(1),
            move |ctx| {
                let observer = observer.clone();
                ctx.defer(move |_| {
                    let kernel = observer.lock().unwrap().upgrade().unwrap();
                    assert_eq!(kernel.status("device").revision, 1);
                    Err("deferred cleanup failed".into())
                });
                ctx.publish::<Store>(Box::new("candidate".into()))
            },
        )
        .unwrap();
    let kernel = Arc::new(builder.build());
    *owner.lock().unwrap() = Arc::downgrade(&kernel);
    kernel
        .commit(kernel.prepare("device", &["store"]).unwrap())
        .unwrap();
    let live = kernel.service::<Store>("device").unwrap();
    let snapshot = kernel.registry("device").unwrap();
    let selection = [ComponentSelection::new("candidate")];
    let pre_cancelled = PreparationCancellation::new();
    assert!(pre_cancelled.cancel());
    assert!(matches!(
        kernel.prepare_configured_cancellable("device", &selection, &pre_cancelled),
        Err(PrepareError::Cancelled)
    ));
    assert_eq!(kernel.scope_usage("device").unwrap().component_instances, 1);
    let control = PreparationCancellation::new();
    let preview = kernel.preview_configured_at(&snapshot, &selection).unwrap();
    let prepared = kernel
        .prepare_preview_cancellable(preview, &control)
        .unwrap();
    assert!(control.cancel());
    assert_eq!(
        kernel.commit(prepared),
        Err(CommitError::Cancelled {
            cleanup: vec![CleanupFailure {
                component: "candidate",
                reason: "deferred cleanup failed".into()
            }]
        })
    );
    assert_eq!(live.call(|data, _| data.clone()), Ok("before".into()));
    assert_eq!(kernel.scope_usage("device").unwrap().component_instances, 1);
    assert!(matches!(
        kernel.prepare_configured_cancellable("device", &selection, &control),
        Err(PrepareError::Cancelled)
    ));
}

#[test]
fn async_native_startup_uses_private_dependencies_and_typed_configuration() {
    let starts = Arc::new(AtomicUsize::new(0));
    let observed = starts.clone();
    let mut builder = KernelBuilder::new();
    builder
        .register(Manifest::new("store").provides::<Store>(1), move |ctx| {
            observed.fetch_add(1, Ordering::Relaxed);
            ctx.publish::<Store>(Box::new("private".into()))
        })
        .unwrap();
    let kernel = builder.build();
    let ready = Arc::new(AtomicBool::new(false));
    let available = ready.clone();
    let mut batch = ComponentBatch::new();
    batch
        .register_configured_async(
            Manifest::new("reader")
                .requires::<Store>(1)
                .provides::<View>(1),
            move |ctx, extra: &usize| {
                let available = available.clone();
                Box::pin(async move {
                    let length = ctx
                        .with_dependency_async::<Store, _>(move |store, _| {
                            Box::pin(async move {
                                poll_fn(|_| {
                                    if available.load(Ordering::Relaxed) {
                                        Poll::Ready(())
                                    } else {
                                        Poll::Pending
                                    }
                                })
                                .await;
                                store.len()
                            })
                        })
                        .await?;
                    ctx.publish::<View>(Box::new(length + *extra))
                })
            },
        )
        .unwrap();
    kernel.register_components(batch).unwrap();
    kernel.open_scope("device", ScopeLimits::default()).unwrap();
    let selection = [
        ComponentSelection::new("store"),
        ComponentSelection::configured("reader", 2usize),
    ];
    assert!(matches!(
        kernel.prepare_configured("device", &selection),
        Err(PrepareError::AsyncStartupRequired("reader"))
    ));
    assert_eq!(starts.load(Ordering::Relaxed), 0);
    let preview = kernel
        .preview_configured_at(&kernel.registry("device").unwrap(), &selection)
        .unwrap();
    fn require_send<T: Send>(value: T) -> T {
        value
    }
    let wakes = Arc::new(StartupWake::default());
    let waker = Waker::from(wakes.clone());
    let mut context = Context::from_waker(&waker);
    let mut preparing = Box::pin(require_send(kernel.prepare_preview_async(preview, None)));
    assert!(preparing.as_mut().poll(&mut context).is_pending());
    assert_eq!(starts.load(Ordering::Relaxed), 1);
    assert!(kernel.service::<Store>("device").is_none());
    assert!(matches!(
        kernel.unregister_components(&["reader"]),
        Err(UnregisterError::InUse {
            component: "reader",
            ..
        })
    ));
    ready.store(true, Ordering::Relaxed);
    let Poll::Ready(Ok(prepared)) = preparing.as_mut().poll(&mut context) else {
        panic!("expected all selected factories to be ready");
    };
    assert_eq!(Arc::strong_count(&wakes), 2);
    assert!(kernel.service::<View>("device").is_none());
    assert_eq!(kernel.commit(prepared), Ok(1));
    assert_eq!(wakes.count.load(Ordering::Relaxed), 0);
    let reader = kernel.service::<View>("device").unwrap();
    assert_eq!(reader.call(|value, _| *value), Ok(9));

    let retained = kernel.prepare_configured("device", &selection).unwrap();
    assert_eq!(kernel.commit(retained), Ok(2));
    assert_eq!(reader.call(|value, _| *value), Ok(9));
    assert_eq!(starts.load(Ordering::Relaxed), 1);
}

#[derive(Default)]
struct StartupWake {
    kernel: Weak<Kernel>,
    count: AtomicUsize,
}

impl Wake for StartupWake {
    fn wake(self: Arc<Self>) {
        if let Some(kernel) = self.kernel.upgrade() {
            let _ = kernel.status("device");
        }
        self.count.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn suspended_async_startup_disposes_its_future_before_private_cleanup() {
    struct ReadUntilDrop<'a> {
        borrowed: &'a str,
        log: Arc<Mutex<Vec<&'static str>>>,
        panic_on_drop: bool,
    }
    impl Drop for ReadUntilDrop<'_> {
        fn drop(&mut self) {
            assert_eq!(self.borrowed, "private dependency");
            self.log.lock().unwrap().push("future dropped");
            assert!(!self.panic_on_drop, "readiness future destructor failed");
        }
    }
    for (reason, panic_on_drop) in [
        ("cancel", true),
        ("drop", false),
        ("drop", true),
        ("stale", false),
        ("close", false),
    ] {
        let log = Arc::new(Mutex::new(Vec::new()));
        let lookup = Arc::new(Mutex::new(Weak::<Kernel>::new()));
        let polls = Arc::new(AtomicUsize::new(0));
        let mut builder = KernelBuilder::new();
        let store_log = log.clone();
        builder
            .register(Manifest::new("store").provides::<Store>(1), move |ctx| {
                let store_log = store_log.clone();
                ctx.defer(move |_| {
                    store_log.lock().unwrap().push("dependency cleanup");
                    Ok(())
                });
                ctx.publish::<Store>(Box::new("private dependency".into()))
            })
            .unwrap();
        let worker_log = log.clone();
        let worker_lookup = lookup.clone();
        let worker_polls = polls.clone();
        builder
            .register_async(
                Manifest::new("worker")
                    .requires::<Store>(1)
                    .reserves_exclusively("readiness"),
                move |ctx| {
                    let worker_log = worker_log.clone();
                    let worker_lookup = worker_lookup.clone();
                    let worker_polls = worker_polls.clone();
                    Box::pin(async move {
                        let cleanup_log = worker_log.clone();
                        ctx.defer(move |ctx| {
                            let kernel = worker_lookup.lock().unwrap().upgrade().unwrap();
                            let usage = kernel.scope_usage("device").unwrap();
                            assert_eq!((usage.managed_tasks, usage.component_instances), (0, 2));
                            ctx.with_dependency::<Store, _>(|store, _| {
                                assert_eq!(store, "private dependency")
                            })?;
                            cleanup_log.lock().unwrap().push("worker cleanup");
                            if reason == "cancel" {
                                return Err("late cleanup failure".into());
                            }
                            Ok(())
                        });
                        ctx.spawn_on_activation("pending activation", |_| {
                            panic!("private activation must never run");
                        })?;
                        ctx.with_dependency_async::<Store, _>(move |store, _| {
                            Box::pin(async move {
                                let _guard = ReadUntilDrop {
                                    borrowed: store,
                                    log: worker_log,
                                    panic_on_drop,
                                };
                                poll_fn(|_| {
                                    worker_polls.fetch_add(1, Ordering::Relaxed);
                                    Poll::Pending
                                })
                                .await
                            })
                        })
                        .await?
                    })
                },
            )
            .unwrap();
        let kernel = Arc::new(builder.build());
        *lookup.lock().unwrap() = Arc::downgrade(&kernel);
        let selected = [
            ComponentSelection::new("store"),
            ComponentSelection::new("worker"),
        ];
        let control = PreparationCancellation::new();
        let signal = (reason == "cancel").then_some(&control);
        let mut preparing = Box::pin(kernel.prepare_configured_async("device", &selected, signal));
        let wakes = Arc::new(StartupWake {
            kernel: Arc::downgrade(&kernel),
            ..StartupWake::default()
        });
        let waker = Waker::from(wakes.clone());
        let mut context = Context::from_waker(&waker);
        assert!(preparing.as_mut().poll(&mut context).is_pending());
        assert_eq!(polls.load(Ordering::Relaxed), 1);
        assert_eq!(kernel.scope_usage("device").unwrap().managed_tasks, 1);
        assert!(log.lock().unwrap().is_empty());

        let mut competing = Box::pin(kernel.prepare_configured_async("other", &selected, None));
        assert!(matches!(
            competing.as_mut().poll(&mut context),
            Poll::Ready(Err(PrepareError::ExclusiveResourceBusy {
                resource: "readiness",
                ..
            }))
        ));
        match reason {
            "cancel" => {
                assert!(control.cancel());
                assert_eq!(wakes.count.load(Ordering::Relaxed), 1);
                assert!(matches!(
                    preparing.as_mut().poll(&mut context),
                    Poll::Ready(Err(PrepareError::Interrupted { cause, cleanup }))
                        if *cause == PrepareError::Cancelled && cleanup.iter().map(|failure| failure.reason.as_str())
                            .eq(["component panicked: readiness future destructor failed", "late cleanup failure"])
                ));
            }
            "stale" => {
                assert_eq!(kernel.commit(kernel.prepare("device", &[]).unwrap()), Ok(1));
                assert_eq!(wakes.count.load(Ordering::Relaxed), 1);
                assert!(matches!(
                    preparing.as_mut().poll(&mut context),
                    Poll::Ready(Err(PrepareError::Stale {
                        expected: 0,
                        current: 1
                    }))
                ));
            }
            "close" => {
                assert_eq!(
                    kernel.close_scope("device"),
                    ScopeClosure::Draining {
                        preparations: 1,
                        retirements: 0
                    }
                );
                assert_eq!(wakes.count.load(Ordering::Relaxed), 1);
                assert!(matches!(
                    preparing.as_mut().poll(&mut context),
                    Poll::Ready(Err(PrepareError::ScopeClosing(scope))) if scope == "device"
                ));
            }
            _ => {}
        }
        drop(preparing);
        assert_eq!(polls.load(Ordering::Relaxed), 1);
        assert_eq!(
            *log.lock().unwrap(),
            ["future dropped", "worker cleanup", "dependency cleanup"]
        );
        assert_eq!(
            kernel
                .scope_usage("device")
                .map(|usage| usage.component_instances)
                .unwrap_or(0),
            0
        );
        if panic_on_drop {
            assert!(kernel.exclusive_resource_failure("readiness").is_some());
        } else {
            assert!(kernel.exclusive_resource_failure("readiness").is_none());
        }
    }
}

#[test]
fn availability_wakes_only_affected_async_startups_even_without_a_revision() {
    let mut builder = KernelBuilder::new();
    for id in ["target", "peer", "unrelated"] {
        builder
            .register_async(Manifest::new(id), |_| Box::pin(pending()))
            .unwrap();
    }
    let kernel = Arc::new(builder.build());
    kernel.open_scope("device", ScopeLimits::default()).unwrap();
    let report = |available| {
        let registry = kernel.registry("device").unwrap();
        let observation = kernel.begin_availability_observation(&registry).unwrap();
        let scope = kernel.report_availability(observation, available).unwrap();
        assert_eq!(scope.revision, 0);
    };
    let target = [ComponentSelection::new("target")];
    let peer = [ComponentSelection::new("peer")];
    let mut target = Box::pin(kernel.prepare_configured_async("device", &target, None));
    let mut peer = Box::pin(kernel.prepare_configured_async("device", &peer, None));
    let latest = Arc::new(StartupWake {
        kernel: Arc::downgrade(&kernel),
        ..StartupWake::default()
    });
    let original = Arc::new(StartupWake::default());
    let unaffected = Arc::new(StartupWake::default());
    let old_waker = Waker::from(original.clone());
    let waker = Waker::from(latest.clone());
    let peer_waker = Waker::from(unaffected.clone());
    assert!(
        target
            .as_mut()
            .poll(&mut Context::from_waker(&old_waker))
            .is_pending()
    );
    assert!(
        target
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert_eq!(Arc::strong_count(&original), 2);
    assert!(
        peer.as_mut()
            .poll(&mut Context::from_waker(&peer_waker))
            .is_pending()
    );

    // Only the unrelated registration is missing from the first report.
    report(&["target", "peer"]);
    report(&["target", "peer"]);
    assert_eq!(latest.count.load(Ordering::Relaxed), 0);
    assert_eq!(unaffected.count.load(Ordering::Relaxed), 0);
    report(&["peer"]);
    assert_eq!(latest.count.load(Ordering::Relaxed), 1);
    assert_eq!(original.count.load(Ordering::Relaxed), 0);
    // Recovery before repoll still invalidates the candidate that saw a loss.
    report(&["target", "peer"]);
    assert_eq!(latest.count.load(Ordering::Relaxed), 1);
    assert_eq!(unaffected.count.load(Ordering::Relaxed), 0);
    assert!(matches!(
        target.as_mut().poll(&mut Context::from_waker(&waker)),
        Poll::Ready(Err(PrepareError::AvailabilityChanged("target")))
    ));
    assert_eq!(kernel.scope_usage("device").unwrap().preparations, 1);

    drop(peer);
    assert_eq!(Arc::strong_count(&unaffected), 2);
    assert_eq!(kernel.scope_usage("device").unwrap().preparations, 0);
    kernel.close_scope("device");
    assert_eq!(unaffected.count.load(Ordering::Relaxed), 0);
}

#[test]
fn availability_changes_during_async_startup_poll_still_schedule_cleanup() {
    struct Scheduled(mpsc::Sender<()>);
    impl Wake for Scheduled {
        fn wake(self: Arc<Self>) {
            let _ = self.0.send(());
        }
    }

    let timeout = Duration::from_secs(5);
    let (poll_entered, entered) = mpsc::channel();
    let (yield_now, allow_yield) = mpsc::channel();
    let allow_yield = Arc::new(Mutex::new(allow_yield));
    let (cleanup_done, cleaned) = mpsc::channel();
    let mut builder = KernelBuilder::new();
    builder
        .register_async(
            Manifest::new("target").reserves_exclusively("device-lock"),
            move |ctx| {
                let poll_entered = poll_entered.clone();
                let allow_yield = allow_yield.clone();
                let cleanup_done = cleanup_done.clone();
                Box::pin(async move {
                    ctx.defer(move |_| {
                        cleanup_done.send(())?;
                        Ok(())
                    });
                    poll_fn(|_| {
                        poll_entered.send(()).unwrap();
                        allow_yield.lock().unwrap().recv_timeout(timeout).unwrap();
                        Poll::Pending
                    })
                    .await
                })
            },
        )
        .unwrap();
    builder
        .register(
            Manifest::new("replacement").reserves_exclusively("device-lock"),
            |_| Ok(()),
        )
        .unwrap();
    let kernel = builder.build();
    kernel.open_scope("device", ScopeLimits::default()).unwrap();
    let registry = kernel.registry("device").unwrap();
    let observation = kernel.begin_availability_observation(&registry).unwrap();

    std::thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let (notify, scheduled) = mpsc::channel();
            let waker = Waker::from(Arc::new(Scheduled(notify)));
            let mut context = Context::from_waker(&waker);
            let selected = [ComponentSelection::new("target")];
            let preparing = kernel.prepare_configured_async("device", &selected, None);
            let mut preparing = std::pin::pin!(preparing);
            assert!(preparing.as_mut().poll(&mut context).is_pending());
            // A passive component never asks for a second poll itself.
            scheduled.recv_timeout(timeout).unwrap();
            assert!(matches!(
                preparing.as_mut().poll(&mut context),
                Poll::Ready(Err(PrepareError::AvailabilityChanged("target")))
            ));
        });

        entered.recv_timeout(timeout).unwrap();
        let status = kernel.report_availability(observation, &[]).unwrap();
        assert_eq!(status.revision, 0);
        let usage = kernel.scope_usage("device").unwrap();
        assert_eq!((usage.preparations, usage.component_instances), (1, 1));
        assert!(matches!(
            kernel.prepare("other", &["replacement"]),
            Err(PrepareError::ExclusiveResourceBusy {
                resource: "device-lock",
                ..
            })
        ));
        assert!(cleaned.try_recv().is_err());
        yield_now.send(()).unwrap();
        worker.join().unwrap();
    });
    cleaned.recv_timeout(timeout).unwrap();
    assert!(entered.try_recv().is_err());
    let usage = kernel.scope_usage("device").unwrap();
    assert_eq!((usage.preparations, usage.component_instances), (0, 0));
    assert!(kernel.prepare("other", &["replacement"]).is_ok());
}

#[test]
fn async_reconcile_withdraws_faults_before_waiting_for_a_private_replacement() {
    let mut builder = KernelBuilder::new();
    register_store(&mut builder, "base", "healthy");
    builder
        .register(Manifest::new("primary").provides::<View>(0), |ctx| {
            ctx.publish::<View>(Box::new(1))
        })
        .unwrap();
    let ready = Arc::new(AtomicBool::new(false));
    let readiness = ready.clone();
    builder
        .register_async(
            Manifest::new("fallback")
                .requires::<Store>(1)
                .provides::<View>(0),
            move |ctx| {
                let readiness = readiness.clone();
                Box::pin(async move {
                    poll_fn(|_| {
                        if readiness.load(Ordering::Relaxed) {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    })
                    .await;
                    let value = ctx.with_dependency::<Store, _>(|value, _| value.len())?;
                    ctx.publish::<View>(Box::new(value))
                })
            },
        )
        .unwrap();
    builder
        .register(Manifest::new("telemetry"), |_| Ok(()))
        .unwrap();
    let kernel = Arc::new(builder.build());
    let initial = kernel.prepare("device", &["base", "primary"]).unwrap();
    assert_eq!(kernel.commit(initial), Ok(1));
    let original = kernel.registry("device").unwrap();
    let primary = kernel.service::<View>("device").unwrap();
    let base = kernel.service::<Store>("device").unwrap();
    let desired = ["base", "fallback", "telemetry"].map(ComponentSelection::new);
    let available = ["base", "fallback"];
    let cancellation = PreparationCancellation::new();
    let wakes = Arc::new(StartupWake {
        kernel: Arc::downgrade(&kernel),
        ..StartupWake::default()
    });
    let waker = Waker::from(wakes.clone());
    let mut context = Context::from_waker(&waker);
    let mut reconciling = Box::pin(kernel.reconcile_configured_async(
        "device",
        &desired,
        &available,
        Some(&cancellation),
    ));
    assert_eq!(primary.call(|value, _| *value), Ok(1));
    assert!(reconciling.as_mut().poll(&mut context).is_pending());
    assert_eq!(kernel.status("device").revision, 2);
    assert_eq!(
        primary.call(|_, _| ()),
        Err(CallError::Withdrawn("primary"))
    );
    assert_eq!(base.call(|value, _| value.clone()), Ok("healthy".into()));
    assert!(kernel.service::<View>("device").is_none());
    assert_eq!(kernel.scope_usage("device").unwrap().preparations, 1);

    assert!(cancellation.cancel());
    assert_eq!(wakes.count.load(Ordering::Relaxed), 1);
    assert!(matches!(
        reconciling.as_mut().poll(&mut context),
        Poll::Ready(Err(ReconcileError::Prepare(PrepareError::Cancelled)))
    ));
    assert_eq!(kernel.status("device").revision, 2);
    assert_eq!(kernel.scope_usage("device").unwrap().preparations, 0);
    assert!(kernel.service::<View>("device").is_none());
    let stale = kernel.reconcile_recorded_at_async(&original, &desired, None);
    assert!(matches!(
        std::pin::pin!(stale).poll(&mut context),
        Poll::Ready(Err(ReconcileError::Prepare(PrepareError::StaleRegistry)))
    ));

    let latest = kernel.registry("device").unwrap();
    fn require_send<T: Send>(future: T) -> T {
        future
    }
    let recovery = require_send(kernel.reconcile_recorded_at_async(&latest, &desired, None));
    let mut recovery = std::pin::pin!(recovery);
    assert!(recovery.as_mut().poll(&mut context).is_pending());
    ready.store(true, Ordering::Relaxed);
    let Poll::Ready(Ok(restored)) = recovery.as_mut().poll(&mut context) else {
        panic!("expected the replacement to publish");
    };
    assert_eq!(restored.revision, 3);
    assert_eq!(
        restored.suspended,
        [Suspension {
            component: "telemetry",
            reason: SuspensionReason::Unavailable,
        }]
    );
    assert_eq!(base.call(|value, _| value.clone()), Ok("healthy".into()));
    assert_eq!(
        kernel
            .service::<View>("device")
            .unwrap()
            .call(|value, _| *value),
        Ok(7)
    );
    assert_eq!(kernel.scope_usage("device").unwrap().preparations, 0);
}

#[test]
fn cancellation_and_publication_have_a_single_winner() {
    let kernel = KernelBuilder::new().build();
    for _ in 0..32 {
        let control = PreparationCancellation::new();
        let before = kernel.status("device").revision;
        let prepared = kernel
            .prepare_configured_cancellable("device", &[], &control)
            .unwrap();
        let barrier = Barrier::new(2);
        let (cancelled, result) = std::thread::scope(|scope| {
            let request = scope.spawn(|| {
                barrier.wait();
                control.cancel()
            });
            barrier.wait();
            let result = kernel.commit(prepared);
            (request.join().unwrap(), result)
        });
        if cancelled {
            assert_eq!(result, Err(CommitError::Cancelled { cleanup: vec![] }));
            assert_eq!(kernel.status("device").revision, before);
        } else {
            assert_eq!(result, Ok(before + 1));
            assert_eq!(kernel.status("device").revision, before + 1);
            assert!(matches!(
                kernel.prepare_configured_cancellable("device", &[], &control),
                Err(PrepareError::CancellationAlreadyUsed)
            ));
        }
        assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);
    }
}

#[test]
fn closing_a_scope_stops_preparation_at_the_next_start_boundary() {
    let mut builder = KernelBuilder::new();
    builder.scope_limit(NonZeroUsize::MIN);
    let log = Arc::new(Mutex::new(Vec::new()));
    let observed = log.clone();
    let (entered, ready) = mpsc::channel();
    let (continue_start, resume) = mpsc::channel();
    let resume = Mutex::new(resume);
    let timeout = Duration::from_secs(5);
    builder
        .register(Manifest::new("a"), move |ctx| {
            let log = observed.clone();
            ctx.defer(move |_| {
                log.lock().unwrap().push("a cleaned");
                Ok(())
            });
            entered.send(())?;
            resume.lock().unwrap().recv_timeout(timeout)?;
            Ok(())
        })
        .unwrap();
    let observed = log.clone();
    builder
        .register(Manifest::new("b"), move |_| {
            observed.lock().unwrap().push("b started");
            Ok(())
        })
        .unwrap();
    let kernel = Arc::new(builder.build());
    let worker_kernel = kernel.clone();
    let worker = std::thread::spawn(move || worker_kernel.prepare("main", &["a", "b"]));
    ready.recv_timeout(timeout).unwrap();
    assert_eq!(
        kernel.close_scope("main"),
        ScopeClosure::Draining {
            preparations: 1,
            retirements: 0
        }
    );
    assert!(
        kernel
            .collect_retired(Duration::ZERO)
            .closed_scopes
            .is_empty()
    );
    assert!(matches!(
        kernel.prepare("other", &[]),
        Err(PrepareError::ScopeLimit(1))
    ));
    continue_start.send(()).unwrap();
    assert!(
        matches!(worker.join().unwrap(), Err(PrepareError::ScopeClosing(scope)) if scope == "main")
    );
    assert_eq!(*log.lock().unwrap(), ["a cleaned"]);
    assert_eq!(
        kernel.collect_retired(Duration::ZERO).closed_scopes[0].scope,
        "main"
    );
    assert_eq!(kernel.close_scope("main"), ScopeClosure::Closed);
    assert_eq!(kernel.commit(kernel.prepare("main", &[]).unwrap()), Ok(1));
}

#[test]
fn close_revokes_active_services_even_with_a_full_retirement_backlog() {
    let mut builder = KernelBuilder::new();
    builder.retirement_limit(NonZeroUsize::MIN);
    register_store(&mut builder, "store", "retained");
    builder
        .register(
            Manifest::new("view")
                .requires::<Store>(1)
                .provides::<View>(0),
            |ctx| ctx.publish::<View>(Box::new(17)),
        )
        .unwrap();
    builder
        .register(Manifest::new("unrelated"), |_| Ok(()))
        .unwrap();
    let kernel = builder.build();
    let initial = ["store", "view"];
    kernel
        .commit(kernel.prepare("main", &initial).unwrap())
        .unwrap();
    let (entered, ready) = mpsc::channel();
    let (finish, resume) = mpsc::channel();
    let timeout = Duration::from_secs(5);
    let handle = kernel.service::<View>("main").unwrap();
    let worker = std::thread::spawn(move || {
        handle
            .call(|_, ctx| {
                entered.send(()).unwrap();
                resume.recv_timeout(timeout).unwrap();
                ctx.with_dependency::<Store, _>(|value, _| value.clone())
            })
            .unwrap()
    });
    ready.recv_timeout(timeout).unwrap();

    assert_eq!(
        kernel.commit(
            kernel
                .prepare("main", &["store", "view", "unrelated"])
                .unwrap()
        ),
        Ok(2)
    );
    let handle = kernel.service::<View>("main").unwrap();
    let candidate = kernel.prepare("main", &initial).unwrap();
    assert_eq!(
        kernel.close_scope("main"),
        ScopeClosure::Draining {
            preparations: 1,
            retirements: 2
        }
    );
    assert_eq!(handle.call(|value, _| *value), Err(CallError::Retired));
    assert!(
        matches!(kernel.commit(candidate), Err(CommitError::ScopeClosing(scope)) if scope == "main")
    );
    assert!(matches!(
        kernel.reconcile("main", &initial, &["view"]),
        Err(ReconcileError::Prepare(PrepareError::ScopeClosing(_)))
    ));
    assert!(
        kernel
            .collect_retired(Duration::ZERO)
            .closed_scopes
            .is_empty()
    );
    finish.send(()).unwrap();
    assert_eq!(worker.join().unwrap(), Err(CallError::Withdrawn("store")));
    let report = kernel.collect_retired(timeout);
    assert_eq!(report.pending, 0);
    assert_eq!(report.closed_scopes[0].scope, "main");
}

#[test]
fn configuration_is_validated_before_any_component_start() {
    struct Settings(&'static str);

    let mut builder = KernelBuilder::new();
    let starts = Arc::new(AtomicUsize::new(0));
    let observed = starts.clone();
    builder
        .register(Manifest::new("a-plain"), move |_| {
            observed.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
    let observed = starts.clone();
    builder
        .register_configured(
            Manifest::new("store").provides::<Store>(1),
            move |ctx, settings: &Settings| {
                observed.fetch_add(1, Ordering::Relaxed);
                ctx.publish::<Store>(Box::new(settings.0.into()))
            },
        )
        .unwrap();
    let kernel = builder.build();
    assert_eq!(
        kernel.configuration_type("store"),
        Some(std::any::type_name::<Settings>())
    );
    assert_eq!(kernel.configuration_type("a-plain"), None);
    assert!(matches!(
        kernel.prepare("main", &["a-plain", "store"]),
        Err(PrepareError::ConfigurationRequired("store"))
    ));
    assert!(matches!(
        kernel.prepare_configured(
            "main",
            &[
                ComponentSelection::new("a-plain"),
                ComponentSelection::configured("store", 7u64),
            ]
        ),
        Err(PrepareError::ConfigurationMismatch {
            component: "store",
            actual: "u64",
            ..
        })
    ));
    assert!(matches!(
        kernel.prepare_configured("main", &[ComponentSelection::configured("a-plain", ())]),
        Err(PrepareError::UnexpectedConfiguration("a-plain"))
    ));
    let valid = [
        ComponentSelection::new("a-plain"),
        ComponentSelection::configured("store", Settings("configured")),
    ];
    assert_eq!(
        kernel.plan_configured(&valid).unwrap().startup_order(),
        ["a-plain", "store"]
    );
    assert_eq!(starts.load(Ordering::Relaxed), 0);
    assert!(kernel.registry("main").is_none());
    kernel
        .commit(kernel.prepare_configured("main", &valid).unwrap())
        .unwrap();
    assert_eq!(starts.load(Ordering::Relaxed), 2);
    assert_eq!(
        kernel
            .service::<Store>("main")
            .unwrap()
            .call(|value, _| value.clone()),
        Ok("configured".into())
    );
}

#[test]
fn previews_match_instance_changes_without_starting_or_reserving_components() {
    let starts = Arc::new(AtomicUsize::new(0));
    let counted = starts.clone();
    let mut builder = KernelBuilder::new();
    builder
        .scope_preparation_limit(NonZeroUsize::MIN)
        .preparation_limit(NonZeroUsize::MIN);
    for id in ["base", "old"] {
        builder.register(Manifest::new(id), |_| Ok(())).unwrap();
    }
    builder
        .register(Manifest::new("new"), move |_| {
            counted.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
    let kernel = builder.build();
    let initial = ["base", "old"];
    assert_eq!(
        kernel.commit(kernel.prepare("scope", &initial).unwrap()),
        Ok(1)
    );
    let snapshot = kernel.registry("scope").unwrap();
    let occupying = kernel.prepare("scope", &initial).unwrap();
    let desired = ["new", "base"].map(ComponentSelection::new);
    let preview = kernel.preview_configured_at(&snapshot, &desired).unwrap();
    assert_eq!(preview.scope(), "scope");
    assert_eq!(preview.base_revision(), 1);
    assert_eq!(preview.plan().startup_order(), &["base", "new"]);
    let capacity = preview.capacity();
    assert_eq!(capacity.new_instances, 1);
    assert_eq!(capacity.scope_instances.in_use, 2);
    assert_eq!(capacity.scope_instances.remaining(), None);
    assert_eq!(capacity.kernel_instances, None);
    assert_eq!(capacity.scope_preparations.in_use, 1);
    assert_eq!(capacity.kernel_preparations.remaining(), Some(0));
    assert_eq!(
        capacity.blockers().collect::<Vec<_>>(),
        [
            CapacityBlocker::ScopePreparations,
            CapacityBlocker::KernelPreparations
        ]
    );
    assert_eq!(
        preview.changes(),
        [
            ComponentChange::Retain("base"),
            ComponentChange::Start("new"),
            ComponentChange::Remove("old"),
        ]
    );
    let mut obsolete = kernel.preview_configured_at(&snapshot, &desired).unwrap();
    assert_eq!(starts.load(Ordering::Relaxed), 0);
    assert_eq!(kernel.status("scope").components, ["base", "old"]);
    drop(occupying);

    assert_eq!(
        kernel.commit(kernel.prepare_preview(preview).unwrap()),
        Ok(2)
    );
    assert_eq!(starts.load(Ordering::Relaxed), 1);
    let after = kernel.registry("scope").unwrap();
    assert_eq!(
        after
            .components
            .iter()
            .map(|entry| (entry.component, entry.activation_revision))
            .collect::<Vec<_>>(),
        [("base", 1), ("new", 2)]
    );
    assert_eq!(
        kernel.refresh_preview(&mut obsolete),
        Err(PrepareError::StaleRegistry)
    );
    assert!(matches!(
        kernel.prepare_preview(obsolete),
        Err(PrepareError::StaleRegistry)
    ));
    assert_eq!(starts.load(Ordering::Relaxed), 1);
}

#[test]
fn preview_reports_capacity_without_reserving_it_or_requiring_a_new_revision() {
    let starts = Arc::new(AtomicUsize::new(0));
    let counted = starts.clone();
    let mut builder = KernelBuilder::new();
    builder.kernel_instance_limit(NonZeroUsize::new(3).unwrap());
    for component in ["old", "other", "extra"] {
        builder
            .register(Manifest::new(component), |_| Ok(()))
            .unwrap();
    }
    builder
        .register(Manifest::new("replacement"), move |_| {
            counted.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
    let kernel = builder.build();
    kernel
        .open_scope(
            "compact",
            ScopeLimits {
                component_instances: NonZeroUsize::new(2),
                retired_assemblies: NonZeroUsize::MIN,
                ..ScopeLimits::default()
            },
        )
        .unwrap();
    let old = [ComponentSelection::new("old")];
    let empty = kernel.registry("compact").unwrap();
    let first = kernel.preview_configured_at(&empty, &old).unwrap();
    assert_eq!(first.capacity().scope_retirements, None);
    assert_eq!(kernel.commit(kernel.prepare_preview(first).unwrap()), Ok(1));
    assert_eq!(
        kernel.commit(kernel.prepare("other", &["other"]).unwrap()),
        Ok(1)
    );

    let selected = [ComponentSelection::new("replacement")];
    let before = kernel.registry("compact").unwrap();
    let mut blocked = kernel.preview_configured_at(&before, &selected).unwrap();
    let fits = blocked.clone();
    assert!(std::ptr::eq(
        fits.plan().startup_order(),
        blocked.plan().startup_order()
    ));
    assert!(std::ptr::eq(fits.changes(), blocked.changes()));
    assert_eq!(fits.capacity().new_instances, 1);
    assert_eq!(
        fits.capacity().kernel_instances.unwrap().remaining(),
        Some(1)
    );
    assert!(fits.capacity().blockers().next().is_none());

    let other = kernel.prepare("other", &["other", "extra"]).unwrap();
    kernel.refresh_preview(&mut blocked).unwrap();
    assert_eq!(blocked.capacity().scope_instances.remaining(), Some(1));
    assert_eq!(blocked.capacity().kernel_instances.unwrap().in_use, 3);
    assert_eq!(
        blocked.capacity().blockers().collect::<Vec<_>>(),
        [CapacityBlocker::KernelInstances]
    );
    assert!(fits.capacity().blockers().next().is_none());
    assert!(matches!(
        kernel.prepare_preview(fits),
        Err(PrepareError::KernelInstanceLimit {
            limit: 3,
            requested: 1
        })
    ));
    assert_eq!(starts.load(Ordering::Relaxed), 0);
    assert_eq!(
        kernel.scope_usage("compact").unwrap().component_instances,
        1
    );
    drop(other);
    kernel.refresh_preview(&mut blocked).unwrap();
    assert_eq!(blocked.base_revision(), 1);
    assert_eq!(blocked.capacity().new_instances, 1);
    assert!(blocked.capacity().blockers().next().is_none());
    assert_eq!(
        kernel.commit(kernel.prepare_preview(blocked.clone()).unwrap()),
        Ok(2)
    );
    assert!(matches!(
        kernel.prepare_preview(blocked),
        Err(PrepareError::StaleRegistry)
    ));
    assert_eq!(starts.load(Ordering::Relaxed), 1);

    let current = kernel.registry("compact").unwrap();
    let mut needs_replacement = kernel.preview_configured_at(&current, &old).unwrap();
    assert_eq!(needs_replacement.capacity().scope_instances.in_use, 2);
    assert_eq!(
        needs_replacement
            .capacity()
            .scope_retirements
            .unwrap()
            .in_use,
        1
    );
    assert_eq!(
        needs_replacement.capacity().blockers().collect::<Vec<_>>(),
        [
            CapacityBlocker::ScopeInstances,
            CapacityBlocker::KernelInstances,
            CapacityBlocker::ScopeRetirements
        ]
    );
    let retain_only = kernel.preview_configured_at(&current, &selected).unwrap();
    assert_eq!(retain_only.capacity().new_instances, 0);
    assert_eq!(
        retain_only.capacity().blockers().collect::<Vec<_>>(),
        [CapacityBlocker::ScopeRetirements]
    );
    assert_eq!(
        kernel.commit(kernel.prepare_preview(retain_only).unwrap()),
        Err(CommitError::RetirementBacklog {
            pending: 1,
            limit: 1
        })
    );
    assert_eq!(
        kernel
            .collect_scope_retired("compact", Duration::ZERO)
            .unwrap()
            .pending,
        0
    );
    assert_eq!(kernel.status("compact").revision, 2);
    kernel.refresh_preview(&mut needs_replacement).unwrap();
    assert!(needs_replacement.capacity().blockers().next().is_none());
    assert_eq!(
        kernel.commit(kernel.prepare_preview(needs_replacement).unwrap()),
        Ok(3)
    );
}

#[test]
fn preview_reports_exclusive_conflicts_from_start_through_retirement() {
    let starts = Arc::new(AtomicUsize::new(0));
    let counted = starts.clone();
    let mut builder = KernelBuilder::new();
    builder
        .register_configured(
            Manifest::new("camera").reserves_exclusively("device.camera"),
            move |_, _: &u8| {
                counted.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        )
        .unwrap();
    builder
        .register(
            Manifest::new("mic").reserves_exclusively("device.mic"),
            |_| Ok(()),
        )
        .unwrap();
    let kernel = builder.build();
    let retained = ComponentSelection::configured("camera", 1u8);
    let replacement = ComponentSelection::configured("camera", 2u8);
    let mic = ComponentSelection::new("mic");
    let initial = kernel
        .prepare_configured("main", std::slice::from_ref(&retained))
        .unwrap();
    assert_eq!(kernel.commit(initial), Ok(1));

    let snapshot = kernel.registry("main").unwrap();
    let retain_camera = [retained, mic.clone()];
    let fits = kernel
        .preview_configured_at(&snapshot, &retain_camera)
        .unwrap();
    assert!(fits.exclusive_resource_conflicts().is_empty());

    let other = kernel.prepare("other", &["mic"]).unwrap();
    let has_both = |preview: &aios_kernel::AssemblyPreview| {
        assert!(matches!(
            preview.exclusive_resource_conflicts(),
            [
                ExclusiveResourceConflict {
                    resource: "device.camera",
                    component: "camera",
                    holder_scope: camera_scope,
                    holder_component: "camera",
                    cleanup_failed: false,
                    ..
                },
                ExclusiveResourceConflict {
                    resource: "device.mic",
                    component: "mic",
                    holder_scope: mic_scope,
                    holder_component: "mic",
                    cleanup_failed: false,
                    ..
                },
            ] if camera_scope == "main" && mic_scope == "other"
        ));
    };
    let replace_camera = [replacement, mic];
    has_both(
        &kernel
            .preview_configured_at(&snapshot, &replace_camera)
            .unwrap(),
    );
    assert!(matches!(
        kernel
            .preview_configured_at(&snapshot, &retain_camera)
            .unwrap()
            .exclusive_resource_conflicts(),
        [ExclusiveResourceConflict {
            resource: "device.mic",
            ..
        }]
    ));
    assert!(matches!(
        kernel.prepare_preview(fits),
        Err(PrepareError::ExclusiveResourceBusy {
            resource: "device.mic",
            ..
        })
    ));

    assert_eq!(kernel.commit(other), Ok(1));
    assert_eq!(kernel.commit(kernel.prepare("main", &[]).unwrap()), Ok(2));
    assert_eq!(kernel.commit(kernel.prepare("other", &[]).unwrap()), Ok(2));
    let staged = kernel.registry("main").unwrap();
    let mut waiting = kernel
        .preview_configured_at(&staged, &replace_camera)
        .unwrap();
    has_both(&waiting);
    drop(replace_camera);
    assert!(matches!(
        kernel.prepare_preview(waiting.clone()),
        Err(PrepareError::ExclusiveResourceBusy {
            resource: "device.camera",
            ..
        })
    ));
    assert_eq!(starts.load(Ordering::Relaxed), 1);
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);
    assert_eq!(kernel.status("main").revision, 2);
    kernel.refresh_preview(&mut waiting).unwrap();
    assert_eq!(
        waiting.changes(),
        [
            ComponentChange::Start("camera"),
            ComponentChange::Start("mic")
        ]
    );
    assert!(waiting.exclusive_resource_conflicts().is_empty());
    assert_eq!(starts.load(Ordering::Relaxed), 1);
    assert_eq!(
        kernel.commit(kernel.prepare_preview(waiting).unwrap()),
        Ok(3)
    );
    assert_eq!(starts.load(Ordering::Relaxed), 2);
}

#[test]
fn previews_detect_selected_availability_and_factory_changes_without_a_new_revision() {
    let starts = Arc::new(AtomicUsize::new(0));
    let counted = starts.clone();
    let factory_resource = Arc::new(());
    let old_resource = Arc::downgrade(&factory_resource);
    let mut builder = KernelBuilder::new();
    for id in ["base", "unrelated"] {
        builder.register(Manifest::new(id), |_| Ok(())).unwrap();
    }
    builder
        .register(Manifest::new("plugin"), move |_| {
            let _resource = &factory_resource;
            counted.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
    let kernel = builder.build();
    assert_eq!(
        kernel.commit(kernel.prepare("scope", &["base"]).unwrap()),
        Ok(1)
    );
    let snapshot = kernel.registry("scope").unwrap();
    let desired = ["base", "plugin"].map(ComponentSelection::new);
    let preview = || kernel.preview_configured_at(&snapshot, &desired).unwrap();
    let observe = |available: &[&str]| {
        let observation = kernel.begin_availability_observation(&snapshot).unwrap();
        assert_eq!(
            kernel
                .report_availability(observation, available)
                .unwrap()
                .revision,
            1
        );
    };

    let mut prior = preview();
    let capacity = prior.capacity();
    observe(&["base"]);
    observe(&["base", "plugin", "unrelated"]);
    assert_eq!(
        kernel.refresh_preview(&mut prior),
        Err(PrepareError::AvailabilityChanged("plugin"))
    );
    assert_eq!(prior.capacity(), capacity);
    assert!(matches!(
        kernel.prepare_preview(prior),
        Err(PrepareError::AvailabilityChanged("plugin"))
    ));

    let mut prior = preview();
    kernel.unregister_components(&["plugin"]).unwrap();
    assert!(old_resource.upgrade().is_none());
    let counted = starts.clone();
    let mut batch = ComponentBatch::new();
    batch
        .register(Manifest::new("plugin"), move |_| {
            counted.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
    kernel.register_components(batch).unwrap();
    assert_eq!(
        kernel.refresh_preview(&mut prior),
        Err(PrepareError::RegistrationChanged("plugin"))
    );
    assert!(matches!(
        kernel.prepare_preview(prior),
        Err(PrepareError::RegistrationChanged("plugin"))
    ));
    assert_eq!(starts.load(Ordering::Relaxed), 0);

    observe(&["base", "plugin", "unrelated"]);
    let mut confirmed = preview();
    observe(&["base", "plugin"]);
    kernel.refresh_preview(&mut confirmed).unwrap();
    assert_eq!(
        kernel.commit(kernel.prepare_preview(confirmed).unwrap()),
        Ok(2)
    );
    assert_eq!(starts.load(Ordering::Relaxed), 1);
}

#[test]
fn configured_updates_rebuild_only_the_changed_branch_in_one_scope() {
    struct Settings(&'static str);

    let mut builder = KernelBuilder::new();
    builder
        .register_configured(
            Manifest::new("store").provides::<Store>(1),
            |ctx, settings: &Settings| {
                if settings.0 == "invalid" {
                    return Err("configuration rejected by factory".into());
                }
                ctx.publish::<Store>(Box::new(settings.0.into()))
            },
        )
        .unwrap();
    builder
        .register(
            Manifest::new("view")
                .requires::<Store>(1)
                .provides::<View>(0),
            |ctx| {
                let length = ctx.with_dependency::<Store, _>(|value, _| value.len())?;
                ctx.publish::<View>(Box::new(length))
            },
        )
        .unwrap();
    builder
        .register(Manifest::new("health").provides::<Health>(0), |ctx| {
            ctx.publish::<Health>(Box::new(true))
        })
        .unwrap();
    let kernel = builder.build();
    let select = |value| {
        [
            ComponentSelection::configured("store", Settings(value)),
            ComponentSelection::new("view"),
            ComponentSelection::new("health"),
        ]
    };
    let available = ["store", "view", "health"];
    let initial = select("edge");
    let server = select("server");
    assert_eq!(
        kernel
            .reconcile_configured("edge", &initial, &available)
            .unwrap()
            .revision,
        1
    );
    assert_eq!(
        kernel.commit(kernel.prepare_configured("server", &server).unwrap()),
        Ok(1)
    );
    let first = kernel.registry("edge").unwrap();
    let old_view = kernel.service::<View>("edge").unwrap();
    let health = kernel.service::<Health>("edge").unwrap();
    assert_eq!(old_view.call(|value, _| *value), Ok(4));
    assert_eq!(
        kernel
            .reconcile_configured("edge", &initial.clone(), &available)
            .unwrap()
            .revision,
        1
    );

    let invalid = select("invalid");
    assert!(matches!(
        kernel.reconcile_configured("edge", &invalid, &available),
        Err(ReconcileError::Prepare(PrepareError::Component {
            id: "store",
            ..
        }))
    ));
    assert_eq!(kernel.status("edge").revision, 1);
    assert_eq!(old_view.call(|value, _| *value), Ok(4));

    let changed = select("terminal");
    let preview = kernel.preview_configured_at(&first, &changed).unwrap();
    assert_eq!(preview.capacity().new_instances, 2);
    assert_eq!(
        preview.changes(),
        [
            ComponentChange::Retain("health"),
            ComponentChange::Restart {
                component: "store",
                reason: RestartReason::ConfigurationChanged,
            },
            ComponentChange::Restart {
                component: "view",
                reason: RestartReason::DependencyRestarted("store"),
            },
        ]
    );
    assert_eq!(
        kernel.commit(kernel.prepare_preview(preview).unwrap()),
        Ok(2)
    );
    assert_eq!(old_view.call(|value, _| *value), Err(CallError::Retired));
    assert_eq!(health.call(|value, _| *value), Ok(true));
    let edge = kernel.registry("edge").unwrap();
    assert_eq!(
        edge.components
            .iter()
            .map(|entry| (entry.component, entry.activation_revision))
            .collect::<Vec<_>>(),
        [("health", 1), ("store", 2), ("view", 2)]
    );
    assert_eq!(
        kernel
            .service_at::<View>(&edge)
            .unwrap()
            .unwrap()
            .call(|value, _| *value),
        Ok(8)
    );
    assert_eq!(
        kernel
            .service::<View>("server")
            .unwrap()
            .call(|value, _| *value),
        Ok(6)
    );
    assert!(matches!(
        kernel.prepare_configured_at(&first, &initial),
        Err(PrepareError::StaleRegistry)
    ));
    assert_eq!(
        kernel
            .reconcile_configured("edge", &changed, &available)
            .unwrap()
            .revision,
        2
    );
}

#[test]
fn repeated_reconfiguration_drains_each_revision_without_rebuilding_independent_services() {
    const SWITCHES: usize = 256;
    let timeout = Duration::from_secs(5);
    let cleaned_views = Arc::new(AtomicUsize::new(0));
    let mut builder = KernelBuilder::new();
    builder.preparation_limit(NonZeroUsize::MIN);
    builder.retirement_limit(NonZeroUsize::MIN);
    builder
        .register_configured(
            Manifest::new("store").provides::<Store>(1),
            |ctx, sequence: &usize| ctx.publish::<Store>(Box::new(sequence.to_string())),
        )
        .unwrap();
    let cleanups = cleaned_views.clone();
    builder
        .register(
            Manifest::new("view")
                .requires::<Store>(1)
                .provides::<View>(0),
            move |ctx| {
                let sequence =
                    ctx.with_dependency::<Store, _>(|value, _| value.parse::<usize>().unwrap())?;
                let cleanups = cleanups.clone();
                ctx.defer(move |ctx| {
                    let stored = ctx
                        .with_dependency::<Store, _>(|value, _| value.parse::<usize>().unwrap())?;
                    assert_eq!(stored, sequence);
                    cleanups.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                });
                ctx.publish::<View>(Box::new(sequence))
            },
        )
        .unwrap();
    builder
        .register(Manifest::new("health").provides::<Health>(0), |ctx| {
            ctx.publish::<Health>(Box::new(true))
        })
        .unwrap();

    let kernel = builder.build();
    let publish = |sequence| {
        let selection = [
            ComponentSelection::configured("store", sequence),
            ComponentSelection::new("view"),
            ComponentSelection::new("health"),
        ];
        let prepared = kernel.prepare_configured("scope", &selection).unwrap();
        kernel.commit(prepared).unwrap()
    };
    assert_eq!(publish(0_usize), 1);
    let health = kernel.service::<Health>("scope").unwrap();

    std::thread::scope(|threads| {
        let (send_handle, handles) = mpsc::channel::<aios_kernel::ServiceHandle<View>>();
        let (entered, ready) = mpsc::channel();
        let (resume, wait) = mpsc::channel();
        let (finish, result) = mpsc::channel();
        threads.spawn(move || {
            for _ in 0..SWITCHES {
                let handle = handles.recv_timeout(timeout).unwrap();
                let values = handle
                    .call(|view, ctx| {
                        entered.send(()).unwrap();
                        wait.recv_timeout(timeout).unwrap();
                        let stored = ctx
                            .with_dependency::<Store, _>(|value, _| value.parse::<usize>().unwrap())
                            .unwrap();
                        (*view, stored)
                    })
                    .unwrap();
                finish.send(values).unwrap();
            }
        });

        for previous in 0..SWITCHES {
            let old = kernel.service::<View>("scope").unwrap();
            send_handle
                .send(kernel.service::<View>("scope").unwrap())
                .unwrap();
            ready.recv_timeout(timeout).unwrap();
            let revision = publish(previous + 1);

            assert_eq!(old.call(|value, _| *value), Err(CallError::Retired));
            let current = kernel.service::<View>("scope").unwrap();
            assert_eq!(current.call(|value, _| *value), Ok(previous + 1));
            assert_eq!(health.call(|value, _| *value), Ok(true));
            let pending = kernel.collect_retired(Duration::ZERO);
            assert_eq!(pending.pending, 1);
            assert_eq!(pending.pending_retirements[0].active_calls, 1);
            assert_eq!(cleaned_views.load(Ordering::Relaxed), previous);

            resume.send(()).unwrap();
            assert_eq!(result.recv_timeout(timeout).unwrap(), (previous, previous));
            let report = kernel.collect_retired(Duration::ZERO);
            assert_eq!(report.pending, 0);
            assert_eq!(report.cleaned.len(), 1);
            assert_eq!(report.cleaned[0].revision, revision - 1);
            assert!(report.cleaned[0].failures.is_empty());
            assert_eq!(cleaned_views.load(Ordering::Relaxed), previous + 1);
        }
    });

    kernel.close_scope("scope");
    let report = kernel.collect_retired(Duration::ZERO);
    assert_eq!(report.pending, 0);
    assert_eq!(report.closed_scopes[0].scope, "scope");
    assert!(report.cleaned[0].failures.is_empty());
    assert_eq!(cleaned_views.load(Ordering::Relaxed), SWITCHES + 1);
    assert_eq!(health.call(|value, _| *value), Err(CallError::Retired));
}

#[test]
fn exclusive_reservation_precedes_startup_and_survives_until_retirement_is_clean() {
    const RESOURCE: &str = "device.capture";
    let timeout = Duration::from_secs(5);
    let mut builder = KernelBuilder::new();
    let (startup_entered, starting) = mpsc::channel();
    let (startup_resume, allowed) = mpsc::channel();
    let allowed = Mutex::new(allowed);
    let (cleanup_entered, cleaning) = mpsc::channel();
    let (cleanup_resume, can_finish) = mpsc::channel();
    let can_finish = Arc::new(Mutex::new(can_finish));
    builder
        .register(
            Manifest::new("driver-a")
                .reserves_exclusively(RESOURCE)
                .provides::<Store>(1),
            move |ctx| {
                startup_entered.send(())?;
                allowed.lock().unwrap().recv_timeout(timeout)?;
                let cleanup_entered = cleanup_entered.clone();
                let can_finish = can_finish.clone();
                ctx.defer(move |_| {
                    cleanup_entered.send(())?;
                    can_finish.lock().unwrap().recv_timeout(timeout)?;
                    Ok(())
                });
                ctx.publish::<Store>(Box::new("driver-a".into()))
            },
        )
        .unwrap();
    builder
        .register(
            Manifest::new("driver-b").reserves_exclusively(RESOURCE),
            |_| Ok(()),
        )
        .unwrap();
    builder
        .register(Manifest::new("extra"), |_| Ok(()))
        .unwrap();
    let attempted = Arc::new(AtomicUsize::new(0));
    let probe = attempted.clone();
    builder
        .register(Manifest::new("a-probe"), move |_| {
            probe.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
    let kernel = builder.build();
    let assert_busy = || {
        assert!(matches!(
            kernel.prepare("other", &["a-probe", "driver-b"]),
            Err(PrepareError::ExclusiveResourceBusy {
                resource: RESOURCE,
                component: "driver-b",
                holder_scope,
                holder_component: "driver-a",
                cleanup_failed: false,
            }) if holder_scope == "scope"
        ));
        assert_eq!(attempted.load(Ordering::Relaxed), 0);
    };

    std::thread::scope(|threads| {
        let starting_driver = threads.spawn(|| kernel.prepare("scope", &["driver-a"]));
        starting.recv_timeout(timeout).unwrap();
        assert_busy();
        startup_resume.send(()).unwrap();
        let candidate = starting_driver.join().unwrap().unwrap();
        assert_busy();
        assert_eq!(kernel.commit(candidate), Ok(1));
    });
    let previous = kernel.service::<Store>("scope").unwrap();
    assert_eq!(
        kernel.commit(kernel.prepare("scope", &["driver-a", "extra"]).unwrap()),
        Ok(2)
    );
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);
    assert_eq!(
        previous.call(|value, _| value.clone()),
        Ok("driver-a".into())
    );

    std::thread::scope(|threads| {
        let (entered, ready) = mpsc::channel();
        let (resume, waiting) = mpsc::channel();
        let in_flight = threads.spawn(move || {
            previous
                .call(|_, _| {
                    entered.send(()).unwrap();
                    waiting.recv_timeout(timeout).unwrap();
                })
                .unwrap()
        });
        ready.recv_timeout(timeout).unwrap();
        assert_eq!(kernel.commit(kernel.prepare("scope", &[]).unwrap()), Ok(3));
        assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 1);
        assert_busy();
        resume.send(()).unwrap();
        in_flight.join().unwrap();
    });

    std::thread::scope(|threads| {
        let collection = threads.spawn(|| kernel.collect_retired(Duration::ZERO));
        cleaning.recv_timeout(timeout).unwrap();
        assert_busy();
        cleanup_resume.send(()).unwrap();
        let report = collection.join().unwrap();
        assert_eq!(report.pending, 0);
        assert!(report.cleaned[0].failures.is_empty());
    });
    let candidate = kernel.prepare("other", &["a-probe", "driver-b"]).unwrap();
    drop(candidate);
    assert_eq!(
        kernel.commit(kernel.prepare("other", &["driver-b"]).unwrap()),
        Ok(1)
    );
    assert_eq!(attempted.load(Ordering::Relaxed), 1);
}

#[test]
fn failed_exclusive_cleanup_can_only_be_released_by_the_matching_observation() {
    const RESOURCE: &str = "device.capture";
    let mut builder = KernelBuilder::new();
    builder
        .register(
            Manifest::new("broken").reserves_exclusively(RESOURCE),
            |ctx| {
                ctx.defer(|_| Err("device could not be released".into()));
                Err("startup failed".into())
            },
        )
        .unwrap();
    builder
        .register(
            Manifest::new("replacement").reserves_exclusively(RESOURCE),
            |_| Ok(()),
        )
        .unwrap();
    let kernel = builder.build();
    kernel.open_scope("other", ScopeLimits::default()).unwrap();
    let target = kernel.registry("other").unwrap();
    let desired = [ComponentSelection::new("replacement")];
    let fail_to_start = || {
        assert!(matches!(
            kernel.prepare("scope", &["broken"]),
            Err(PrepareError::Component { id: "broken", cleanup, .. }) if cleanup.len() == 1
        ));
    };
    let assert_unavailable = || {
        let preview = kernel.preview_configured_at(&target, &desired).unwrap();
        assert!(matches!(
            preview.exclusive_resource_conflicts(),
            [ExclusiveResourceConflict {
                resource: RESOURCE,
                component: "replacement",
                holder_scope,
                holder_component: "broken",
                cleanup_failed: true,
                ..
            }] if holder_scope == "scope"
        ));
        assert!(matches!(
            kernel.prepare_preview(preview),
            Err(PrepareError::ExclusiveResourceBusy {
                resource: RESOURCE,
                cleanup_failed: true,
                ..
            })
        ));
    };

    fail_to_start();
    assert_unavailable();
    let obsolete = kernel.exclusive_resource_failure(RESOURCE).unwrap();
    assert!(kernel.release_failed_resource(kernel.exclusive_resource_failure(RESOURCE).unwrap()));

    fail_to_start();
    assert!(!kernel.release_failed_resource(obsolete));
    assert_unavailable();
    let mut inspected = kernel.preview_configured_at(&target, &desired).unwrap();
    assert!(inspected.exclusive_resource_conflicts()[0].cleanup_failed);
    assert!(kernel.release_failed_resource(kernel.exclusive_resource_failure(RESOURCE).unwrap()));
    kernel.refresh_preview(&mut inspected).unwrap();
    assert!(inspected.exclusive_resource_conflicts().is_empty());
    let candidate = kernel.prepare_preview(inspected).unwrap();
    assert!(kernel.exclusive_resource_failure(RESOURCE).is_none());
    assert_eq!(kernel.commit(candidate), Ok(1));
}

#[test]
fn invalid_configured_selection_still_applies_a_reported_dependency_loss() {
    let mut builder = KernelBuilder::new();
    builder
        .register_configured(
            Manifest::new("store").provides::<Store>(1),
            |ctx, value: &String| ctx.publish::<Store>(Box::new(value.clone())),
        )
        .unwrap();
    builder
        .register(
            Manifest::new("view")
                .requires::<Store>(1)
                .provides::<View>(0),
            |ctx| ctx.publish::<View>(Box::new(10)),
        )
        .unwrap();
    let kernel = builder.build();
    let valid = [
        ComponentSelection::configured("store", String::from("data")),
        ComponentSelection::new("view"),
    ];
    kernel
        .commit(kernel.prepare_configured("main", &valid).unwrap())
        .unwrap();
    let old = kernel.service::<View>("main").unwrap();
    let invalid = [
        ComponentSelection::configured("store", 0u16),
        ComponentSelection::new("view"),
    ];
    assert!(matches!(
        kernel.reconcile_configured("main", &invalid, &["view"]),
        Err(ReconcileError::Prepare(
            PrepareError::ConfigurationMismatch {
                component: "store",
                ..
            }
        ))
    ));
    assert_eq!(
        old.call(|value, _| *value),
        Err(CallError::Withdrawn("view"))
    );
    assert_eq!(kernel.status("main").revision, 2);
    assert!(kernel.service::<Store>("main").is_none());
}
