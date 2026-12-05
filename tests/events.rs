use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use aios_kernel::{
    AssemblyError, ClosedScope, CommitEvent, ComponentEvents, EventBatch, EventError,
    EventWaitError, Kernel, KernelBuilder, Manifest, MessageError, PrepareError, ReconcileError,
    ScopeChange, ScopeClosure, ScopeLimits, ScopePhase, ScopeStatus, Service, ServiceId, Topic,
    TopicId,
};

struct Update;
impl Topic for Update {
    const ID: TopicId = TopicId {
        name: "test.update",
        major: 1,
    };
    type Payload = u64;
}

struct Noise;
impl Topic for Noise {
    const ID: TopicId = TopicId {
        name: "test.noise",
        major: 1,
    };
    type Payload = ();
}

struct Writer;
impl Service for Writer {
    const ID: ServiceId = ServiceId {
        name: "test.writer",
        major: 1,
    };
    type Api = ComponentEvents;
}

struct Reader;
impl Service for Reader {
    const ID: ServiceId = ServiceId {
        name: "test.reader",
        major: 1,
    };
    type Api = ComponentEvents;
}

fn register_writer(builder: &mut KernelBuilder) {
    builder
        .register(
            Manifest::new("writer")
                .emits::<Update>()
                .emits::<Noise>()
                .provides::<Writer>(0),
            |ctx| {
                let events = ctx.events();
                assert_eq!(
                    events.publish::<Update>(0),
                    Err(MessageError::Inactive("writer"))
                );
                ctx.publish::<Writer>(Box::new(events))
            },
        )
        .unwrap();
}

fn register_topics(builder: &mut KernelBuilder) {
    register_writer(builder);
    builder
        .register(
            Manifest::new("reader")
                .observes::<Update>()
                .observes_lifecycle()
                .provides::<Reader>(0),
            |ctx| {
                let events = ctx.events();
                assert!(matches!(
                    events.subscribe::<Update>()?.poll(),
                    Err(MessageError::Inactive("reader"))
                ));
                ctx.publish::<Reader>(Box::new(events))
            },
        )
        .unwrap();
}

fn events<S: Service<Api = ComponentEvents>>(kernel: &Kernel, scope: &str) -> ComponentEvents {
    kernel
        .service::<S>(scope)
        .unwrap()
        .call(|events, _| events.clone())
        .unwrap()
}

#[derive(Default)]
struct EventWake {
    kernel: Weak<Kernel>,
    count: AtomicUsize,
}

impl Wake for EventWake {
    fn wake(self: Arc<Self>) {
        if let Some(kernel) = self.kernel.upgrade() {
            // Reentering a read proves the host waker runs off the state lock.
            let _ = kernel.status("main");
        }
        self.count.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn notifications_follow_commit_order_and_exclude_prepared_candidates() {
    let mut builder = KernelBuilder::new();
    builder
        .register(Manifest::new("component"), |_| Ok(()))
        .unwrap();
    let kernel = builder.build();
    let (current, mut cursor) = kernel.subscribe("main");
    assert_eq!(current.revision, 0);

    let prepared = kernel.prepare("main", &["component"]).unwrap();
    assert_eq!(
        kernel.poll_events(&mut cursor).unwrap(),
        EventBatch::Events(vec![])
    );
    kernel.commit(prepared).unwrap();
    kernel
        .commit(kernel.prepare("another", &[]).unwrap())
        .unwrap();
    kernel.commit(kernel.prepare("main", &[]).unwrap()).unwrap();

    assert_eq!(
        kernel.poll_events(&mut cursor).unwrap(),
        EventBatch::Events(vec![
            CommitEvent {
                scope: "main".into(),
                revision: 1,
                components: vec!["component"],
                change: ScopeChange::Assembly,
            },
            CommitEvent {
                scope: "main".into(),
                revision: 2,
                components: vec![],
                change: ScopeChange::Assembly,
            },
        ])
    );
    assert_eq!(
        kernel.poll_events(&mut cursor).unwrap(),
        EventBatch::Events(vec![])
    );
    let foreign = KernelBuilder::new().build();
    assert!(foreign.poll_events(&mut cursor).is_err());
}

#[test]
fn a_slow_subscriber_recovers_from_the_latest_committed_snapshot() {
    let mut builder = KernelBuilder::new();
    builder.event_capacity(NonZeroUsize::MIN);
    let kernel = builder.build();
    let (_, mut cursor) = kernel.subscribe("main");
    for _ in 0..2 {
        kernel.commit(kernel.prepare("main", &[]).unwrap()).unwrap();
    }

    assert_eq!(
        kernel.poll_events(&mut cursor).unwrap(),
        EventBatch::Resync(ScopeStatus {
            revision: 2,
            components: vec![]
        })
    );
    kernel.commit(kernel.prepare("main", &[]).unwrap()).unwrap();
    assert_eq!(
        kernel.poll_events(&mut cursor).unwrap(),
        EventBatch::Events(vec![CommitEvent {
            scope: "main".into(),
            revision: 3,
            components: vec![],
            change: ScopeChange::Assembly,
        },])
    );
}

#[test]
fn registry_subscriptions_pair_full_metadata_with_the_next_lifecycle_change() {
    let mut builder = KernelBuilder::new();
    register_writer(&mut builder);
    let kernel = builder.build();
    assert!(kernel.subscribe_registry("main").is_none());
    kernel
        .open_scope(
            "main",
            ScopeLimits {
                lifecycle_history: NonZeroUsize::MIN,
                ..ScopeLimits::default()
            },
        )
        .unwrap();
    let (initial, mut cursor) = kernel.subscribe_registry("main").unwrap();
    assert_eq!(initial.revision(), 0);
    assert!(initial.services.is_empty());
    assert_eq!(
        kernel.commit(kernel.prepare("main", &["writer"]).unwrap()),
        Ok(1)
    );
    assert_eq!(
        kernel.poll_events(&mut cursor),
        Ok(EventBatch::Events(vec![CommitEvent {
            scope: "main".into(),
            revision: 1,
            components: vec!["writer"],
            change: ScopeChange::Assembly,
        }]))
    );

    for components in [&[][..], &["writer"][..]] {
        kernel
            .commit(kernel.prepare("main", components).unwrap())
            .unwrap();
    }
    assert_eq!(
        kernel.poll_events(&mut cursor),
        Ok(EventBatch::Resync(ScopeStatus {
            revision: 3,
            components: vec!["writer"],
        }))
    );
    let (baseline, mut recovered) = kernel.subscribe_registry("main").unwrap();
    assert_eq!(baseline.revision(), 3);
    assert_eq!(baseline.services[0].binding.service, Writer::ID);
    assert!(baseline.services[0].available);
    assert_eq!(
        kernel.poll_events(&mut recovered),
        Ok(EventBatch::Events(vec![]))
    );
    let observation = kernel.begin_availability_observation(&baseline).unwrap();
    kernel.report_availability(observation, &[]).unwrap();
    assert_eq!(
        kernel.poll_events(&mut recovered),
        Ok(EventBatch::Events(vec![CommitEvent {
            scope: "main".into(),
            revision: 4,
            components: vec![],
            change: ScopeChange::Withdrawal(vec!["writer"]),
        }]))
    );
    let (withdrawn, mut closing) = kernel.subscribe_registry("main").unwrap();
    assert_eq!(withdrawn.revision(), 4);
    assert!(!withdrawn.services[0].available);
    kernel.close_scope("main");
    assert!(kernel.subscribe_registry("main").is_none());
    assert_eq!(
        kernel.poll_events(&mut closing),
        Err(EventError::ScopeClosed)
    );
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);
    kernel.open_scope("main", ScopeLimits::default()).unwrap();
    let (reopened, mut current) = kernel.subscribe_registry("main").unwrap();
    assert_eq!(reopened.revision(), 0);
    assert_eq!(
        kernel.poll_events(&mut recovered),
        Err(EventError::ScopeClosed)
    );
    assert_eq!(
        kernel.poll_events(&mut current),
        Ok(EventBatch::Events(vec![]))
    );
}

#[test]
fn an_explicit_scope_binds_event_cursors_before_its_first_commit() {
    let kernel = KernelBuilder::new().build();
    let (_, mut before_open) = kernel.subscribe("compact");
    kernel
        .open_scope("compact", ScopeLimits::default())
        .unwrap();
    assert_eq!(
        kernel.poll_events(&mut before_open),
        Ok(EventBatch::Events(vec![]))
    );
    let (_, mut after_open) = kernel.subscribe("compact");
    kernel.close_scope("compact");
    assert_eq!(
        kernel
            .collect_scope_retired("compact", Duration::ZERO)
            .unwrap()
            .closed_scopes
            .len(),
        1
    );
    kernel
        .open_scope("compact", ScopeLimits::default())
        .unwrap();
    kernel
        .commit(kernel.prepare("compact", &[]).unwrap())
        .unwrap();
    for cursor in [&mut before_open, &mut after_open] {
        assert_eq!(kernel.poll_events(cursor), Err(EventError::ScopeClosed));
    }
}

#[test]
fn explicit_scope_profiles_bound_events_and_waits_independently() {
    let mut builder = KernelBuilder::new();
    register_topics(&mut builder);
    let kernel = builder.build();
    kernel
        .open_scope(
            "compact",
            ScopeLimits {
                lifecycle_history: NonZeroUsize::MIN,
                message_history_bytes: NonZeroUsize::new(7),
                async_event_waits: NonZeroUsize::MIN,
                ..ScopeLimits::default()
            },
        )
        .unwrap();
    kernel.open_scope("full", ScopeLimits::default()).unwrap();

    let (_, mut compact_cursor) = kernel.subscribe("compact");
    let (_, mut full_cursor) = kernel.subscribe("full");
    for scope in ["compact", "full"] {
        for _ in 0..2 {
            kernel
                .commit(kernel.prepare(scope, &["writer", "reader"]).unwrap())
                .unwrap();
        }
    }
    assert!(matches!(
        kernel.poll_events(&mut compact_cursor).unwrap(),
        EventBatch::Resync(_)
    ));
    assert!(
        matches!(kernel.poll_events(&mut full_cursor).unwrap(), EventBatch::Events(events) if events.len() == 2)
    );

    let compact_reader = events::<Reader>(&kernel, "compact");
    let full_reader = events::<Reader>(&kernel, "full");
    let mut first = compact_reader.subscribe::<Update>().unwrap();
    let mut second = compact_reader.subscribe::<Update>().unwrap();
    let mut independent = full_reader.subscribe::<Update>().unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    let mut first_wait = Box::pin(first.wait_async());
    let mut second_wait = Box::pin(second.wait_async());
    let mut independent_wait = Box::pin(independent.wait_async());
    assert!(first_wait.as_mut().poll(&mut cx).is_pending());
    assert!(matches!(
        second_wait.as_mut().poll(&mut cx),
        Poll::Ready(Err(MessageError::AsyncWaitLimit(1)))
    ));
    assert!(independent_wait.as_mut().poll(&mut cx).is_pending());
    let compact = kernel.scope_usage("compact").unwrap();
    assert_eq!(compact.lifecycle_events, 1);
    assert_eq!(compact.async_event_waits, 1);
    assert_eq!(compact.accounted_payload_bytes, Some(0));
    let full = kernel.scope_usage("full").unwrap();
    assert_eq!(full.lifecycle_events, 2);
    assert_eq!(full.async_event_waits, 1);
    assert_eq!(full.accounted_payload_bytes, None);
    assert_eq!(
        events::<Writer>(&kernel, "compact").publish::<Update>(1),
        Err(MessageError::PayloadLimit {
            topic: Update::ID,
            bytes: 8,
            limit: 7
        })
    );
    assert_eq!(
        events::<Writer>(&kernel, "full").publish::<Update>(1),
        Ok(1)
    );
    assert!(
        matches!(independent_wait.as_mut().poll(&mut cx), Poll::Ready(Ok(batch)) if batch.messages.len() == 1)
    );
    assert!(first_wait.as_mut().poll(&mut cx).is_pending());
    let compact = kernel.scope_usage("compact").unwrap();
    assert_eq!(compact.topic_messages, 0);
    assert_eq!(compact.async_event_waits, 1);
    let full = kernel.scope_usage("full").unwrap();
    assert_eq!(full.topic_messages, 1);
    assert_eq!(full.async_event_waits, 0);
    drop(first_wait);
    assert_eq!(kernel.scope_usage("compact").unwrap().async_event_waits, 0);
}

#[test]
fn native_topics_preserve_scope_and_instance_authority_across_commits() {
    let mut builder = KernelBuilder::new();
    builder.message_capacity(NonZeroUsize::MIN);
    register_topics(&mut builder);
    let kernel = builder.build();
    kernel
        .commit(kernel.prepare("first", &["writer"]).unwrap())
        .unwrap();
    let writer = events::<Writer>(&kernel, "first");
    writer.publish::<Update>(1).unwrap();
    writer.publish::<Update>(2).unwrap();

    for scope in ["first", "second"] {
        kernel
            .commit(kernel.prepare(scope, &["writer", "reader"]).unwrap())
            .unwrap();
    }
    let reader = events::<Reader>(&kernel, "first");
    let mut stream = reader.subscribe::<Update>().unwrap();
    let mut lifecycle = reader.subscribe_lifecycle().unwrap();
    let initial = stream.poll().unwrap();
    assert!(initial.messages.is_empty());
    assert!(!initial.lagged);
    let EventBatch::Events(changes) = lifecycle.poll().unwrap() else {
        panic!("expected activation event");
    };
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].revision, 2);
    assert_eq!(changes[0].components, ["reader", "writer"]);
    assert!(matches!(
        writer.subscribe::<Update>(),
        Err(MessageError::Forbidden { .. })
    ));
    assert_eq!(
        reader.publish::<Update>(42),
        Err(MessageError::Forbidden {
            component: "reader",
            topic: Update::ID,
        })
    );

    events::<Writer>(&kernel, "second")
        .publish::<Update>(100)
        .unwrap();
    writer.publish::<Update>(3).unwrap();
    assert_eq!(writer.publish::<Update>(4), Ok(4));
    writer.publish::<Noise>(()).unwrap();
    writer.publish::<Noise>(()).unwrap();
    let batch = stream.poll().unwrap();
    assert!(batch.lagged);
    assert_eq!(batch.messages.len(), 1);
    let message = &batch.messages[0];
    assert_eq!(
        (
            message.sequence,
            message.revision,
            message.publisher,
            *message.payload
        ),
        (4, 2, "writer", 4)
    );
    assert!(!stream.poll().unwrap().lagged);

    kernel
        .commit(kernel.prepare("first", &["writer"]).unwrap())
        .unwrap();
    kernel
        .commit(kernel.prepare("first", &["writer", "reader"]).unwrap())
        .unwrap();
    assert!(matches!(
        stream.poll(),
        Err(MessageError::Inactive("reader"))
    ));
    let mut replacement = events::<Reader>(&kernel, "first")
        .subscribe::<Update>()
        .unwrap();
    assert!(replacement.poll().unwrap().messages.is_empty());
    assert_eq!(writer.publish::<Update>(5), Ok(5));
    assert_eq!(*replacement.poll().unwrap().messages[0].payload, 5);
    let mut lifecycle = events::<Reader>(&kernel, "first")
        .subscribe_lifecycle()
        .unwrap();
    assert!(matches!(lifecycle.poll(), Ok(EventBatch::Events(_))));
    kernel
        .reconcile("first", &["reader", "writer"], &["reader"])
        .unwrap();
    let EventBatch::Events(changes) = lifecycle.poll().unwrap() else {
        panic!("expected withdrawal event");
    };
    assert_eq!(changes[0].change, ScopeChange::Withdrawal(vec!["writer"]));
    assert_eq!(changes[0].components, ["reader"]);
    assert_eq!(changes[1].change, ScopeChange::Assembly);
}

#[test]
fn scope_history_reports_a_gap_when_a_topic_is_fully_evicted() {
    let mut builder = KernelBuilder::new();
    builder.scope_message_limit(NonZeroUsize::MIN);
    register_topics(&mut builder);
    let kernel = builder.build();
    for scope in ["main", "other"] {
        kernel
            .commit(kernel.prepare(scope, &["writer", "reader"]).unwrap())
            .unwrap();
    }
    let writer = events::<Writer>(&kernel, "main");
    let mut reader = events::<Reader>(&kernel, "main")
        .subscribe::<Update>()
        .unwrap();
    let mut other_reader = events::<Reader>(&kernel, "other")
        .subscribe::<Update>()
        .unwrap();
    events::<Writer>(&kernel, "other")
        .publish::<Update>(90)
        .unwrap();

    let wake = Arc::new(EventWake::default());
    let waker = Waker::from(wake.clone());
    let mut context = Context::from_waker(&waker);
    let mut wait = Box::pin(reader.wait_async());
    assert!(wait.as_mut().poll(&mut context).is_pending());

    assert_eq!(writer.publish::<Update>(10), Ok(1));
    assert_eq!(writer.publish::<Noise>(()), Ok(1));
    assert_eq!(wake.count.load(Ordering::Relaxed), 1);
    let Poll::Ready(Ok(batch)) = wait.as_mut().poll(&mut context) else {
        panic!("expected a gap even with no messages left");
    };
    assert!(batch.lagged);
    assert!(batch.messages.is_empty());
    drop(wait);
    assert!(!reader.poll().unwrap().lagged);

    assert_eq!(writer.publish::<Update>(20), Ok(2));
    let batch = reader.poll().unwrap();
    assert!(!batch.lagged);
    assert_eq!(*batch.messages[0].payload, 20);
    let other = other_reader.poll().unwrap();
    assert!(!other.lagged);
    assert_eq!(*other.messages[0].payload, 90);
}

#[test]
fn scope_payload_budget_evicts_oldest_and_rejects_oversized_without_mutation() {
    struct Chunk;
    impl Topic for Chunk {
        const ID: TopicId = TopicId {
            name: "test.chunk",
            major: 1,
        };
        type Payload = Box<[u8]>;

        fn retained_bytes(payload: &Self::Payload) -> usize {
            std::mem::size_of_val(payload) + payload.len()
        }
    }

    let limit = std::mem::size_of::<Box<[u8]>>() + 8;
    let mut builder = KernelBuilder::new();
    builder.scope_message_bytes(NonZeroUsize::new(limit).unwrap());
    builder
        .register(
            Manifest::new("writer")
                .emits::<Update>()
                .emits::<Chunk>()
                .observes::<Update>()
                .observes::<Chunk>()
                .provides::<Writer>(0),
            |ctx| ctx.publish::<Writer>(Box::new(ctx.events())),
        )
        .unwrap();
    let kernel = builder.build();
    kernel
        .commit(kernel.prepare("main", &["writer"]).unwrap())
        .unwrap();
    let writer = events::<Writer>(&kernel, "main");
    let mut updates = writer.subscribe::<Update>().unwrap();
    let mut chunks = writer.subscribe::<Chunk>().unwrap();

    assert_eq!(writer.publish::<Update>(10), Ok(1));
    let usage = kernel.scope_usage("main").unwrap();
    assert_eq!(usage.topic_messages, 1);
    assert_eq!(usage.accounted_payload_bytes, Some(8));
    assert_eq!(writer.publish::<Chunk>(Box::new([1; 8])), Ok(1));
    let chunk_usage = kernel.scope_usage("main").unwrap();
    assert_eq!(chunk_usage.topic_messages, 1);
    assert_eq!(chunk_usage.accounted_payload_bytes, Some(limit));
    let batch = updates.poll().unwrap();
    assert!(batch.lagged);
    assert!(batch.messages.is_empty());

    assert_eq!(
        writer.publish::<Chunk>(Box::new([2; 9])),
        Err(MessageError::PayloadLimit {
            topic: Chunk::ID,
            bytes: limit + 1,
            limit
        })
    );
    assert_eq!(kernel.scope_usage("main"), Some(chunk_usage));
    let batch = chunks.poll().unwrap();
    assert!(!batch.lagged);
    assert_eq!(batch.messages.len(), 1);
    assert_eq!(&**batch.messages[0].payload, &[1; 8]);
    assert_eq!(writer.publish::<Chunk>(Box::new([3; 8])), Ok(2));
    assert_eq!(writer.publish::<Update>(20), Ok(2));
    assert!(chunks.poll().unwrap().lagged);
    assert_eq!(*updates.poll().unwrap().messages[0].payload, 20);
}

#[test]
fn async_topic_wait_preserves_lag_and_releases_its_registration_on_cancellation() {
    let mut builder = KernelBuilder::new();
    builder.message_capacity(NonZeroUsize::MIN);
    builder.async_event_wait_limit(NonZeroUsize::MIN);
    register_topics(&mut builder);
    let kernel = Arc::new(builder.build());
    for scope in ["main", "other"] {
        kernel
            .commit(kernel.prepare(scope, &["writer", "reader"]).unwrap())
            .unwrap();
    }
    let reader = events::<Reader>(&kernel, "main");
    let writer = events::<Writer>(&kernel, "main");
    let mut stream = reader.subscribe::<Update>().unwrap();
    let mut spare = reader.subscribe::<Update>().unwrap();
    let previous = Arc::new(EventWake::default());
    let current = Arc::new(EventWake {
        kernel: Arc::downgrade(&kernel),
        ..EventWake::default()
    });
    let previous_waker = Waker::from(previous.clone());
    let current_waker = Waker::from(current.clone());
    let mut context = Context::from_waker(&current_waker);

    let mut wait = Box::pin(stream.wait_async());
    fn assert_send(_: &impl Send) {}
    assert_send(&wait);
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&previous_waker))
            .is_pending()
    );
    assert!(wait.as_mut().poll(&mut context).is_pending());
    assert!(matches!(
        std::pin::pin!(spare.wait_async()).poll(&mut context),
        Poll::Ready(Err(MessageError::AsyncWaitLimit(1)))
    ));
    writer.publish::<Noise>(()).unwrap();
    events::<Writer>(&kernel, "other")
        .publish::<Update>(0)
        .unwrap();
    kernel
        .commit(kernel.prepare("main", &["writer", "reader"]).unwrap())
        .unwrap();
    assert_eq!(current.count.load(Ordering::Relaxed), 0);

    writer.publish::<Update>(1).unwrap();
    writer.publish::<Update>(2).unwrap();
    assert_eq!(previous.count.load(Ordering::Relaxed), 0);
    assert_eq!(current.count.load(Ordering::Relaxed), 1);
    let Poll::Ready(Ok(batch)) = wait.as_mut().poll(&mut context) else {
        panic!("expected messages after publication");
    };
    assert!(batch.lagged);
    assert_eq!(*batch.messages[0].payload, 2);
    drop(wait);

    // Advance to the latest event before observing the cancelled wait's slot.
    spare.poll().unwrap();
    let mut cancelled = Box::pin(stream.wait_async());
    assert!(cancelled.as_mut().poll(&mut context).is_pending());
    drop(cancelled);
    let mut retry = Box::pin(spare.wait_async());
    assert!(retry.as_mut().poll(&mut context).is_pending());
    writer.publish::<Update>(3).unwrap();
    assert_eq!(current.count.load(Ordering::Relaxed), 2);
    let Poll::Ready(Ok(batch)) = retry.as_mut().poll(&mut context) else {
        panic!("expected the next message");
    };
    assert_eq!(*batch.messages[0].payload, 3);
}

#[test]
fn host_lifecycle_waits_share_the_scope_quota_with_component_subscriptions() {
    let mut builder = KernelBuilder::new();
    builder.async_event_wait_limit(NonZeroUsize::MIN);
    register_topics(&mut builder);
    let kernel = Arc::new(builder.build());
    kernel
        .commit(kernel.prepare("main", &["writer", "reader"]).unwrap())
        .unwrap();
    let (registry, mut cursor) = kernel.subscribe_registry("main").unwrap();
    let writer = events::<Writer>(&kernel, "main");
    let mut updates = events::<Reader>(&kernel, "main")
        .subscribe::<Update>()
        .unwrap();
    let wakes = Arc::new(EventWake {
        kernel: Arc::downgrade(&kernel),
        ..EventWake::default()
    });
    let waker = Waker::from(wakes.clone());
    let mut context = Context::from_waker(&waker);
    let mut host_wait = Box::pin(kernel.wait_events_async(&mut cursor));
    fn assert_send(_: &impl Send) {}
    assert_send(&host_wait);
    assert!(host_wait.as_mut().poll(&mut context).is_pending());
    assert_eq!(kernel.scope_usage("main").unwrap().async_event_waits, 1);
    assert!(matches!(
        std::pin::pin!(updates.wait_async()).poll(&mut context),
        Poll::Ready(Err(MessageError::AsyncWaitLimit(1)))
    ));
    writer.publish::<Update>(7).unwrap();
    kernel
        .commit(kernel.prepare("other", &[]).unwrap())
        .unwrap();
    assert_eq!(wakes.count.load(Ordering::Relaxed), 0);
    drop(host_wait);
    assert_eq!(kernel.scope_usage("main").unwrap().async_event_waits, 0);
    assert_eq!(*updates.poll().unwrap().messages[0].payload, 7);

    let mut component_wait = Box::pin(updates.wait_async());
    assert!(component_wait.as_mut().poll(&mut context).is_pending());
    assert_eq!(
        std::pin::pin!(kernel.wait_events_async(&mut cursor)).poll(&mut context),
        Poll::Ready(Err(EventWaitError::AsyncWaitLimit(1)))
    );
    drop(component_wait);

    let mut host_wait = Box::pin(kernel.wait_events_async(&mut cursor));
    assert!(host_wait.as_mut().poll(&mut context).is_pending());
    let observation = kernel.begin_availability_observation(&registry).unwrap();
    kernel
        .report_availability(observation, &["reader"])
        .unwrap();
    assert_eq!(wakes.count.load(Ordering::Relaxed), 1);
    assert_eq!(
        host_wait.as_mut().poll(&mut context),
        Poll::Ready(Ok(EventBatch::Events(vec![CommitEvent {
            scope: "main".into(),
            revision: 2,
            components: vec!["reader"],
            change: ScopeChange::Withdrawal(vec!["writer"]),
        }])))
    );
    assert_eq!(kernel.scope_usage("main").unwrap().async_event_waits, 0);
}

#[test]
fn host_async_events_report_history_gaps_and_stop_at_scope_reopening() {
    let kernel = KernelBuilder::new().build();
    let foreign = KernelBuilder::new().build();
    let (_, mut early) = kernel.subscribe("main");
    let mut context = Context::from_waker(Waker::noop());
    assert_eq!(
        std::pin::pin!(foreign.wait_events_async(&mut early)).poll(&mut context),
        Poll::Ready(Err(EventWaitError::Cursor(EventError::ForeignKernel)))
    );
    let uncommitted = kernel.prepare("main", &[]).unwrap();
    assert_eq!(
        std::pin::pin!(kernel.wait_events_async(&mut early)).poll(&mut context),
        Poll::Ready(Err(EventWaitError::ScopeNotOpen))
    );
    drop(uncommitted);
    kernel
        .open_scope(
            "main",
            ScopeLimits {
                lifecycle_history: NonZeroUsize::MIN,
                async_event_waits: NonZeroUsize::MIN,
                ..ScopeLimits::default()
            },
        )
        .unwrap();
    let (empty, mut cursor) = kernel.subscribe_registry("main").unwrap();
    assert_eq!(empty.revision(), 0);
    let stale_wake = Arc::new(EventWake::default());
    let notify = Arc::new(EventWake::default());
    let previous_waker = Waker::from(stale_wake.clone());
    let waker = Waker::from(notify.clone());
    let mut context = Context::from_waker(&waker);
    let mut wait = Box::pin(kernel.wait_events_async(&mut cursor));
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&previous_waker))
            .is_pending()
    );
    assert!(wait.as_mut().poll(&mut context).is_pending());
    assert_eq!(kernel.commit(kernel.prepare("main", &[]).unwrap()), Ok(1));
    assert_eq!(stale_wake.count.load(Ordering::Relaxed), 0);
    assert_eq!(notify.count.load(Ordering::Relaxed), 1);
    assert_eq!(
        wait.as_mut().poll(&mut context),
        Poll::Ready(Ok(EventBatch::Events(vec![CommitEvent {
            scope: "main".into(),
            revision: 1,
            components: vec![],
            change: ScopeChange::Assembly,
        }])))
    );
    drop(wait);

    let mut wait = Box::pin(kernel.wait_events_async(&mut cursor));
    assert!(wait.as_mut().poll(&mut context).is_pending());
    for revision in [2, 3] {
        assert_eq!(
            kernel.commit(kernel.prepare("main", &[]).unwrap()),
            Ok(revision)
        );
    }
    assert_eq!(notify.count.load(Ordering::Relaxed), 2);
    assert_eq!(
        wait.as_mut().poll(&mut context),
        Poll::Ready(Ok(EventBatch::Resync(ScopeStatus {
            revision: 3,
            components: vec![],
        })))
    );
    drop(wait);

    let mut wait = Box::pin(kernel.wait_events_async(&mut cursor));
    assert!(wait.as_mut().poll(&mut context).is_pending());
    kernel.close_scope("main");
    assert_eq!(notify.count.load(Ordering::Relaxed), 3);
    assert_eq!(kernel.collect_retired(Duration::ZERO).pending, 0);
    kernel.open_scope("main", ScopeLimits::default()).unwrap();
    assert_eq!(
        wait.as_mut().poll(&mut context),
        Poll::Ready(Err(EventWaitError::Cursor(EventError::ScopeClosed)))
    );
    assert_eq!(kernel.scope_usage("main").unwrap().async_event_waits, 0);
}

#[test]
fn async_event_waits_wake_for_commits_withdrawal_and_scope_close() {
    let mut builder = KernelBuilder::new();
    register_topics(&mut builder);
    let kernel = Arc::new(builder.build());
    let selection = ["writer", "reader"];
    kernel
        .commit(kernel.prepare("main", &selection).unwrap())
        .unwrap();
    let notify = Arc::new(EventWake {
        kernel: Arc::downgrade(&kernel),
        ..EventWake::default()
    });
    let waker = Waker::from(notify.clone());
    let mut context = Context::from_waker(&waker);
    let reader = events::<Reader>(&kernel, "main");
    let mut updates = reader.subscribe::<Update>().unwrap();
    let mut lifecycle = reader.subscribe_lifecycle().unwrap();
    lifecycle.poll().unwrap();
    let mut update_wait = Box::pin(updates.wait_async());
    let mut lifecycle_wait = Box::pin(lifecycle.wait_async());
    assert!(update_wait.as_mut().poll(&mut context).is_pending());
    assert!(lifecycle_wait.as_mut().poll(&mut context).is_pending());

    kernel
        .commit(kernel.prepare("main", &selection).unwrap())
        .unwrap();
    assert_eq!(notify.count.load(Ordering::Relaxed), 1);
    let Poll::Ready(Ok(EventBatch::Events(changes))) = lifecycle_wait.as_mut().poll(&mut context)
    else {
        panic!("expected a committed lifecycle notification");
    };
    assert_eq!(changes[0].revision, 2);
    drop(lifecycle_wait);
    let mut lifecycle_wait = Box::pin(lifecycle.wait_async());
    assert!(lifecycle_wait.as_mut().poll(&mut context).is_pending());
    // This applies a withdrawal even though the new selection is invalid.
    assert!(matches!(
        kernel.reconcile("main", &["unknown"], &["writer"]),
        Err(ReconcileError::Prepare(_))
    ));
    assert_eq!(notify.count.load(Ordering::Relaxed), 3);
    assert!(matches!(
        update_wait.as_mut().poll(&mut context),
        Poll::Ready(Err(MessageError::Withdrawn("reader")))
    ));
    assert!(matches!(
        lifecycle_wait.as_mut().poll(&mut context),
        Poll::Ready(Err(MessageError::Withdrawn("reader")))
    ));

    kernel.reconcile("main", &selection, &selection).unwrap();
    let mut current = events::<Reader>(&kernel, "main")
        .subscribe::<Update>()
        .unwrap();
    let mut wait = Box::pin(current.wait_async());
    assert!(wait.as_mut().poll(&mut context).is_pending());
    assert!(matches!(
        kernel.close_scope("main"),
        ScopeClosure::Draining { .. }
    ));
    assert_eq!(notify.count.load(Ordering::Relaxed), 4);
    assert!(matches!(
        wait.as_mut().poll(&mut context),
        Poll::Ready(Err(MessageError::Inactive("reader")))
    ));
}

#[test]
fn an_activation_subscriber_receives_messages_and_wakes_when_withdrawn() {
    let mut builder = KernelBuilder::new();
    register_writer(&mut builder);
    builder
        .register(Manifest::new("broken"), |_| Err("cannot start".into()))
        .unwrap();
    let (started, ready) = mpsc::channel();
    let (received, observation) = mpsc::channel();
    let (ended, terminal) = mpsc::channel();
    let test_budget = Duration::from_secs(5);
    let wait_budget = Duration::from_secs(30);
    builder
        .register(
            Manifest::new("reader")
                .observes::<Update>()
                .observes_lifecycle()
                .provides::<Reader>(0),
            move |ctx| {
                let events = ctx.events();
                let mut stream = events.subscribe::<Update>()?;
                let (started, received, ended) = (started.clone(), received.clone(), ended.clone());
                ctx.spawn_on_activation("subscriber", move |_| {
                    started.send(())?;
                    let first = stream.wait(wait_budget)?;
                    received.send(*first.messages[0].payload)?;
                    ended.send(stream.wait(wait_budget).err())?;
                    Ok(())
                })?;
                ctx.publish::<Reader>(Box::new(events))
            },
        )
        .unwrap();
    let kernel = builder.build();
    let candidate = kernel.prepare("main", &["writer", "reader"]).unwrap();
    assert_eq!(ready.try_recv(), Err(mpsc::TryRecvError::Empty));
    kernel.commit(candidate).unwrap();
    ready.recv_timeout(test_budget).unwrap();
    let writer = events::<Writer>(&kernel, "main");
    writer.publish::<Update>(13).unwrap();
    assert_eq!(observation.recv_timeout(test_budget).unwrap(), 13);

    let mut lifecycle = events::<Reader>(&kernel, "main")
        .subscribe_lifecycle()
        .unwrap();
    assert!(matches!(lifecycle.poll(), Ok(EventBatch::Events(_))));
    let (sent, report) = mpsc::channel();
    let watcher = std::thread::spawn(move || {
        sent.send(lifecycle.wait(wait_budget).err()).unwrap();
    });
    assert!(matches!(
        kernel.reconcile("main", &["writer", "broken"], &["writer", "broken"]),
        Err(ReconcileError::Prepare(_))
    ));
    assert_eq!(
        terminal.recv_timeout(test_budget).unwrap(),
        Some(MessageError::Withdrawn("reader"))
    );
    assert_eq!(
        report.recv_timeout(test_budget).unwrap(),
        Some(MessageError::Withdrawn("reader"))
    );
    watcher.join().unwrap();
    assert_eq!(writer.publish::<Update>(14), Ok(2));
}

#[test]
fn topic_identity_is_shared_across_assemblies_and_failed_registration_is_atomic() {
    struct BadUpdate;
    impl Topic for BadUpdate {
        const ID: TopicId = Update::ID;
        type Payload = String;
    }
    struct OtherNoise;
    impl Topic for OtherNoise {
        const ID: TopicId = Noise::ID;
        type Payload = bool;
    }

    let mut builder = KernelBuilder::new();
    builder
        .register(Manifest::new("writer").emits::<Update>(), |_| Ok(()))
        .unwrap();
    assert_eq!(
        builder.register(
            Manifest::new("mixed")
                .emits::<Noise>()
                .observes::<BadUpdate>(),
            |_| Ok(())
        ),
        Err(AssemblyError::TopicMismatch(Update::ID))
    );
    builder
        .register(Manifest::new("mixed").emits::<OtherNoise>(), |_| Ok(()))
        .unwrap();
}

#[test]
fn evicted_message_payloads_are_dropped_outside_the_kernel_lock() {
    struct Owned;
    impl Topic for Owned {
        const ID: TopicId = TopicId {
            name: "test.owned",
            major: 1,
        };
        type Payload = PublishOnDrop;
    }
    struct PublishOnDrop(ComponentEvents);
    impl Drop for PublishOnDrop {
        fn drop(&mut self) {
            let _ = self.0.publish::<Update>(77);
        }
    }

    let mut builder = KernelBuilder::new();
    builder.scope_message_limit(NonZeroUsize::MIN);
    builder
        .register(
            Manifest::new("writer")
                .emits::<Owned>()
                .emits::<Update>()
                .emits::<Noise>()
                .provides::<Writer>(0),
            |ctx| ctx.publish::<Writer>(Box::new(ctx.events())),
        )
        .unwrap();
    builder
        .register(
            Manifest::new("reader")
                .observes::<Update>()
                .provides::<Reader>(0),
            |ctx| ctx.publish::<Reader>(Box::new(ctx.events())),
        )
        .unwrap();
    let kernel = std::sync::Arc::new(builder.build());
    kernel
        .commit(kernel.prepare("main", &["writer", "reader"]).unwrap())
        .unwrap();
    let writer = events::<Writer>(&kernel, "main");
    let mut reader = events::<Reader>(&kernel, "main")
        .subscribe::<Update>()
        .unwrap();
    let (sent, done) = mpsc::channel();
    let running_kernel = kernel.clone();
    let worker = std::thread::spawn(move || {
        writer
            .publish::<Owned>(PublishOnDrop(writer.clone()))
            .unwrap();
        writer.publish::<Noise>(()).unwrap();
        sent.send(()).unwrap();
        drop(running_kernel);
    });
    done.recv_timeout(Duration::from_secs(5)).unwrap();
    worker.join().unwrap();
    assert_eq!(*reader.poll().unwrap().messages[0].payload, 77);
}

#[test]
fn reopening_a_scope_starts_new_history_and_rejects_previous_authority() {
    let mut builder = KernelBuilder::new();
    builder.scope_limit(NonZeroUsize::MIN);
    register_topics(&mut builder);
    let kernel = builder.build();
    let configured = ["reader", "writer"];
    let (_, mut old_cursor) = kernel.subscribe("main");
    kernel
        .commit(kernel.prepare("main", &configured).unwrap())
        .unwrap();
    assert!(
        matches!(kernel.poll_events(&mut old_cursor), Ok(EventBatch::Events(changes)) if changes.len() == 1)
    );
    let writer = events::<Writer>(&kernel, "main");
    let mut old_stream = events::<Reader>(&kernel, "main")
        .subscribe::<Update>()
        .unwrap();
    assert_eq!(writer.publish::<Update>(1), Ok(1));
    assert_eq!(writer.publish::<Update>(2), Ok(2));

    assert_eq!(
        kernel.close_scope("main"),
        ScopeClosure::Draining {
            preparations: 0,
            retirements: 1
        }
    );
    assert_eq!(
        kernel.poll_events(&mut old_cursor),
        Err(EventError::ScopeClosed)
    );
    assert_eq!(
        writer.publish::<Update>(3),
        Err(MessageError::Inactive("writer"))
    );
    assert!(matches!(
        old_stream.poll(),
        Err(MessageError::Inactive("reader"))
    ));
    let closed = kernel.collect_retired(Duration::ZERO);
    assert_eq!(
        closed.closed_scopes,
        [ClosedScope {
            scope: "main".into(),
            message_drop_failures: 0
        }]
    );
    assert_eq!(kernel.status("main"), ScopeStatus::default());

    let prepared = kernel.prepare("main", &configured).unwrap();
    assert_eq!(
        kernel.poll_events(&mut old_cursor),
        Err(EventError::ScopeClosed)
    );
    let (_, mut current) = kernel.subscribe("main");
    assert_eq!(kernel.commit(prepared), Ok(1));
    assert!(
        matches!(kernel.poll_events(&mut current), Ok(EventBatch::Events(changes)) if changes.len() == 1 && changes[0].revision == 1)
    );
    assert_eq!(
        kernel.poll_events(&mut old_cursor),
        Err(EventError::ScopeClosed)
    );
    assert_eq!(
        writer.publish::<Update>(3),
        Err(MessageError::Inactive("writer"))
    );
    let mut stream = events::<Reader>(&kernel, "main")
        .subscribe::<Update>()
        .unwrap();
    assert!(stream.poll().unwrap().messages.is_empty());
    assert_eq!(
        events::<Writer>(&kernel, "main").publish::<Update>(4),
        Ok(1)
    );
    assert_eq!(*stream.poll().unwrap().messages[0].payload, 4);
}

#[test]
fn closing_scope_retains_its_slot_without_blocking_another_scope_cleanup() {
    struct Owned;
    impl Topic for Owned {
        const ID: TopicId = TopicId {
            name: "test.scope.owned",
            major: 1,
        };
        type Payload = OnDispose;
    }
    struct OnDispose(mpsc::Sender<()>, std::sync::Mutex<mpsc::Receiver<()>>);
    impl Drop for OnDispose {
        fn drop(&mut self) {
            self.0.send(()).unwrap();
            self.1
                .get_mut()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            panic!("test message destructor");
        }
    }

    let mut builder = KernelBuilder::new();
    builder.scope_limit(NonZeroUsize::new(2).unwrap());
    builder
        .register(
            Manifest::new("writer")
                .emits::<Owned>()
                .provides::<Writer>(0),
            |ctx| ctx.publish::<Writer>(Box::new(ctx.events())),
        )
        .unwrap();
    let kernel = std::sync::Arc::new(builder.build());
    kernel
        .commit(kernel.prepare("main", &["writer"]).unwrap())
        .unwrap();
    kernel
        .commit(kernel.prepare("parallel", &[]).unwrap())
        .unwrap();
    let (entered, ready) = mpsc::channel();
    let (finish, resume) = mpsc::channel();
    events::<Writer>(&kernel, "main")
        .publish::<Owned>(OnDispose(entered, std::sync::Mutex::new(resume)))
        .unwrap();
    assert_eq!(kernel.scope_usage("main").unwrap().topic_messages, 1);
    assert!(matches!(
        kernel.close_scope("main"),
        ScopeClosure::Draining { .. }
    ));
    assert!(matches!(
        kernel.close_scope("parallel"),
        ScopeClosure::Draining { .. }
    ));

    let collector = kernel.clone();
    let worker = std::thread::spawn(move || {
        collector
            .collect_scope_retired("main", Duration::ZERO)
            .unwrap()
    });
    ready.recv_timeout(Duration::from_secs(5)).unwrap();
    let usage = kernel.scope_usage("main").unwrap();
    assert_eq!(usage.phase, ScopePhase::Purging);
    assert_eq!(usage.topic_messages, 0);
    assert!(matches!(
        kernel.prepare("other", &[]),
        Err(PrepareError::ScopeLimit(2))
    ));
    assert!(matches!(
        kernel.prepare("main", &[]),
        Err(PrepareError::ScopeClosing(_))
    ));
    assert_eq!(
        kernel.collect_retired(Duration::ZERO).closed_scopes,
        [ClosedScope {
            scope: "parallel".into(),
            message_drop_failures: 0
        }]
    );
    assert_eq!(kernel.commit(kernel.prepare("other", &[]).unwrap()), Ok(1));
    finish.send(()).unwrap();
    assert_eq!(
        worker.join().unwrap().closed_scopes,
        [ClosedScope {
            scope: "main".into(),
            message_drop_failures: 1
        }]
    );
    assert_eq!(kernel.close_scope("main"), ScopeClosure::Closed);
    assert_eq!(kernel.scope_usage("main"), None);
}
