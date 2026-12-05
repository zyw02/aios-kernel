use std::num::NonZeroUsize;
use std::sync::mpsc;
use std::time::Duration;

use aios_kernel::{
    AssemblyError, CommitEvent, ComponentEvents, EventBatch, Kernel, KernelBuilder, Manifest,
    MessageError, ReconcileError, ScopeChange, ScopeStatus, Service, ServiceId, Topic, TopicId,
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

fn register_topics(builder: &mut KernelBuilder) {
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
fn a_managed_subscriber_can_wait_for_messages_and_wakes_when_withdrawn() {
    let mut builder = KernelBuilder::new();
    register_topics(&mut builder);
    builder
        .register(Manifest::new("broken"), |_| Err("cannot start".into()))
        .unwrap();
    let kernel = builder.build();
    kernel
        .commit(kernel.prepare("main", &["writer", "reader"]).unwrap())
        .unwrap();
    let (started, ready) = mpsc::channel();
    let (received, observation) = mpsc::channel();
    let (ended, terminal) = mpsc::channel();
    let test_budget = Duration::from_secs(5);
    let wait_budget = Duration::from_secs(30);
    kernel
        .service::<Reader>("main")
        .unwrap()
        .call(|events, ctx| {
            let mut stream = events.subscribe::<Update>().unwrap();
            ctx.spawn_task("subscriber", move |_| {
                started.send(())?;
                let first = stream.wait(wait_budget)?;
                received.send(*first.messages[0].payload)?;
                ended.send(stream.wait(wait_budget).err())?;
                Ok(())
            })
        })
        .unwrap()
        .unwrap();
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
    struct PublishOnDrop(Option<ComponentEvents>);
    impl Drop for PublishOnDrop {
        fn drop(&mut self) {
            if let Some(events) = &self.0 {
                let _ = events.publish::<Update>(77);
            }
        }
    }

    let mut builder = KernelBuilder::new();
    builder.message_capacity(NonZeroUsize::MIN);
    builder
        .register(
            Manifest::new("writer")
                .emits::<Owned>()
                .emits::<Update>()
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
            .publish::<Owned>(PublishOnDrop(Some(writer.clone())))
            .unwrap();
        writer.publish::<Owned>(PublishOnDrop(None)).unwrap();
        sent.send(()).unwrap();
        drop(running_kernel);
    });
    done.recv_timeout(Duration::from_secs(5)).unwrap();
    worker.join().unwrap();
    assert_eq!(*reader.poll().unwrap().messages[0].payload, 77);
}
