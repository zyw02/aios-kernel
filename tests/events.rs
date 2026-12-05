use std::num::NonZeroUsize;

use aios_kernel::{CommitEvent, EventBatch, KernelBuilder, Manifest, ScopeChange, ScopeStatus};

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
