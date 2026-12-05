use std::future::pending;
use std::io::{self, Write};
use std::num::NonZeroUsize;
use std::sync::{Arc, mpsc};
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use aios_kernel::{
    KernelBuilder, Manifest, Service, ServiceFuture, ServiceId, StartResult, TaskContext,
};

const WAIT: Duration = Duration::from_secs(30);

struct Value;

impl Service for Value {
    const ID: ServiceId = ServiceId {
        name: "example.task.value",
        major: 1,
    };
    type Api = u32;
}

fn report_ready(task: &TaskContext<'_>, started: &mpsc::Sender<()>) -> StartResult {
    let value =
        task.with_services(|services| services.with_dependency::<Value, _>(|value, _| *value))??;
    assert_eq!(value, 42);
    started.send(())?;
    Ok(())
}

type Job = ServiceFuture<'static, ()>;

struct JobWake {
    index: usize,
    ready: mpsc::Sender<usize>,
}

impl Wake for JobWake {
    fn wake(self: Arc<Self>) {
        let _ = self.ready.send(self.index);
    }
}

fn main() -> StartResult {
    let mut args = std::env::args().skip(1);
    let shared = match args.next().as_deref() {
        Some("dedicated") => false,
        Some("shared") => true,
        _ => return Err("usage: task_scheduling <dedicated|shared> <task-count>".into()),
    };
    let count: NonZeroUsize = args.next().ok_or("task count is required")?.parse()?;
    let (started, ready) = mpsc::channel();
    let (schedule, scheduled) = mpsc::channel::<Job>();
    let mut builder = KernelBuilder::new();
    builder.task_limit(count).kernel_task_limit(count);
    if shared {
        builder.async_task_executor(move |job| {
            let _ = schedule.send(job);
        });
    }
    builder.register(Manifest::new("value").provides::<Value>(0), |ctx| {
        ctx.publish::<Value>(Box::new(42))
    })?;
    builder.register(Manifest::new("workers").requires::<Value>(0), move |ctx| {
        for _ in 0..count.get() {
            let started = started.clone();
            if shared {
                ctx.spawn_critical_on_activation_async("read and wait", move |task| {
                    Box::pin(async move {
                        report_ready(&task, &started)?;
                        pending().await
                    })
                })?;
            } else {
                ctx.spawn_critical_on_activation("read and wait", move |task| {
                    report_ready(&task, &started)?;
                    if !task.wait(WAIT) {
                        return Err("a dedicated task did not receive cancellation".into());
                    }
                    Ok(())
                })?;
            }
        }
        Ok(())
    })?;
    let kernel = builder.build();
    let revision = kernel.commit(kernel.prepare("sample", &["value", "workers"])?)?;

    let (awaken, awakened) = mpsc::channel();
    let mut jobs = Vec::new();
    if shared {
        for index in 0..count.get() {
            let mut job = scheduled.recv_timeout(WAIT)?;
            let waker = Waker::from(Arc::new(JobWake {
                index,
                ready: awaken.clone(),
            }));
            assert!(
                job.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            jobs.push(Some((job, waker)));
        }
    }
    for _ in 0..count.get() {
        ready.recv_timeout(WAIT)?;
    }
    assert_eq!(
        kernel.scope_usage("sample").unwrap().managed_tasks,
        count.get()
    );

    println!("ready at revision {revision}");
    io::stdout().flush()?;
    io::stdin().read_line(&mut String::new())?;

    kernel.close_scope("sample");
    if shared {
        for _ in 0..count.get() {
            let index = awakened.recv_timeout(WAIT)?;
            let (mut job, waker) = jobs[index].take().ok_or("task woke more than once")?;
            assert!(
                job.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_ready()
            );
        }
    }
    let report = kernel
        .collect_scope_retired("sample", WAIT)
        .ok_or("missing scope while draining tasks")?;
    assert_eq!(report.pending, 0);
    assert_eq!(report.closed_scopes.len(), 1);
    assert_eq!(report.cleaned.len(), 1);
    assert!(report.cleaned[0].task_failures.is_empty());
    assert!(report.cleaned[0].failures.is_empty());
    assert!(kernel.scope_usage("sample").is_none());
    Ok(())
}
