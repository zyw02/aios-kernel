use std::error::Error;
use std::io::{self, Write};
use std::path::Path;
use std::time::Duration;

use aios_kernel::{ComponentSelection, Kernel, ScopeLimits};
use composition_contracts::Report;
use native_composition_check::{compact_limits, reference_kernel, render};

#[cfg(feature = "standard")]
use {
    aios_kernel::ComponentBatch, composition_expanded_source as expanded_source,
    native_composition_check::formatter_route,
};

mod config;

const PROFILE: &str = if cfg!(feature = "enhanced") {
    "enhanced"
} else if cfg!(feature = "standard") {
    "standard"
} else {
    "compact"
};

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let (config_path, interactive, hold) = match args.as_slice() {
        [] => (None, false, false),
        [arg] if arg == "--hold" => (None, false, true),
        [flag, path] if flag == "--config" => (Some(Path::new(path)), false, false),
        [flag, path, mode] if flag == "--config" && mode == "--interactive" => {
            (Some(Path::new(path)), true, false)
        }
        _ => return Err("expected --hold or --config <path> [--interactive]".into()),
    };
    let kernel = reference_kernel()?;
    let limits = if PROFILE == "compact" {
        compact_limits()
    } else {
        ScopeLimits::default()
    };
    kernel.open_scope(PROFILE, limits)?;

    #[cfg(feature = "standard")]
    {
        let mut batch = ComponentBatch::new();
        expanded_source::register(&mut batch)?;
        kernel.register_components(batch)?;
    }
    if let Some(path) = config_path {
        #[cfg(feature = "enhanced")]
        register_recovery_source(&kernel)?;
        config::run(&kernel, path, interactive)?;
    } else {
        run_demo(&kernel, hold)?;
    }
    kernel.close_scope(PROFILE);
    collect(&kernel)?;
    assert!(kernel.scope_usage(PROFILE).is_none());
    Ok(())
}

fn run_demo(kernel: &Kernel, hold: bool) -> Result<(), Box<dyn Error>> {
    #[cfg(not(feature = "standard"))]
    let initial = [
        ComponentSelection::configured(
            native_composition_check::LOCAL_SOURCE,
            String::from("compact"),
        ),
        ComponentSelection::new(composition_formatter::ID),
    ];
    #[cfg(feature = "standard")]
    let expanded =
        ComponentSelection::configured(expanded_source::ID, format!("{PROFILE} expanded"));
    #[cfg(all(feature = "standard", not(feature = "enhanced")))]
    let initial = [expanded, formatter_route(kernel, expanded_source::NAME)?];
    #[cfg(feature = "enhanced")]
    let initial = [
        ComponentSelection::configured(
            native_composition_check::LOCAL_SOURCE,
            String::from("enhanced primary"),
        ),
        ComponentSelection::new(composition_formatter::ID),
        expanded.clone(),
    ];
    kernel.commit(kernel.prepare_configured(PROFILE, &initial)?)?;

    #[cfg(feature = "enhanced")]
    recover(kernel, expanded)?;

    let expected = match PROFILE {
        "compact" => "Report: compact",
        "standard" => "Report: standard expanded",
        _ => "Report: enhanced recovered",
    };
    assert_eq!(print_report(kernel)?, expected);
    if hold {
        io::stdin().read_line(&mut String::new())?;
    }
    Ok(())
}

fn print_report(kernel: &Kernel) -> Result<String, Box<dyn Error>> {
    let report = kernel
        .service::<Report>(PROFILE)
        .ok_or("report is unavailable")?;
    let rendered = render(&report)?;
    println!("ready at revision {}", kernel.status(PROFILE).revision);
    println!("{rendered}");
    io::stdout().flush()?;
    Ok(rendered)
}

fn collect(kernel: &Kernel) -> Result<(), Box<dyn Error>> {
    let reaped = kernel
        .collect_scope_retired(PROFILE, Duration::ZERO)
        .ok_or("reference scope disappeared")?;
    assert_eq!(reaped.pending, 0);
    assert!(
        reaped
            .cleaned
            .iter()
            .all(|assembly| assembly.failures.is_empty()
                && assembly.task_failures.is_empty()
                && assembly.omitted_task_failures == 0)
    );
    Ok(())
}

#[cfg(feature = "enhanced")]
fn register_recovery_source(kernel: &Kernel) -> Result<(), aios_kernel::AssemblyError> {
    use std::future::poll_fn;
    use std::task::Poll;
    let mut batch = ComponentBatch::new();
    expanded_source::register_recovery(&mut batch, || {
        let mut first_poll = true;
        Box::pin(poll_fn(move |context| {
            if std::mem::take(&mut first_poll) {
                context.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(Ok(()))
            }
        }))
    })?;
    kernel.register_components(batch)
}

#[cfg(feature = "enhanced")]
fn recover(kernel: &Kernel, spare: ComponentSelection<'static>) -> Result<(), Box<dyn Error>> {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    register_recovery_source(kernel)?;
    let desired = [
        spare,
        formatter_route(kernel, expanded_source::RECOVERY_NAME)?,
        ComponentSelection::configured(
            expanded_source::RECOVERY_ID,
            String::from("enhanced recovered"),
        ),
    ];
    let available = [
        expanded_source::ID,
        expanded_source::RECOVERY_ID,
        composition_formatter::ID,
    ];
    let mut recovery =
        std::pin::pin!(kernel.reconcile_configured_async(PROFILE, &desired, &available, None));
    let mut context = Context::from_waker(Waker::noop());
    assert!(recovery.as_mut().poll(&mut context).is_pending());
    assert_eq!(kernel.status(PROFILE).revision, 2);
    assert!(kernel.service::<Report>(PROFILE).is_none());
    let Poll::Ready(result) = recovery.as_mut().poll(&mut context) else {
        return Err("fixture did not report readiness".into());
    };
    assert_eq!(result?.revision, 3);
    Ok(())
}
