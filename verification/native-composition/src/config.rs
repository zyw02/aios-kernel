use std::error::Error;
use std::fs;
use std::io;
use std::path::Path;

use aios_kernel::{ComponentSelection, Kernel};
use native_composition_check::{LOCAL_SOURCE, formatter_route};

use crate::{PROFILE, collect, print_report};

#[derive(PartialEq, Eq)]
struct ProfileConfig {
    source: String,
    text: String,
}

impl ProfileConfig {
    fn read(path: &Path) -> Result<Self, Box<dyn Error>> {
        let content = fs::read_to_string(path)?;
        let mut source = None;
        let mut text = None;
        for (index, line) in content.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let number = index + 1;
            let (key, value) = line
                .split_once('=')
                .ok_or_else(|| format!("line {number}: expected key=value"))?;
            let key = key.trim();
            let field = match key {
                "source" => &mut source,
                "text" => &mut text,
                _ => return Err(format!("line {number}: unknown key {key:?}").into()),
            };
            if field.replace(value.trim().to_owned()).is_some() {
                return Err(format!("line {number}: duplicate key {key:?}").into());
            }
        }
        Ok(Self {
            source: source.ok_or("missing source")?,
            text: text.ok_or("missing text")?,
        })
    }

    fn selections(
        &self,
        kernel: &Kernel,
    ) -> Result<[ComponentSelection<'static>; 2], Box<dyn Error>> {
        let provider = match self.source.as_str() {
            "primary" => LOCAL_SOURCE,
            #[cfg(feature = "standard")]
            composition_expanded_source::NAME => composition_expanded_source::ID,
            #[cfg(feature = "enhanced")]
            composition_expanded_source::RECOVERY_NAME => composition_expanded_source::RECOVERY_ID,
            source => return Err(format!("source {source:?} is not available in {PROFILE}").into()),
        };
        Ok([
            ComponentSelection::configured(provider, self.text.clone()),
            formatter_route(kernel, &self.source)?,
        ])
    }
}

fn apply(
    kernel: &Kernel,
    current: &mut Option<ProfileConfig>,
    path: &Path,
) -> Result<(), Box<dyn Error>> {
    let config =
        ProfileConfig::read(path).map_err(|error| format!("{}: {error}", path.display()))?;
    if current.as_ref() == Some(&config) {
        return Ok(());
    }
    let snapshot = kernel.registry(PROFILE).ok_or("scope is unavailable")?;
    let preview = kernel.preview_configured_at(&snapshot, &config.selections(kernel)?)?;
    #[cfg(feature = "enhanced")]
    let candidate = run_startup(kernel.prepare_preview_async(preview, None))?;
    #[cfg(not(feature = "enhanced"))]
    let candidate = kernel.prepare_preview(preview)?;
    kernel.commit(candidate)?;
    *current = Some(config);
    Ok(())
}

pub(super) fn run(kernel: &Kernel, path: &Path, interactive: bool) -> Result<(), Box<dyn Error>> {
    let mut current = None;
    apply(kernel, &mut current, path)?;
    print_report(kernel)?;
    if interactive {
        for command in io::stdin().lines() {
            let command = command?;
            match command.trim() {
                "read" => {
                    print_report(kernel)?;
                }
                "quit" => break,
                input => {
                    let Some(path) = input.strip_prefix("apply ") else {
                        eprintln!("expected apply <path>, read or quit");
                        continue;
                    };
                    match apply(kernel, &mut current, Path::new(path.trim())) {
                        Ok(()) => {
                            collect(kernel)?;
                            print_report(kernel)?;
                        }
                        Err(error) => eprintln!("apply rejected: {error}"),
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(feature = "enhanced")]
fn run_startup<F: std::future::Future>(future: F) -> F::Output {
    use std::sync::Arc;
    use std::task::{Context, Poll, Wake, Waker};
    use std::thread::{self, Thread};

    struct Notify(Thread);

    impl Wake for Notify {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }

    let waker = Waker::from(Arc::new(Notify(thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => thread::park(),
        }
    }
}
