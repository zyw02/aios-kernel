use aios_kernel::{
    AssemblyError, ComponentBatch, Manifest, ServiceFuture, StartContext, StartResult,
};
use composition_contracts::{ReadText, TextSource};

pub const ID: &str = "expanded-source";
pub const NAME: &str = "expanded";
pub const RECOVERY_ID: &str = "recovery-source";
pub const RECOVERY_NAME: &str = "recovered";

pub fn register(batch: &mut ComponentBatch) -> Result<(), AssemblyError> {
    batch.register_configured(
        Manifest::new(ID).provides_named::<TextSource>(NAME, 1),
        |context, text: &String| publish(context, NAME, text),
    )
}

pub fn register_recovery(
    batch: &mut ComponentBatch,
    wait_until_ready: impl Fn() -> ServiceFuture<'static, StartResult> + Send + Sync + 'static,
) -> Result<(), AssemblyError> {
    batch.register_configured_async(
        Manifest::new(RECOVERY_ID).provides_named::<TextSource>(RECOVERY_NAME, 1),
        move |context, text: &String| {
            let ready = wait_until_ready();
            Box::pin(async move {
                ready.await?;
                publish(context, RECOVERY_NAME, text)
            })
        },
    )
}

fn publish(context: &mut StartContext<'_>, name: &'static str, text: &str) -> StartResult {
    if text.trim().is_empty() {
        return Err("expanded source needs nonempty text".into());
    }
    context.publish_named::<TextSource>(name, Box::new(ExpandedText(text.to_owned())))
}

struct ExpandedText(String);

impl ReadText for ExpandedText {
    fn text(&self) -> &str {
        &self.0
    }
}
