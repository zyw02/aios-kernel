use aios_kernel::{AssemblyError, ComponentBatch, Manifest};
use composition_contracts::{ReadText, TextSource};

pub const ID: &str = "expanded-source";
pub const NAME: &str = "expanded";

pub fn register(batch: &mut ComponentBatch) -> Result<(), AssemblyError> {
    batch.register_configured(
        Manifest::new(ID).provides_named::<TextSource>(NAME, 1),
        |context, text: &String| {
            if text.trim().is_empty() {
                return Err("expanded source needs nonempty text".into());
            }
            context.publish_named::<TextSource>(NAME, Box::new(ExpandedText(text.clone())))
        },
    )
}

struct ExpandedText(String);

impl ReadText for ExpandedText {
    fn text(&self) -> &str {
        &self.0
    }
}
