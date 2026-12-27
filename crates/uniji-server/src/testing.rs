//! What the translators' tests share with this crate's: fixtures, a served client, and the
//! protocol cases they share.

pub mod cases;
mod client;

pub use client::ServedClient;

/// A `pi` provider's model list as a translator hands it to [`crate::model_ladder`]: tiered first.
pub const PI_MODELS_TIERED: &str = include_str!("../tests/fixtures/pi-models-tiered.json");
