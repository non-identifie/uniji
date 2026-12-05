//! What the daemon sets in an adapter's environment because `config.toml` asks.
//!
//! Distinct from the variables every adapter gets (`UNIJI_SOCKET` and the
//! like), which hand over a connection rather than carry a choice.

use std::collections::BTreeSet;

/// claude-agent-acp's switch past the rate-limit gate on prompt suggestions.
pub const FORCE_PROMPT_SUGGESTIONS: &str = "CLAUDE_CODE_ENABLE_PROMPT_SUGGESTION";

/// Adapter id → the variables the daemon adds to its environment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AdapterEnv {
    forcing_prompt_suggestions: BTreeSet<String>,
}

impl AdapterEnv {
    /// The adapters whose `force-prompt-suggestions` is set.
    #[must_use]
    pub fn forcing_prompt_suggestions(adapters: impl IntoIterator<Item = String>) -> Self {
        Self {
            forcing_prompt_suggestions: adapters.into_iter().collect(),
        }
    }

    pub(crate) fn of(&self, adapter: &str) -> Vec<(String, String)> {
        if self.forcing_prompt_suggestions.contains(adapter) {
            vec![(FORCE_PROMPT_SUGGESTIONS.to_string(), "true".to_string())]
        } else {
            Vec::new()
        }
    }
}
