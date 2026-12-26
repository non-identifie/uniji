//! What the shim tests read an install and an event back by.

use serde_json::Value;
use uniji_config::HookInput;

use super::{Agent, Machine, ShimError, codex};

/// Whether an agent's hook is in place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum State {
    /// No file has it.
    Missing,
    /// It is there, and an install would change it.
    Outdated,
    /// It is what an install writes, and the agent runs none of it until it is trusted.
    Untrusted,
    /// It is what an install writes.
    Current,
}

impl Agent {
    /// Codex is started to say whether it trusts a current hook.
    pub(super) fn state(self, machine: &Machine<'_>) -> Result<State, ShimError> {
        let mut installed = false;
        let mut current = true;
        let mut approved = true;
        for file in self.files(machine) {
            let text = file.read()?;
            let is_current = file.edited(&text, &file.with)? == text;
            if file.is_approval {
                approved = is_current;
                continue;
            }
            installed |= file.edited(&text, &file.without)? != text;
            current &= is_current;
        }
        let trusted = || codex::trusts(machine, &codex::commands(machine.uniji));
        Ok(match (installed, current) {
            (_, true) if !approved => State::Untrusted,
            (_, true) if self == Self::Codex && !trusted()? => State::Untrusted,
            (_, true) => State::Current,
            (true, false) => State::Outdated,
            (false, false) => State::Missing,
        })
    }
}

/// The object a hook reads of what an agent's payload was read as.
pub(super) fn written(read: Result<HookInput, String>) -> Value {
    let input = read.expect("reads");
    if let HookInput::Tool(call) = &input {
        call.check().expect("a result where the event has one");
    }
    Value::Object(input.to_object().expect("encodes"))
}
