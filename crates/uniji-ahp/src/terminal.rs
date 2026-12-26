//! An AHP terminal channel read as the `terminal_update` entry its URI names.

use ahp_types::StateAction;
use ahp_types::state::{TerminalContentPart, TerminalLifecycleState, TerminalState};
use data_encoding::BASE64;
use uniji_protocol::entry::v2;

/// What one reading of a terminal changes of its entry.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Change {
    Patch(Box<v2::TerminalUpdate>),
    Append(v2::TerminalOutputChunk),
}

/// The terminal as its snapshot holds it, its output replacing whatever the entry held.
pub(crate) fn snapshot(terminal_id: &str, state: &TerminalState) -> Change {
    let output: String = state
        .content
        .iter()
        .map(|part| match part {
            TerminalContentPart::Unclassified(part) => part.value.as_str(),
            TerminalContentPart::Command(part) => part.output.as_str(),
            TerminalContentPart::Unknown(_) => "",
        })
        .collect();
    let mut update = v2::TerminalUpdate::new(terminal_id.to_string())
        .output(v2::TerminalOutput::new(BASE64.encode(output.as_bytes())));
    if let TerminalLifecycleState::Exited(exited) = &state.lifecycle {
        update = update.exit_status(v2::TerminalExitStatus::new().exit_code(exited.exit_code));
    }
    Change::Patch(Box::new(update))
}

/// What a terminal channel's action changes, when it changes what the entry shows.
pub(crate) fn action(terminal_id: &str, action: &StateAction) -> Option<Change> {
    match action {
        StateAction::TerminalData(data) if !data.data.is_empty() => {
            Some(Change::Append(v2::TerminalOutputChunk::new(
                terminal_id.to_string(),
                BASE64.encode(data.data.as_bytes()),
            )))
        }
        StateAction::TerminalExited(exited) => Some(Change::Patch(Box::new(
            v2::TerminalUpdate::new(terminal_id.to_string())
                .exit_status(v2::TerminalExitStatus::new().exit_code(exited.exit_code)),
        ))),
        StateAction::TerminalCleared(_) => Some(Change::Patch(Box::new(
            v2::TerminalUpdate::new(terminal_id.to_string())
                .output(v2::TerminalOutput::new(String::new())),
        ))),
        _ => None,
    }
}
