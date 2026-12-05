//! Closing a turn, whichever backend ran it.

use uniji_protocol::entry::EntryId;
use uniji_protocol::entry::{EntryBody, ErrorBody, TranscriptEntry, v2};
use uniji_protocol::envelope::RpcError;

/// The `_sh.uniji/error` a failed turn records before its end, keeping the `error`
/// object's code.
#[must_use]
pub fn failure(error: &RpcError) -> EntryBody {
    EntryBody::Error(ErrorBody {
        message: error.message.clone(),
        code: Some(error.code.to_string()),
        failure: None,
    })
}

/// A backend can end a turn with a call still running, as a call that archives its
/// own workspace and a turn lost with its connection do; each is settled as
/// cancelled, oldest first, before the turn's end is recorded.
#[must_use]
pub fn cancel_open_calls(entries: &[TranscriptEntry]) -> Vec<(EntryId, EntryBody)> {
    let turn = entries
        .iter()
        .rev()
        .take_while(|entry| !matches!(entry.body, EntryBody::TurnEnd(_)))
        .count();
    cancel_calls_in(&entries[entries.len() - turn..], false)
}

/// A background shell or `Monitor` outlives the turn that started it, so its
/// call can still read running after the turn ended. When the process that
/// ran it is gone, every such call in the transcript is settled as cancelled,
/// oldest first.
#[must_use]
pub fn cancel_live_calls(entries: &[TranscriptEntry]) -> Vec<(EntryId, EntryBody)> {
    cancel_calls_in(entries, true)
}

fn cancel_calls_in(entries: &[TranscriptEntry], include_paused: bool) -> Vec<(EntryId, EntryBody)> {
    entries
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::ToolCallUpdate(call)
                if match call.status.value() {
                    Some(v2::ToolCallStatus::InProgress | v2::ToolCallStatus::Pending) => true,
                    Some(v2::ToolCallStatus::Paused) => include_paused,
                    _ => false,
                } =>
            {
                let settled = call.clone().status(v2::ToolCallStatus::Cancelled);
                Some((entry.id, EntryBody::ToolCallUpdate(settled)))
            }
            _ => None,
        })
        .collect()
}
