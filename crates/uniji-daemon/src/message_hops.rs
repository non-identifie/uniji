//! How many prompts may pass between sessions since a person last wrote.

use uniji_protocol::RpcError;
use uniji_server::sender::Sender;

use crate::state::SharedState;

/// Past this many, a prompt naming a sender is refused.
pub const MESSAGE_HOPS_MAX: u32 = 8;

/// A prompt's count: 0 from a person, else one more than its sender's last prompt or steer.
pub(crate) async fn next_hops(
    state: &SharedState,
    sender: Option<&Sender>,
) -> Result<u32, RpcError> {
    let Some(sender) = sender else {
        return Ok(0);
    };
    let current = state
        .sessions
        .lock()
        .await
        .get(&sender.session_id)
        .map_or(0, |entry| entry.message_hops);
    let next = current.saturating_add(1);
    if next > MESSAGE_HOPS_MAX {
        return Err(RpcError::invalid_request(format!(
            "{MESSAGE_HOPS_MAX} messages have passed between sessions since a person last wrote; \
             end the turn and leave the next step to the person"
        )));
    }
    Ok(next)
}

/// The count of the prompt or steer a session's agent just took.
pub(crate) async fn took(state: &SharedState, session_id: &str, hops: u32) {
    if let Some(entry) = state.sessions.lock().await.get_mut(session_id) {
        entry.message_hops = hops;
    }
}

/// Raises a session's count to `hops`, never lowering it, for a steer its agent may already act on.
pub(crate) async fn raise(state: &SharedState, session_id: &str, hops: u32) {
    if let Some(entry) = state.sessions.lock().await.get_mut(session_id) {
        entry.message_hops = entry.message_hops.max(hops);
    }
}

fn framing(sender: &uniji_server::sender::Sender) -> String {
    let id = &sender.session_id;
    let named = match &sender.title {
        Some(title) => format!("{id} (“{title}”)"),
        None => id.clone(),
    };
    format!(
        "From session {named}, another agent, not the person. \
         If it needs an answer, reply with send_message to {id}."
    )
}

pub(crate) fn framed(sender: &uniji_server::sender::Sender, message: &str) -> String {
    format!("{}\n\n{message}", framing(sender))
}

/// A prompt's text without the line [`framed`] put before it.
pub(crate) fn unframed<'a>(sender: &uniji_server::sender::Sender, text: &'a str) -> &'a str {
    text.strip_prefix(&framing(sender))
        .and_then(|rest| rest.strip_prefix("\n\n"))
        .unwrap_or(text)
}
