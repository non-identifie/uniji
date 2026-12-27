//! How many prompts may pass between sessions since a person last wrote.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use uniji_protocol::RpcError;
use uniji_protocol::session::SessionId;
use uniji_server::sender::Sender;

use crate::state::SharedState;

/// Past this many, a prompt naming a sender is refused.
pub const MESSAGE_HOPS_MAX: u32 = 8;

/// The counts of the sessions on relayed servers, which keep none themselves.
#[derive(Debug, Default)]
pub(crate) struct RelayedHops(Mutex<HashMap<SessionId, u32>>);

/// What a message changed of a relayed session's count, to undo it when its server refuses it.
#[must_use]
pub(crate) struct Counted {
    session: SessionId,
    before: u32,
    now: u32,
}

impl RelayedHops {
    fn held(&self) -> MutexGuard<'_, HashMap<SessionId, u32>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn of(&self, session: &str) -> u32 {
        self.held().get(session).copied().unwrap_or_default()
    }

    /// Counts a message about to be sent to `session`, whose agent can act on it before the
    /// server answers. One that waits behind a running turn never lowers that turn's count.
    pub(crate) fn count(&self, session: &SessionId, hops: u32, waits: bool) -> Counted {
        let mut held = self.held();
        let before = held.get(session).copied().unwrap_or_default();
        let now = if waits { before.max(hops) } else { hops };
        held.insert(session.clone(), now);
        Counted {
            session: session.clone(),
            before,
            now,
        }
    }

    /// Takes back a refused message's count, unless another prompt has moved it since.
    pub(crate) fn undo(&self, counted: Counted) {
        let mut held = self.held();
        if held.get(&counted.session) == Some(&counted.now) {
            held.insert(counted.session, counted.before);
        }
    }

    pub(crate) fn person_wrote(&self, session: &str) {
        self.held().remove(session);
    }
}

/// A prompt's count: 0 from a person, else one more than its sender's last prompt or steer.
pub(crate) async fn next_hops(
    state: &SharedState,
    sender: Option<&Sender>,
) -> Result<u32, RpcError> {
    let Some(sender) = sender else {
        return Ok(0);
    };
    let own = state
        .sessions
        .lock()
        .await
        .get(&sender.session_id)
        .map(|entry| entry.message_hops);
    let current = own.unwrap_or_else(|| state.relays.hops().of(&sender.session_id));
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
