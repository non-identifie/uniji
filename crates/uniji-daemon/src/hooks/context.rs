//! What a hook said where its agent takes no text: on a call, kept until its turn ends, and at a
//! session's start, kept until the first prompt.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use uniji_config::HookEvent;
use uniji_protocol::daemon::{HookDecision, RunHooksResponse};
use uniji_protocol::session::SessionId;

/// The text held for each session.
#[derive(Debug, Default)]
pub(super) struct Contexts(Mutex<HashMap<SessionId, Held>>);

#[derive(Debug, Default)]
struct Held {
    /// How many turns were cut off, so what a hook says of a call of one is known to be late.
    cut: u64,
    context: Option<Context>,
}

/// What one prompt after the turn is to say.
#[derive(Debug)]
pub(super) struct Context {
    /// The event of the first hook that spoke.
    pub(super) event: HookEvent,
    said: Vec<String>,
}

impl Context {
    pub(super) fn text(&self) -> String {
        self.said.join("\n\n")
    }
}

/// The text each session's start left for its first prompt.
#[derive(Debug, Default)]
pub(super) struct AtStart(Mutex<HashMap<SessionId, String>>);

impl AtStart {
    pub(super) fn hold(&self, session_id: &SessionId, text: String) {
        let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.insert(session_id.clone(), text);
    }

    pub(super) fn take(&self, session_id: &SessionId) -> Option<String> {
        let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.remove(session_id)
    }
}

impl Contexts {
    /// The mark of the session's turns, taken as a call's hooks start.
    pub(super) fn mark(&self, session_id: &str) -> u64 {
        let held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.get(session_id).map_or(0, |held| held.cut)
    }

    /// Takes the text out of `ran` to be sent later, or dropped when the turn was cut off since
    /// `mark`. A refusal keeps its own, which the agent reads with the reason.
    pub(super) fn hold(
        &self,
        session_id: &SessionId,
        mark: u64,
        event: HookEvent,
        tool: &str,
        ran: &mut RunHooksResponse,
    ) {
        if ran.answer.decision == Some(HookDecision::Deny) {
            return;
        }
        let Some(context) = ran.answer.additional_context.take() else {
            return;
        };
        let context = Context {
            event,
            said: vec![format!("A hook on your `{tool}` call says: {context}")],
        };
        let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let held = held.entry(session_id.clone()).or_default();
        if held.cut == mark {
            held.keep(context);
        }
    }

    /// Keeps `context` behind what is held already, less what that says too.
    pub(super) fn keep(&self, session_id: &SessionId, context: Context) {
        let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.entry(session_id.clone()).or_default().keep(context);
    }

    pub(super) fn take(&self, session_id: &str) -> Option<Context> {
        let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.get_mut(session_id)?.context.take()
    }

    /// Drops what is held of a turn that was cut off, and what its hooks still have to say.
    pub(super) fn cut(&self, session_id: &SessionId) {
        let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let held = held.entry(session_id.clone()).or_default();
        held.cut += 1;
        held.context = None;
    }
}

impl Held {
    fn keep(&mut self, context: Context) {
        let held = self.context.get_or_insert_with(|| Context {
            event: context.event,
            said: Vec::new(),
        });
        for said in context.said {
            if !held.said.contains(&said) {
                held.said.push(said);
            }
        }
    }
}
