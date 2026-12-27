//! Which prompts to a relayed server's session a person wrote, told to the daemon, which counts
//! the messages between sessions since.

use serde_json::Value;

use uniji_protocol::method;
use uniji_protocol::prompt::named_sender;

use super::{CORE_INDEX, Hub, Pending};

/// How far a person's prompt to a relayed server's session has gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PersonPrompt {
    /// On its way to the server, which may yet refuse it or hold it behind a running turn.
    Sent,
    /// The server accepted it, or the client has gone without its answer.
    Taken,
}

/// Told the session of each prompt a client sent to a relayed server that names no sending
/// session, at each [`PersonPrompt`] it reaches.
pub type PersonPrompted = Box<dyn Fn(&str, PersonPrompt) + Send + Sync>;

/// Whether a request is a prompt a person wrote, rather than another session's message.
fn is_a_persons_prompt(method: &str, params: Option<&Value>) -> bool {
    let meta = params
        .and_then(|params| params.get("_meta"))
        .and_then(Value::as_object);
    method == method::PROMPT && named_sender(meta).is_none()
}

impl Hub {
    /// Whether a request about to go to `server` is a person's prompt there, told as sent.
    pub(super) fn person_prompts(
        &self,
        server: usize,
        method: &str,
        params: Option<&Value>,
        session: Option<&str>,
    ) -> bool {
        let prompts = server != CORE_INDEX && is_a_persons_prompt(method, params);
        if let (true, Some(session)) = (prompts, session) {
            (self.person_prompted)(session, PersonPrompt::Sent);
        }
        prompts
    }

    /// Reads each prompt the client left without an answer, on the servers `on` picks, as taken: a server answers one
    /// queued behind a running turn only once that turn ends.
    pub(super) fn unanswered_prompts(&mut self, on: impl Fn(usize) -> bool) {
        for ((server, _), pending) in &mut self.pending {
            if let Pending::Forward {
                session: Some(session),
                person_prompts,
                ..
            } = pending
                && on(*server)
                && std::mem::take(person_prompts)
            {
                (self.person_prompted)(session, PersonPrompt::Taken);
            }
        }
    }
}
