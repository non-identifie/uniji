//! A `_sh.uniji/session/rewind` for the fixture daemon the client tests drive. The
//! shipped daemon serves none; this one cuts the in-memory transcript and leaves
//! the session file alone.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde_json::Value;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::{
    RpcError,
    entry::TranscriptReplacedNotification,
    event::Event,
    session::{RewindCapability, RewindMode, RewindRequest},
};

use crate::state::SharedState;

/// How the fixture answers one rewind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FixtureRewind {
    /// Cuts the transcript and answers.
    Serve,
    /// Answers with an error and cuts nothing.
    Refuse,
    /// Read as done: the push goes out, the reply is an error.
    Unanswered,
}

/// Whether the fixture daemon serves rewind, and how it answers the next one.
#[derive(Debug, Default)]
pub struct RewindFixture {
    armed: Mutex<Armed>,
}

#[derive(Debug, Default)]
struct Armed {
    serving: bool,
    once: Option<FixtureRewind>,
}

impl RewindFixture {
    /// Advertises rewind from the next handshake on, serving every request.
    pub fn serve(&self) {
        self.lock().serving = true;
    }

    /// Answers the next rewind with `outcome`, then serves again.
    pub fn next_once(&self, outcome: FixtureRewind) {
        self.lock().once = Some(outcome);
    }

    pub(crate) fn capability(&self) -> Option<RewindCapability> {
        self.lock().serving.then(|| RewindCapability {
            modes: vec![
                RewindMode::Conversation,
                RewindMode::Files,
                RewindMode::Both,
            ],
            during_turn: uniji_protocol::session::RewindDuringTurn::Stop,
        })
    }

    pub(crate) fn take(&self) -> Option<FixtureRewind> {
        let mut armed = self.lock();
        if !armed.serving {
            return None;
        }
        Some(armed.once.take().unwrap_or(FixtureRewind::Serve))
    }

    fn lock(&self) -> MutexGuard<'_, Armed> {
        self.armed.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn empty_result() -> Value {
    Value::Object(serde_json::Map::new())
}

pub(crate) async fn serve(
    params: RewindRequest,
    state: &Arc<SharedState>,
    outcome: FixtureRewind,
) -> Result<Value, RpcError> {
    if outcome == FixtureRewind::Refuse {
        return Err(uniji_protocol::session::rewind_unsupported(
            &params.session_id,
            &params.mode,
        ));
    }
    let transcript = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(&params.session_id) else {
            return Err(RpcError::unknown_session(&params.session_id));
        };
        if let Some(turn) = entry.turn.as_ref().filter(|turn| turn.is_running()) {
            let _ = turn.cancel();
        }
        entry.transcript.clone()
    };
    if params.mode == RewindMode::Files {
        return Ok(empty_result());
    }
    {
        let mut entries = transcript.lock().await;
        let Some(cut) = entries.iter().position(|entry| {
            matches!(&entry.body, EntryBody::UserMessage(m) if m.message_id.to_string() == params.message_id)
        }) else {
            return Err(RpcError::no_fork_point(
                format!(
                    "no prompt {} in session {}",
                    params.message_id, params.session_id
                ),
                None,
            ));
        };
        entries.truncate(cut);
    }
    state.publish(Event::TranscriptReplaced(TranscriptReplacedNotification {
        session_id: params.session_id.clone(),
    }));
    match outcome {
        FixtureRewind::Unanswered => Err(RpcError::unanswered(
            "the backend never answered the rewind",
        )),
        FixtureRewind::Serve | FixtureRewind::Refuse => Ok(empty_result()),
    }
}
