//! A `session/fork` for the fixture daemon the client tests drive, on any
//! adapter: it copies the in-memory transcript into a new session on the
//! source's adapter without asking the adapter to fork.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde_json::Value;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::{
    RpcError,
    event::Event,
    prompt::PromptRequest,
    session::{
        ForkCapability, ForkHistory, ForkSessionRequest, NewSessionRequest, NewSessionResponse,
        SessionChangedNotification, SessionOrigin,
    },
};

use crate::state::SharedState;

/// Whether the fixture daemon serves fork, with which history kinds, and what it was asked.
#[derive(Debug, Default)]
pub struct ForkFixture {
    armed: Mutex<Armed>,
}

#[derive(Debug, Default)]
struct Armed {
    granted: Option<Vec<ForkHistory>>,
    refuse_next: bool,
    received: usize,
}

impl ForkFixture {
    /// Advertises fork with verbatim history from the next handshake on.
    pub fn serve(&self) {
        self.grant(vec![ForkHistory::Verbatim]);
    }

    /// Whatever the kinds, the fork is served by copying the transcript.
    pub fn grant(&self, history: Vec<ForkHistory>) {
        self.lock().granted = Some(history);
    }

    /// The backend's refusal, after admission: the next fork only.
    pub fn refuse_next(&self) {
        self.lock().refuse_next = true;
    }

    /// Every `session/fork` that reached the fixture, admitted or not.
    pub fn received(&self) -> usize {
        self.lock().received
    }

    pub(crate) fn is_serving(&self) -> bool {
        self.lock().granted.is_some()
    }

    pub(crate) fn capability(&self) -> Option<ForkCapability> {
        self.lock()
            .granted
            .clone()
            .map(|history| ForkCapability { history })
    }

    fn receive(&self) -> bool {
        let mut armed = self.lock();
        armed.received += 1;
        std::mem::take(&mut armed.refuse_next)
    }

    fn lock(&self) -> MutexGuard<'_, Armed> {
        self.armed.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(crate) async fn serve(
    params: ForkSessionRequest,
    title: Option<String>,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let refuses = state.fixtures.fork.receive();
    let (grant, adapter, cwd, mut kept) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(&params.session_id) else {
            return Err(RpcError::unknown_session(&params.session_id));
        };
        let summary = crate::session_view::summary_of(state, &params.session_id, entry).await;
        let kept = entry.transcript.lock().await.clone();
        (
            summary.uniji.capabilities.fork,
            entry.adapter.clone(),
            entry.cwd.clone(),
            kept,
        )
    };
    uniji_server::fork::admit(&params, grant.as_ref())?;
    let history = grant
        .and_then(|grant| grant.history.into_iter().next())
        .unwrap_or(ForkHistory::Verbatim);
    if refuses {
        return Err(RpcError::fork_unsupported(
            &params.session_id,
            "the fixture refuses this fork",
        ));
    }
    let uniji = params.uniji();
    if let Some(prompt) = &uniji.prompt {
        crate::ipc::refuse_unservable(prompt, &params.session_id, state).await?;
    }
    if let Some(message_id) = &uniji.message_id {
        let Some(cut) = kept.iter().position(|entry| {
            matches!(&entry.body, EntryBody::UserMessage(m) if m.message_id.to_string() == *message_id)
        }) else {
            return Err(RpcError::no_fork_point(
                format!("no prompt {message_id} in session {}", params.session_id),
                None,
            ));
        };
        kept.truncate(cut);
    }

    let request = uniji_protocol::daemon::titled(
        NewSessionRequest {
            cwd: params.cwd.clone().map(PathBuf::from).or(cwd),
            ..NewSessionRequest::default()
        }
        .with_adapter(adapter),
        title,
    );
    let started = request.uniji();
    let created = Box::pin(crate::ipc::make_session(
        request,
        started,
        Some(SessionOrigin::forked(params.session_id.clone())),
        Arc::clone(state),
    ))
    .await?;
    let session_id = serde_json::from_value::<NewSessionResponse>(created)
        .map_err(|error| RpcError::internal_error(error.to_string()))?
        .session_id
        .to_string();
    {
        let sessions = state.sessions.lock().await;
        if let Some(entry) = sessions.get(&session_id) {
            *entry.transcript.lock().await = kept.into();
            let summary = crate::session_view::summary_of(state, &session_id, entry).await;
            state.publish(Event::SessionChanged(SessionChangedNotification {
                session: summary,
            }));
        }
    }
    crate::ipc::take_starting_values(&session_id, &params.config_options, state).await;
    if let Some(prompt) = uniji.prompt.filter(|prompt| !prompt.is_empty()) {
        let first = PromptRequest::new(session_id.clone(), prompt);
        Box::pin(crate::ipc::prompt_fork(first, &params.session_id, state)).await?;
    }
    crate::fork::response(session_id, history, state).await
}
