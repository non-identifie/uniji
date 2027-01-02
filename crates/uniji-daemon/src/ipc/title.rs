//! A session's title.

use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use uniji_config::{SessionTitleInput, SideChat, SideChatContext, SideChatMode};
use uniji_protocol::{
    RpcError,
    session::{GenerateTitleRequest, SessionId, SetSessionTitleRequest, SetSessionTitleResponse},
};

use super::dispatch::encode_result;
use crate::session_file::{record_generated, record_rename};
use crate::session_view::{LABEL_LIMIT, publish_session_changed};
use crate::state::{LabelOrigin, SharedState};

pub(crate) fn checked_title(title: &str) -> Result<String, RpcError> {
    let label = title.trim();
    if label.is_empty() {
        return Err(RpcError::title_empty());
    }
    // Characters, not bytes: a byte cap would refuse a shorter label in another script.
    if label.chars().count() > LABEL_LIMIT {
        return Err(RpcError::title_too_long(LABEL_LIMIT));
    }
    Ok(label.to_string())
}

fn persisted(kept: bool) -> Result<(), RpcError> {
    if kept {
        Ok(())
    } else {
        Err(RpcError::internal_error("the title could not be written"))
    }
}

/// Under the 50 seconds after which an agent's client may cut its `rename_session` call.
const GENERATED_WITHIN: Duration = Duration::from_secs(45);

const TITLE_PROMPT: &str = "Write a title for this conversation: what it is about, in three to \
    seven words, in the language the user writes in. Answer with the title alone, on one line, \
    with no quotes and no final period.";

/// Sets a session's label.
///
/// The session-list lock is held across the persist rather than only across the
/// memory write, which is [`record_entry`]'s own discipline for the same
/// reason: release it in between and two concurrent renames can reach memory in
/// one order and the file in the other, leaving a restart contradicting the
/// daemon that is running. Deadlock-free because [`record_rename`] takes no
/// transcript mutex and only appends.
///
/// [`record_entry`]: crate::session_file::record_entry
pub(crate) async fn rename(
    params: SetSessionTitleRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.to_string();
    let label = checked_title(&params.title)?;
    let generated = uniji_protocol::session::is_generated_title(&params);

    {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        if generated && entry.label_origin == LabelOrigin::Renamed {
            return encode_result(&SetSessionTitleResponse::new(entry.label.clone()));
        }
        let origin = if generated {
            persisted(record_generated(state, &session_id, &label).await)?;
            LabelOrigin::Generated
        } else {
            persisted(record_rename(state, &session_id, &label, false).await)?;
            LabelOrigin::Renamed
        };
        entry.title_requests.set(origin);
        // `label_n` stays: freeing it would let `next_label` mint the label this one still shows.
        entry.label.clone_from(&label);
        entry.label_origin = origin;
        entry.tell_agent_title();
    }

    // Sent after the session-list lock drops, as every other emitter on this
    // daemon does: a broadcast has no reason to hold it.
    publish_session_changed(state, &session_id).await;

    encode_result(&SetSessionTitleResponse::new(label))
}

/// A title being generated, and the request it answers.
struct Asked {
    ticket: u64,
    /// Nobody chose it, so it leaves a person's title in place.
    yields: bool,
    input: SessionTitleInput,
}

/// `session/set_title` with no title: a `SessionTitle` hook's answer, else a side chat's on the
/// session's own agent and model, or the agent's default model where it does not take that one.
/// A proposal is answered and not set.
///
/// Generated in a task of its own, so a caller that goes away leaves no side chat behind.
pub(crate) async fn generate_title(
    params: GenerateTitleRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.clone();
    let uniji = params.uniji();
    if state.is_side_chat(&session_id) {
        return Err(RpcError::unknown_session(&session_id));
    }
    if uniji
        .hook
        .as_deref()
        .is_some_and(|token| state.hooks.is_titling(token))
    {
        return Err(RpcError::title_refused(
            "a SessionTitle hook cannot ask for the title it is asked for",
            None,
        ));
    }
    let proposes = uniji.propose == Some(true);
    let asked = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        let yields = uniji.yields_to_a_person();
        if yields && !proposes && entry.label_origin == LabelOrigin::Renamed {
            return encode_result(&SetSessionTitleResponse::new(entry.label.clone()));
        }
        Asked {
            ticket: entry.title_requests.issue(),
            yields,
            input: SessionTitleInput {
                envelope: crate::hooks::envelope(state, &session_id, entry),
                current_title: entry.label.clone(),
            },
        }
    };
    let state = Arc::clone(state);
    let generating = tokio::spawn(async move {
        let title = match state.hooks.session_title(&state, &asked.input).await? {
            Some(title) => title,
            None => from_own_agent(&state, &session_id).await?,
        };
        if proposes {
            return encode_result(&SetSessionTitleResponse::new(title));
        }
        land(&state, &session_id, &asked, &title).await
    });
    generating
        .await
        .map_err(|error| RpcError::internal_error(error.to_string()))?
}

/// `[sessions] auto-title`: has a title generated for a session that has only its first prompt
/// line or its agent's own title, one at a time. A failure is logged, and the next turn's end
/// tries again.
pub(crate) async fn title_automatically(state: &Arc<SharedState>, session_id: &SessionId) {
    if !state.extensions.auto_titles() || state.is_side_chat(session_id) {
        return;
    }
    {
        let mut sessions = state.sessions.lock().await;
        let starts = sessions.get_mut(session_id).is_some_and(|entry| {
            !matches!(
                entry.label_origin,
                LabelOrigin::Generated | LabelOrigin::Renamed
            ) && entry.title_requests.start_automatic()
        });
        if !starts {
            return;
        }
    }
    let (state, session_id) = (Arc::clone(state), session_id.clone());
    tokio::spawn(async move {
        let request = GenerateTitleRequest::new(session_id.clone()).generated();
        if let Err(error) = generate_title(request, &state).await {
            tracing::warn!(%session_id, ?error, "the session was not titled automatically");
        }
        if let Some(entry) = state.sessions.lock().await.get_mut(&session_id) {
            entry.title_requests.automatic_ended();
        }
    });
}

async fn from_own_agent(
    state: &Arc<SharedState>,
    session_id: &SessionId,
) -> Result<String, RpcError> {
    {
        let sessions = state.sessions.lock().await;
        let entry = sessions
            .get(session_id)
            .ok_or_else(|| RpcError::unknown_session(session_id))?;
        if entry.live_prompt_tx().is_none() {
            return Err(RpcError::session_asleep(
                "no agent is bound to the session, so none can title it",
            ));
        }
        if !crate::side_chat::has_messages(&entry.transcript.lock().await) {
            return Err(RpcError::nothing_to_name());
        }
    }
    let chat = SideChat {
        agent: None,
        model: None,
        prompt: TITLE_PROMPT.to_string(),
        context: SideChatContext::Tail,
        mode: SideChatMode::ReadOnly,
    };
    crate::hooks::from_side_chat(state, &chat, session_id, GENERATED_WITHIN)
        .await
        .map_err(|failure| RpcError::title_refused(&failure, None))
}

/// Sets a generated title, unless the session has taken one since that it gives way to.
async fn land(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    asked: &Asked,
    title: &str,
) -> Result<Value, RpcError> {
    {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return Err(RpcError::unknown_session(session_id));
        };
        let origin = if asked.yields {
            LabelOrigin::Generated
        } else {
            LabelOrigin::Renamed
        };
        let mut requests = entry.title_requests;
        if !entry.label_origin.yields_to(origin) || !requests.land(asked.ticket, origin) {
            return Err(RpcError::title_superseded(&entry.label));
        }
        persisted(if asked.yields {
            record_generated(state, session_id, title).await
        } else {
            record_rename(state, session_id, title, true).await
        })?;
        entry.title_requests = requests;
        entry.label = title.to_string();
        entry.label_origin = origin;
        entry.tell_agent_title();
    }
    publish_session_changed(state, session_id).await;
    encode_result(&SetSessionTitleResponse::new(title.to_string()))
}
