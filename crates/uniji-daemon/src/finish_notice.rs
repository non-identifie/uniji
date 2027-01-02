//! Telling a session that one it started has finished, when it asked to be told.
//! Specified in the agent-session protocol page, § The finish notice.

use std::sync::Arc;

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use uniji_protocol::RpcError;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::prompt::{
    IdempotencyKey, PromptRequest, PromptRequestExt as _, STOP_CANCELLED, STOP_ERROR,
};
use uniji_protocol::session::SessionId;
use uniji_server::sender::Sender;

use crate::ipc::{Origin, Revive, accept_uploaded_prompt};
use crate::message_hops::MESSAGE_HOPS_MAX;
use crate::recording::Recording;
use crate::session_file::record_finish_notice;
use crate::state::{SessionEntry, SharedState, TurnControl};
use crate::turn_end::CLEAN_STOP;

/// The word a session owes the one that started it, its origin, of how its first prompt's turn ends.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct FinishNotice {
    /// The title the parent gave at the start. The session's own can be its agent's words, which
    /// must not reach a parent in a looser mode unasked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// The start's count in the message budget.
    pub hops: u32,
    /// How the turn ended, once it has.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub how: Option<String>,
    /// This daemon is delivering it.
    #[serde(skip)]
    pub sending: bool,
}

impl FinishNotice {
    fn text(&self, child: &str, how: &str) -> String {
        let title = self
            .title
            .as_ref()
            .map(|title| format!(" (“{title}”)"))
            .unwrap_or_default();
        format!(
            "Session {child}{title}, which this session started, {how} \
             Read its reply with read_reply."
        )
    }
}

fn capitalized(how: &str) -> String {
    let mut rest = how.chars();
    rest.next()
        .map(|first| first.to_uppercase().chain(rest).collect())
        .unwrap_or_default()
}

fn ended(stop_reason: &str, waits_on_a_person: bool) -> String {
    match stop_reason {
        CLEAN_STOP if waits_on_a_person => "ended its turn waiting on the user".to_string(),
        CLEAN_STOP => "finished its turn".to_string(),
        STOP_CANCELLED => "was cancelled".to_string(),
        STOP_ERROR => "failed".to_string(),
        other => format!("stopped early ({other})"),
    }
}

/// Has `child` tell `parent`, which titled it `title`, how the turn of its first prompt ends.
pub(crate) async fn arm(state: &SharedState, child: &str, parent: &str, title: Option<String>) {
    let mut sessions = state.sessions.lock().await;
    let sent = sessions.get(parent).map_or(0, |entry| entry.message_hops);
    if let Some(entry) = sessions.get_mut(child) {
        let notice = FinishNotice {
            title,
            hops: sent.saturating_add(1),
            how: None,
            sending: false,
        };
        record_finish_notice(state, child, Some(&notice)).await;
        entry.finish_notice = Some(notice);
    }
}

pub(crate) async fn disarm(state: &SharedState, child: &str) {
    let mut sessions = state.sessions.lock().await;
    if let Some(entry) = sessions.get_mut(child)
        && entry.finish_notice.take().is_some()
    {
        record_finish_notice(state, child, None).await;
    }
}

/// Disarms `child` when `caller` started it, which needs no telling of what it does itself.
pub(crate) async fn disarm_for(state: &SharedState, child: &str, caller: &str) {
    let by_its_starter = state
        .sessions
        .lock()
        .await
        .get(child)
        .is_some_and(|entry| started_by(entry) == Some(caller) && awaits_its_turn(entry));
    if by_its_starter {
        disarm(state, child).await;
    }
}

/// The session owed the notice, wherever a person has since moved this one.
fn started_by(entry: &SessionEntry) -> Option<&str> {
    entry
        .origin
        .as_ref()
        .map(|origin| origin.session_id.as_str())
}

fn awaits_its_turn(entry: &SessionEntry) -> bool {
    entry
        .finish_notice
        .as_ref()
        .is_some_and(|notice| notice.how.is_none())
}

/// A turn of `child` ended. A turn before the parent's prompt, a `SessionStart` hook's, is not
/// the one waited for.
pub(crate) async fn turn_ended(state: &Arc<SharedState>, child: &str) {
    tell_ending(state, child, false).await;
}

/// The agent of `child` exited, whether or not it had taken the parent's prompt.
pub(crate) async fn agent_exited(state: &Arc<SharedState>, child: &str) {
    tell_ending(state, child, true).await;
}

async fn tell_ending(state: &Arc<SharedState>, child: &str, even_unprompted: bool) {
    let transcript = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(child).filter(|entry| awaits_its_turn(entry)) else {
            return;
        };
        Arc::clone(&entry.transcript)
    };
    let (prompted, stop_reason) = {
        let entries = transcript.lock().await;
        let prompted = entries
            .iter()
            .any(|entry| matches!(entry.body, EntryBody::SessionMessage(_)));
        let stop_reason = entries.iter().rev().find_map(|entry| match &entry.body {
            EntryBody::TurnEnd(end) => Some(end.stop_reason.clone()),
            _ => None,
        });
        (prompted, stop_reason)
    };
    if !prompted && !even_unprompted {
        return;
    }
    tell(state, child, |entry| {
        let how = match stop_reason.filter(|_| prompted) {
            Some(reason) => ended(&reason, entry.attention.request().is_some()),
            None => "stopped before its turn began".to_string(),
        };
        match entry.async_tasks.background() {
            Some(_) => format!("{how}. It still has background work running."),
            None => format!("{how}."),
        }
    })
    .await;
}

/// `child` is closed or archived with its turn unfinished.
pub(crate) async fn released(state: &Arc<SharedState>, child: &str, how: &str) {
    tell(state, child, |_| format!("{how}.")).await;
}

/// Keeps `how` with the notice before sending it, so the next daemon sends it as it was.
async fn tell(state: &Arc<SharedState>, child: &str, how: impl FnOnce(&SessionEntry) -> String) {
    {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions
            .get_mut(child)
            .filter(|entry| awaits_its_turn(entry))
        else {
            return;
        };
        let how = how(entry);
        if let Some(notice) = entry.finish_notice.as_mut() {
            notice.how = Some(how);
            record_finish_notice(state, child, Some(notice)).await;
        }
    }
    send(state, child).await;
}

/// Sends the notices a previous daemon owed.
pub async fn deliver_owed(state: &Arc<SharedState>) {
    let children: Vec<SessionId> = state.sessions.lock().await.keys().cloned().collect();
    deliver_owed_by(state, &children).await;
}

/// Sends the notices owed by those of `children` with no running turn, which must leave out one
/// just started: its notice is armed before its turn counts as running.
pub(crate) async fn deliver_owed_by(state: &Arc<SharedState>, children: &[SessionId]) {
    let owed: Vec<&SessionId> = {
        let sessions = state.sessions.lock().await;
        children
            .iter()
            .filter(|child| {
                sessions.get(*child).is_some_and(|entry| {
                    entry.finish_notice.is_some()
                        && !entry.turn.as_ref().is_some_and(TurnControl::is_running)
                }) && !state.drains.holds(child)
            })
            .collect()
    };
    for child in owed {
        tell_ending(state, child, true).await;
        send(state, child).await;
    }
}

struct Delivery {
    parent: SessionId,
    child: SessionId,
    text: String,
    recorded: String,
    hops: u32,
}

/// Sends the notice of a turn that ended, unless this daemon is sending it already.
async fn send(state: &Arc<SharedState>, child: &str) {
    let delivery = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(child) else {
            return;
        };
        let (Some(parent), Some(notice)) = (
            started_by(entry).map(str::to_string),
            entry.finish_notice.as_mut(),
        ) else {
            return;
        };
        let Some(how) = notice.how.clone() else {
            return;
        };
        if std::mem::replace(&mut notice.sending, true) {
            return;
        }
        Delivery {
            parent,
            child: child.to_string(),
            text: notice.text(child, &how),
            recorded: capitalized(&how),
            hops: notice.hops.saturating_add(1).min(MESSAGE_HOPS_MAX),
        }
    };
    tokio::spawn(deliver(Arc::clone(state), delivery));
}

/// Boxed because accepting the prompt can start the task that ends a turn, which comes back here.
fn deliver(state: Arc<SharedState>, delivery: Delivery) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let Delivery { parent, child, .. } = &delivery;
        while state.drains.holds(parent) {
            tokio::time::sleep(crate::drain::DRAIN_POLL).await;
        }
        let mut taken = take(&state, &delivery).await;
        // The parent's agent exited with the notice in its queue: a prompt starts it again.
        if taken.is_err() && is_errored(&state, parent).await {
            taken = take(&state, &delivery).await;
        }
        match taken {
            Ok(()) => tracing::info!(%child, %parent, "told the parent its child finished"),
            // Still owed on disk, so the next daemon sends it.
            Err(_) if state.shutdown.is_draining() => return,
            Err(error) => {
                tracing::warn!(%child, %parent, ?error, "the parent was not told its child finished");
            }
        }
        disarm(&state, child).await;
    })
}

async fn is_errored(state: &SharedState, session_id: &str) -> bool {
    let sessions = state.sessions.lock().await;
    sessions.get(session_id).is_some_and(|entry| entry.errored)
}

/// Resolves once the parent's transcript has the notice, however long it queues.
async fn take(state: &Arc<SharedState>, delivery: &Delivery) -> Result<(), RpcError> {
    let Delivery {
        parent,
        child,
        text,
        recorded,
        hops,
    } = delivery;
    let key = IdempotencyKey::new(format!("finish-notice:{child}"))
        .map_err(|error| RpcError::internal_error(error.to_string()))?;
    let transcript = {
        let sessions = state.sessions.lock().await;
        let entry = sessions
            .get(parent)
            .ok_or_else(|| RpcError::unknown_session(parent))?;
        Arc::clone(&entry.transcript)
    };
    // A daemon that stopped between the two records leaves the notice both taken and owed.
    if transcript.lock().await.recorded(&key).is_some() {
        return Ok(());
    }
    let mut request = PromptRequest::text(parent.clone(), text.clone());
    request.idempotency_key = Some(key);
    let accepted = accept_uploaded_prompt(
        request,
        parent,
        Some(Sender {
            session_id: child.clone(),
            title: None,
        }),
        Recording::default().reworded(text, recorded),
        Revive::No,
        Origin::Notice { hops: *hops },
        state,
    )
    .await?;
    accepted.answered.await.map_or_else(
        |_| Err(RpcError::request_cancelled("the notice was withdrawn")),
        |answered| answered.map(drop),
    )
}
