//! `SessionTitle`, whose hooks answer the title asked for.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use uniji_config::{Handler, HookEvent, OnFailure, SessionTitleInput, SideChat};
use uniji_protocol::RpcError;
use uniji_protocol::session::SessionId;

use super::command::{Ended, Failure, still_there};
use super::{Failed, Hooks, run_side_chat};
use crate::state::SharedState;

enum Answer {
    Title(String),
    NoOpinion,
    Deny(String),
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Decision {
    Allow,
    Deny,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fields {
    title: Option<String>,
    decision: Option<Decision>,
    reason: Option<String>,
}

impl Hooks {
    /// Whether `token` is a `SessionTitle` hook's own, whose request for a title would run the
    /// hook again.
    pub(crate) fn is_titling(&self, token: &str) -> bool {
        self.door().token_of(HookEvent::SessionTitle).as_deref() == Some(token)
    }

    /// The first title a `SessionTitle` hook answers, `None` when none has an opinion. A
    /// failed hook refuses unless its entry says `allow`.
    pub(crate) async fn session_title(
        &self,
        state: &Arc<SharedState>,
        ask: &SessionTitleInput,
    ) -> Result<Option<String>, RpcError> {
        let event = HookEvent::SessionTitle;
        let hooks = self.steps(event);
        let mut input = serde_json::to_value(ask)
            .map_err(|error| RpcError::internal_error(error.to_string()))?;
        input["hook_event_name"] = event.as_str().into();
        let input = input.to_string();
        let cwd = ask.envelope.cwd.as_deref().map(Path::new);
        for step in &hooks {
            let (hook, spelled) = (&step.hook, step.spelling());
            let answered = match hook.handler() {
                None | Some(Handler::Command(_) | Handler::McpTool(_)) => step
                    .feed(&input, still_there(cwd, event), self.door())
                    .await
                    .and_then(read_output),
                Some(Handler::SideChat(chat)) => {
                    run_side_chat(state, hook, chat, &ask.envelope.session_id)
                        .await
                        .and_then(|reply| read_reply(&reply))
                }
                Some(_) => continue,
            };
            match answered {
                Ok(Answer::Title(title)) => return Ok(Some(title)),
                Ok(Answer::NoOpinion) => {}
                Ok(Answer::Deny(reason)) => {
                    return Err(RpcError::title_refused(&reason, Some(spelled)));
                }
                Err(failure) => {
                    tracing::warn!(
                        %event,
                        hook = spelled,
                        session = ask.envelope.session_id,
                        "a hook {failure}"
                    );
                    if hook.failure() == OnFailure::Deny {
                        return Err(RpcError::title_refused(&failure.to_string(), Some(spelled)));
                    }
                    let failed = Failed {
                        event,
                        hook: spelled,
                        detail: failure.to_string(),
                    };
                    self.show_failure(state, &ask.envelope.session_id, &failed, 1, false);
                }
            }
        }
        Ok(None)
    }
}

/// The title `chat` answers when no hook does.
pub(crate) async fn from_side_chat(
    state: &Arc<SharedState>,
    chat: &SideChat,
    session_id: &SessionId,
    within: Duration,
) -> Result<String, String> {
    let source = crate::side_chat::Source::hosted(state, session_id).await?;
    let reply = crate::side_chat::reply(state, chat, source, within)
        .await
        .map_err(|unanswered| match unanswered {
            crate::side_chat::Unanswered::TimedOut => {
                Failure::TimedOut(within.as_secs()).to_string()
            }
            crate::side_chat::Unanswered::Failed(failure) => failure,
        })?;
    checked(&reply).map_err(|failure| failure.to_string())
}

fn read_output(ended: Ended) -> Result<Answer, Failure> {
    match ended {
        Ended::Answered(stdout) if stdout.is_empty() => Ok(Answer::NoOpinion),
        Ended::Answered(stdout) => read_object(&stdout),
        Ended::Denied(reason) => Ok(Answer::Deny(reason)),
    }
}

/// A side chat answers the object a command does, or the title as bare text.
fn read_reply(reply: &str) -> Result<Answer, Failure> {
    let reply = reply.trim();
    if reply.starts_with('{') {
        read_object(reply)
    } else {
        checked(reply).map(Answer::Title)
    }
}

fn read_object(answer: &str) -> Result<Answer, Failure> {
    let fields: Fields = serde_json::from_str(answer)
        .map_err(|error| Failure::BadOutput(format!("not a title's answer: {error}")))?;
    match fields {
        Fields {
            decision: Some(Decision::Deny),
            reason,
            ..
        } => Ok(Answer::Deny(reason.unwrap_or_default())),
        Fields {
            title: Some(title), ..
        } => checked(&title).map(Answer::Title),
        Fields { title: None, .. } => Ok(Answer::NoOpinion),
    }
}

fn checked(title: &str) -> Result<String, Failure> {
    let title =
        crate::ipc::checked_title(title).map_err(|error| Failure::BadOutput(error.to_string()))?;
    if title.contains(['\n', '\r']) {
        return Err(Failure::BadOutput("a title of several lines".into()));
    }
    Ok(title)
}
