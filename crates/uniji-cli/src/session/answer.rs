//! `uniji session answer`: what a session waits on a person for, and the person's answer.

mod args;
mod form;
mod text;

use std::path::Path;

use anyhow::{Context, Result};
use tokio::io::AsyncWrite;

use uniji_client::daemon::Connection;
use uniji_protocol::elicitation::{
    CreateElicitationResponse, ElicitationAcceptAction, ElicitationAction,
    ElicitationRequestedNotification, RaisedMode, RespondElicitationRequest,
};
use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};
use uniji_protocol::envelope::{ResponsePayload, RpcError, error_code};
use uniji_protocol::permission::{PermissionRequestedNotification, RespondPermissionRequest};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{OpenSessionRequest, OpenSessionResponse};

pub(crate) use args::AnswerArgs;

use super::{Env, answered, call, caller, connect, write};
use crate::document;
use crate::exit::{ExitKind, Failure, usage};
use crate::terminal::neutralize;

/// How far back a request that is no longer pending is looked for, to say how it ended.
const RECENT: u32 = 200;

/// A person's answer to a permission or a question.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Answer {
    /// One of a permission's options, by its id or its name.
    Pick(String),
    /// A question's form filled in, by field and value as typed; or a page agreed to.
    Accept(Vec<(String, String)>),
    /// A question the person will not answer.
    Decline,
    /// Either kind dismissed without an answer.
    Cancel,
}

enum Pending<'a> {
    Permission(&'a PermissionRequestedNotification),
    Question(&'a ElicitationRequestedNotification),
}

impl Pending<'_> {
    fn id(&self) -> String {
        match self {
            Self::Permission(asked) => asked.permission_id.clone(),
            Self::Question(asked) => asked.elicitation_id.to_string(),
        }
    }

    fn summary(&self, transcript: &[TranscriptEntry]) -> String {
        match self {
            Self::Permission(asked) => text::title(asked, transcript),
            Self::Question(asked) => asked.message.clone(),
        }
    }
}

/// Prints what session `id` waits on a person for, or with `json` the wire's own requests.
///
/// # Errors
///
/// When `env` is inside a session, no daemon runs, or no session has `id`.
pub async fn requests(
    socket: &Path,
    id: &str,
    env: Env<'_>,
    json: bool,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    refuse_inside_a_session(env)?;
    let opened = open(&mut connect(socket).await?, id).await?;
    let printed = if json {
        document::render(&document::PendingRequests {
            session_id: id,
            pending_permissions: &opened.pending_permissions,
            pending_elicitations: &opened.pending_elicitations,
        })?
    } else {
        text::pending(id, &opened)
    };
    write(out, &printed).await
}

/// Answers the request `request` names, or the only one session `id` waits on, and says on
/// `out` which one it answered.
///
/// # Errors
///
/// When `env` is inside a session, no daemon runs, no session has `id`, several requests wait and
/// none is named, the request is not pending, or it does not take `answer`.
pub async fn answer(
    socket: &Path,
    id: &str,
    request: Option<&str>,
    answer: &Answer,
    env: Env<'_>,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    refuse_inside_a_session(env)?;
    let mut connection = connect(socket).await?;
    let opened = open(&mut connection, id).await?;
    let said = match chosen(&opened, id, request)? {
        Pending::Permission(asked) => answer_permission(&mut connection, asked, answer).await?,
        Pending::Question(asked) => answer_question(&mut connection, asked, answer).await?,
    };
    write(out, &format!("{}\n", neutralize(&said))).await
}

fn refuse_inside_a_session(env: Env<'_>) -> Result<()> {
    if caller::is_agents_process(env) {
        return Err(Failure::error(
            ExitKind::RequiresAction,
            "this runs inside a Uniji session, and a person answers what a session asks: in the \
             Uniji app, in the terminal client, or from a shell of their own",
        ));
    }
    Ok(())
}

async fn open(connection: &mut Connection, id: &str) -> Result<OpenSessionResponse> {
    let open = OpenSessionRequest {
        session_id: id.to_string(),
        limit: Some(RECENT),
    };
    serde_json::from_value(call(connection, "answer", ClientRequest::OpenSession(open)).await?)
        .context("reading what the session waits on")
}

fn chosen<'a>(
    opened: &'a OpenSessionResponse,
    session: &str,
    named: Option<&str>,
) -> Result<Pending<'a>> {
    let permissions = opened.pending_permissions.iter().map(Pending::Permission);
    let questions = opened.pending_elicitations.iter().map(Pending::Question);
    let mut pending: Vec<Pending<'_>> = permissions.chain(questions).collect();
    if let Some(named) = named {
        return pending
            .into_iter()
            .find(|asked| asked.id() == named)
            .ok_or_else(|| match ending_recorded(&opened.transcript, named) {
                Some(ending) => not_pending(named, &ending),
                None => Failure::error(
                    ExitKind::NotPending,
                    format!(
                        "session {session} does not wait on {named}: it was already answered, \
                         was withdrawn, or was never asked"
                    ),
                ),
            });
    }
    match pending.len() {
        0 => Err(Failure::error(
            ExitKind::NotPending,
            format!(
                "session {session} waits on nothing: what it asked was already answered, was \
                 withdrawn, or was never asked"
            ),
        )),
        1 => Ok(pending.remove(0)),
        several => {
            let listed: Vec<String> = pending
                .iter()
                .map(|asked| {
                    format!(
                        "{} ({})",
                        asked.id(),
                        text::one_line(&asked.summary(&opened.transcript))
                    )
                })
                .collect();
            Err(usage(format!(
                "session {session} waits on {several} requests; name one with --request: {}",
                listed.join(", ")
            )))
        }
    }
}

fn not_pending(id: &str, ending: &str) -> anyhow::Error {
    Failure::error(ExitKind::NotPending, format!("{id} {ending}"))
}

fn ending_recorded(transcript: &[TranscriptEntry], id: &str) -> Option<String> {
    transcript.iter().rev().find_map(|entry| match &entry.body {
        EntryBody::Permission(body) if body.permission_id == id => {
            Some(permission_ending(body.outcome.as_ref(), &body.options))
        }
        EntryBody::Elicitation(body) if body.elicitation_id.to_string() == id => {
            Some(question_ending(body.response.as_ref()))
        }
        _ => None,
    })
}

const NO_ANSWER: &str = "was dismissed or withdrawn, and no longer waits for an answer";
/// A request leaves the pending ones before its entry records how it ended.
const NOT_RECORDED: &str =
    "no longer waits for an answer: it was already answered, or was withdrawn";

fn permission_ending(
    outcome: Option<&v2::RequestPermissionOutcome>,
    options: &[v2::PermissionOption],
) -> String {
    match outcome {
        Some(v2::RequestPermissionOutcome::Selected(selected)) => {
            let name = options
                .iter()
                .find(|option| option.option_id == selected.option_id)
                .map_or_else(
                    || selected.option_id.to_string(),
                    |option| option.name.clone(),
                );
            format!("was already answered: {name}")
        }
        None => NOT_RECORDED.to_string(),
        _ => NO_ANSWER.to_string(),
    }
}

fn question_ending(response: Option<&CreateElicitationResponse>) -> String {
    match response.map(|response| &response.action) {
        Some(ElicitationAction::Accept(_)) => "was already answered".to_string(),
        Some(ElicitationAction::Decline) => "was already answered: declined".to_string(),
        None => NOT_RECORDED.to_string(),
        _ => NO_ANSWER.to_string(),
    }
}

async fn answer_permission(
    connection: &mut Connection,
    asked: &PermissionRequestedNotification,
    answer: &Answer,
) -> Result<String> {
    let id = &asked.permission_id;
    let (outcome, said) = match answer {
        Answer::Pick(wanted) => {
            let option = option_named(asked, wanted)?;
            let selected = v2::SelectedPermissionOutcome::new(option.option_id.clone());
            (
                v2::RequestPermissionOutcome::Selected(selected),
                format!("Answered {id}: {}", option.name),
            )
        }
        Answer::Cancel => (
            v2::RequestPermissionOutcome::Cancelled(v2::CancelledPermissionOutcome::new()),
            format!("Dismissed {id}"),
        ),
        Answer::Accept(_) | Answer::Decline => {
            return Err(usage(format!(
                "{id} is a permission: answer it with --pick, one of {}, or --cancel",
                offered(asked)
            )));
        }
    };
    let request = ClientRequest::RespondPermission(RespondPermissionRequest {
        permission_id: id.clone(),
        outcome,
    });
    respond(connection, id, request, |error| {
        let outcome = resolved_with(error, "outcome");
        outcome.map(|outcome| permission_ending(Some(&outcome), &asked.options))
    })
    .await?;
    Ok(said)
}

fn option_named<'a>(
    asked: &'a PermissionRequestedNotification,
    wanted: &str,
) -> Result<&'a v2::PermissionOption> {
    if let Some(option) = asked
        .options
        .iter()
        .find(|option| option.option_id.to_string() == wanted)
    {
        return Ok(option);
    }
    let mut named = asked
        .options
        .iter()
        .filter(|option| option.name.eq_ignore_ascii_case(wanted));
    match (named.next(), named.next()) {
        (Some(option), None) => Ok(option),
        (Some(_), Some(_)) => Err(usage(format!(
            "--pick: several options are named {wanted}; pick one by its id, of {}",
            offered(asked)
        ))),
        (None, _) => Err(usage(format!(
            "--pick: {} offers no {wanted}, only {}",
            asked.permission_id,
            offered(asked)
        ))),
    }
}

fn offered(asked: &PermissionRequestedNotification) -> String {
    let options: Vec<String> = asked
        .options
        .iter()
        .map(|option| format!("{} ({})", option.option_id, option.name))
        .collect();
    options.join(", ")
}

async fn answer_question(
    connection: &mut Connection,
    asked: &ElicitationRequestedNotification,
    answer: &Answer,
) -> Result<String> {
    let id = asked.elicitation_id.to_string();
    let (action, said) = match answer {
        Answer::Accept(fields) => {
            let mut accepted = ElicitationAcceptAction::new();
            if asked.mode == RaisedMode::Url {
                if let Some((field, _)) = fields.first() {
                    return Err(usage(format!(
                        "--field {field}: {id} asks to open a page, and has no fields"
                    )));
                }
            } else {
                let content = form::filled(&asked.requested_schema, fields).map_err(usage)?;
                accepted.content = Some(content.into_iter().collect());
            }
            let said = match &asked.url {
                Some(url) => format!("Accepted {id}; the page to open is {url}"),
                None => format!("Answered {id}"),
            };
            (ElicitationAction::Accept(accepted), said)
        }
        Answer::Decline => (ElicitationAction::Decline, format!("Declined {id}")),
        Answer::Cancel => (ElicitationAction::Cancel, format!("Dismissed {id}")),
        Answer::Pick(_) => {
            return Err(usage(format!(
                "{id} is a question: answer it with --accept and a --field for each value, \
                 --decline or --cancel"
            )));
        }
    };
    let request = ClientRequest::RespondElicitation(RespondElicitationRequest {
        elicitation_id: asked.elicitation_id.clone(),
        response: CreateElicitationResponse::new(action),
    });
    respond(connection, &id, request, |error| {
        let response = resolved_with(error, "response");
        response.map(|response| question_ending(Some(&response)))
    })
    .await?;
    Ok(said)
}

/// Sends an answer to `id`. A request another client answered first, or its agent withdrew, since
/// the session was read is refused as not pending, `ending` reading what it resolved with.
async fn respond(
    connection: &mut Connection,
    id: &str,
    request: ClientRequest,
    ending: impl Fn(&RpcError) -> Option<String>,
) -> Result<()> {
    let (sent, _) = connection.writer.send(request).await?;
    let payload = crate::print::await_response(&mut connection.lines, &sent).await?;
    if let ResponsePayload::Error(error) = &payload {
        if matches!(
            error.code,
            error_code::UNKNOWN_PERMISSION | error_code::UNKNOWN_ELICITATION
        ) {
            let ending = ending(error).unwrap_or_else(|| NOT_RECORDED.to_string());
            return Err(not_pending(id, &ending));
        }
        if let Some(field) = resolved_with::<String>(error, "key") {
            return Err(usage(format!("--field {field}: {}", error.detailed())));
        }
    }
    answered(&connection.initialized, "answer", payload).map(drop)
}

fn resolved_with<T: serde::de::DeserializeOwned>(error: &RpcError, member: &str) -> Option<T> {
    serde_json::from_value(error.data.as_ref()?.get(member)?.clone()).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_whose_ending_is_not_recorded_yet_is_not_called_withdrawn() {
        assert_eq!(permission_ending(None, &[]), NOT_RECORDED);
        assert_eq!(question_ending(None), NOT_RECORDED);

        let cancelled =
            v2::RequestPermissionOutcome::Cancelled(v2::CancelledPermissionOutcome::new());
        assert_eq!(permission_ending(Some(&cancelled), &[]), NO_ANSWER);
        let cancelled = CreateElicitationResponse::new(ElicitationAction::Cancel);
        assert_eq!(question_ending(Some(&cancelled)), NO_ANSWER);
    }
}
