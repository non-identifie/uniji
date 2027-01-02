//! `session/fork`, served `verbatim` through the source's adapter.

use std::path::PathBuf;
use std::sync::Arc;

use agent_client_protocol::v1::schema::Meta;
use serde_json::{Value, json};
use uniji_config::StartSource;
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::session_options::{
    SessionConfigKind, SessionConfigOption, SessionConfigOptionValue,
};
use uniji_protocol::{
    RpcError,
    prompt::{PromptCapabilities, PromptRequest, check_prompt},
    session::{
        DeleteSessionRequest, ForkHistory, ForkSessionRequest, NewSessionRequest, SessionId,
        SessionOrigin, forked,
    },
    session_options::InitialSessionConfigOption,
};
use uniji_server::air::AirName;
use uniji_server::fold::minted_message_id;

use crate::adapter::{adapter_sender, ask};
use crate::hooks::Opened;
use crate::state::{DaemonCommand, OpenAsk, OpenOrigin, SharedState};

/// The adapters that read the AIR cut point; any other one ignores it
/// silently. Their `agentInfo.name`, in the npm and the compiled binary form
/// alike.
const CUT_READER_PACKAGES: [&str; 2] = [
    "@agentclientprotocol/claude-agent-acp",
    "@agentclientprotocol/codex-acp",
];

pub(crate) fn reads_cut_point(agent_name: Option<&str>) -> bool {
    agent_name.is_some_and(|name| CUT_READER_PACKAGES.contains(&name))
}

#[cfg(any(test, feature = "testing"))]
/// The adapter packages whose fork honours a cut point, as `npm` names them.
#[must_use]
pub fn cut_reader_packages() -> Vec<String> {
    CUT_READER_PACKAGES.map(String::from).to_vec()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Cut {
    BeforeAnyPrompt,
    AfterAgentMessage { message_id: String, kept: usize },
}

/// The point an agent is asked to fork its session at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentCut {
    /// After this agent message, as the AIR extension names it.
    AfterMessage(String),
    /// At this cursor the agent announced.
    AtCursor(String),
}

/// Where a session comes from, and what its agent holds of it that its transcript does not show.
#[derive(Debug, Clone)]
pub struct Ancestry {
    /// The session it comes from, and how.
    pub origin: SessionOrigin,
    /// `SessionHeader::inherits_through`
    pub inherits_through: Option<String>,
    /// `SessionHeader::unfinished_turn`
    pub unfinished_turn: Option<String>,
}

impl From<SessionOrigin> for Ancestry {
    fn from(origin: SessionOrigin) -> Self {
        Self {
            origin,
            inherits_through: None,
            unfinished_turn: None,
        }
    }
}

/// A fork from now is cut at the snapshot's end too, so a turn starting while
/// the adapter forks stays out of its context. A turn the adapter cannot keep
/// whole is refused rather than cut short: a tool call has no `messageId`.
///
/// `inherited` is the session's `SessionHeader::inherits_through`.
pub(crate) fn cut(
    transcript: &[TranscriptEntry],
    before: Option<&str>,
    inherited: Option<&str>,
) -> Result<Cut, RpcError> {
    let at = match before {
        None => transcript.len(),
        Some(before) => prompt_position(transcript, before)?,
    };
    cut_at(transcript, at, inherited).ok_or_else(|| {
        uncuttable(&before.map_or_else(|| "now".to_string(), |id| format!("before prompt {id}")))
    })
}

/// Where a side chat asked about the message `about`, or about now, is cut: after that turn, or
/// before one still running, with what was said in it so far.
fn side_chat_cut(
    transcript: &[TranscriptEntry],
    about: Option<&str>,
    inherited: Option<&str>,
) -> Result<(Cut, Option<String>), RpcError> {
    let through = match about {
        None => transcript.len(),
        Some(about) => after_turn_of(transcript, about)?,
    };
    let finished = finished_turns(transcript).min(through);
    let cut = cut_at(transcript, finished, inherited).ok_or_else(|| {
        uncuttable(&about.map_or_else(
            || "now".to_string(),
            |about| format!("about message {about}"),
        ))
    })?;
    let unfinished = crate::side_chat::unfinished_turn(&transcript[finished..through]);
    Ok((cut, unfinished))
}

fn after_turn_of(transcript: &[TranscriptEntry], message: &str) -> Result<usize, RpcError> {
    let turn = transcript
        .iter()
        .find(|entry| is_message(&entry.body, message))
        .map(|entry| entry.turn)
        .ok_or_else(|| RpcError::no_fork_point(format!("no message {message}"), None))?;
    Ok(transcript
        .iter()
        .rposition(|entry| entry.turn == turn)
        .map_or(0, |last| last + 1))
}

/// How many entries the transcript's finished turns hold.
fn finished_turns(transcript: &[TranscriptEntry]) -> usize {
    transcript
        .iter()
        .rposition(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
        .map_or(0, |end| end + 1)
}

fn is_message(body: &EntryBody, id: &str) -> bool {
    match body {
        EntryBody::AgentMessage(message) => *message.message_id.0 == *id,
        _ => body
            .prompt_message_id()
            .is_some_and(|prompt| *prompt.0 == *id),
    }
}

fn uncuttable(point: &str) -> RpcError {
    RpcError::no_fork_point(
        format!(
            "a fork {point} needs the turn before it to have ended on an agent message the agent can cut after"
        ),
        None,
    )
}

/// How to cut before the entry at `at`, or `None` where no agent can.
pub(crate) fn cut_at(
    transcript: &[TranscriptEntry],
    at: usize,
    inherited: Option<&str>,
) -> Option<Cut> {
    let preceding = &transcript[..at];
    if !preceding.iter().any(|entry| entry.body.is_prompt()) {
        return Some(match inherited {
            Some(message_id) => Cut::AfterAgentMessage {
                message_id: message_id.to_string(),
                kept: 0,
            },
            None => Cut::BeforeAnyPrompt,
        });
    }
    finished_on_stamped_agent_message(preceding).map(|message_id| Cut::AfterAgentMessage {
        message_id,
        kept: at,
    })
}

pub(crate) fn prompt_position(
    transcript: &[TranscriptEntry],
    before: &str,
) -> Result<usize, RpcError> {
    let Some(at) = transcript.iter().position(|entry| {
        entry
            .body
            .prompt_message_id()
            .is_some_and(|id| id.to_string() == before)
    }) else {
        return Err(RpcError::no_fork_point(format!("no prompt {before}"), None));
    };
    if steered(transcript, at) {
        return Err(RpcError::no_fork_point(
            format!(
                "prompt {before} was steered into a running turn, which no agent can cut before"
            ),
            None,
        ));
    }
    Ok(at)
}

/// Whether the prompt at `at` joined a turn another prompt had opened.
pub(crate) fn steered(transcript: &[TranscriptEntry], at: usize) -> bool {
    let turn = transcript[at].turn;
    transcript[..at]
        .iter()
        .rev()
        .take_while(|entry| entry.turn == turn)
        .any(|entry| entry.body.is_prompt())
}

fn finished_on_stamped_agent_message(entries: &[TranscriptEntry]) -> Option<String> {
    if !entries
        .last()
        .is_some_and(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
    {
        return None;
    }
    let last = entries.iter().rposition(|entry| match &entry.body {
        EntryBody::AgentMessage(m) => m.message_id.to_string() != minted_message_id(entry.id),
        _ => false,
    })?;
    let EntryBody::AgentMessage(message) = &entries[last].body else {
        return None;
    };
    entries[last + 1..]
        .iter()
        .all(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
        .then(|| message.message_id.to_string())
}

pub(crate) fn air_cut_meta(message_id: &str) -> Meta {
    AirName::Fork.meta(&json!({"version": 1, "messageId": message_id}))
}

struct Source {
    adapter: String,
    acp_session_id: Option<String>,
    cwd: Option<PathBuf>,
    options: Vec<SessionConfigOption>,
    prompt_capabilities: PromptCapabilities,
    system_prompt: Option<Box<uniji_protocol::session::SystemPrompt>>,
    setup: crate::client_setup::ClientSetup,
    transcript: Vec<TranscriptEntry>,
    inherits_through: Option<String>,
}

/// What an [`adapter_fork`] makes of its source.
struct Forking {
    message_id: String,
    kept: usize,
    from: Ancestry,
    title: Option<String>,
    /// A hook's side chat.
    hidden: bool,
}

pub(crate) async fn serve(
    params: ForkSessionRequest,
    title: Option<String>,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let (grant, source) = read_source(&params, state).await?;
    uniji_server::fork::admit(&params, grant.as_ref())?;
    let uniji = params.uniji();
    if let Some(prompt) = &uniji.prompt {
        crate::ipc::refuse_unservable(prompt, &params.session_id, state).await?;
        check_prompt(prompt, &source.prompt_capabilities)?;
    }
    let inherited = source.inherits_through.as_deref();
    let (cut, unfinished_turn) = match &uniji.side_chat {
        Some(asked) => side_chat_cut(&source.transcript, asked.message_id.as_deref(), inherited)?,
        None => (
            cut(&source.transcript, uniji.message_id.as_deref(), inherited)?,
            None,
        ),
    };
    let cwd = crate::ipc::validated_cwd(params.cwd.clone().map(PathBuf::from))
        .await?
        .or(source.cwd.clone());

    let state = state.clone();
    // A connection that closes drops its request, and a side chat left half made would stand in
    // its source's mode.
    tokio::spawn(async move {
        Box::pin(make(
            params,
            source,
            cut,
            unfinished_turn,
            cwd,
            title,
            &state,
        ))
        .await
    })
    .await
    .map_err(|error| RpcError::internal_error(format!("the fork did not finish: {error}")))?
}

async fn make(
    params: ForkSessionRequest,
    source: Source,
    cut: Cut,
    unfinished_turn: Option<String>,
    cwd: Option<PathBuf>,
    title: Option<String>,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let uniji = params.uniji();
    let source_id = params.session_id.clone();
    let is_side_chat = uniji.side_chat.is_some();
    let origin = match uniji.side_chat {
        Some(asked) => SessionOrigin::side_chat(source_id.clone(), asked),
        None => SessionOrigin::forked(source_id.clone()),
    };
    let Opened { session_id, place } = match cut {
        Cut::BeforeAnyPrompt => {
            let from = Ancestry {
                unfinished_turn,
                ..Ancestry::from(origin)
            };
            empty_fork(from, &source, cwd, title, state).await?
        }
        Cut::AfterAgentMessage { message_id, .. } if is_side_chat => {
            let side_chat = Forking {
                from: Ancestry {
                    origin,
                    inherits_through: Some(message_id.clone()),
                    unfinished_turn,
                },
                message_id,
                kept: 0,
                title,
                hidden: false,
            };
            adapter_fork(source, cwd, side_chat, state).await?
        }
        Cut::AfterAgentMessage { message_id, kept } => {
            let first_dropped = source
                .transcript
                .get(kept)
                .map_or(u64::MAX, |entry| entry.id);
            let origin = if kept == 0 {
                origin
            } else {
                SessionOrigin::forked_through(source_id.clone(), message_id.clone())
            };
            let fork = Forking {
                message_id,
                kept,
                from: Ancestry {
                    inherits_through: source.inherits_through.clone(),
                    ..Ancestry::from(origin)
                },
                title,
                hidden: false,
            };
            let forked = adapter_fork(source, cwd, fork, state).await?;
            state
                .extensions
                .forked(&params.session_id, &forked.session_id, first_dropped)
                .await;
            forked
        }
    };
    record_source_worktree(state, &params.session_id, &session_id).await;
    if is_side_chat && let Err(untaken) = crate::side_chat::start_safest(state, &session_id).await {
        let refused = RpcError::agent_failed(untaken, None);
        let deleting = DeleteSessionRequest::new(session_id.clone());
        let deleted = crate::ipc::delete(deleting, state).await;
        return Err(uniji_server::fork::discarded(refused, &session_id, deleted));
    }
    crate::ipc::take_starting_values(&session_id, &params.config_options, state).await;
    state
        .hooks
        .session_started(state, &session_id, StartSource::Fork, place)
        .await;
    if let Some(prompt) = uniji.prompt.filter(|prompt| !prompt.is_empty()) {
        let first = PromptRequest::new(session_id.clone(), prompt);
        Box::pin(crate::ipc::prompt_fork(first, &source_id, state)).await?;
    }
    response(session_id, ForkHistory::Verbatim, state).await
}

/// A fork of `params.session_id` for a hook's side chat: cut where the session now stands,
/// hidden from the list and the bus, carrying no prompt. Refused where the session or the
/// agent cannot fork, which leaves the caller to start a session of its own.
pub(crate) async fn side_chat_fork(
    params: &ForkSessionRequest,
    state: &Arc<SharedState>,
) -> Result<SessionId, RpcError> {
    let (grant, source) = read_source(params, state).await?;
    uniji_server::fork::admit(params, grant.as_ref())?;
    let Cut::AfterAgentMessage { message_id, kept } =
        cut(&source.transcript, None, source.inherits_through.as_deref())?
    else {
        return Err(RpcError::no_fork_point(
            "the session has nothing to fork yet",
            None,
        ));
    };
    let cwd = source.cwd.clone();
    let hidden = Forking {
        message_id,
        kept,
        from: Ancestry {
            inherits_through: source.inherits_through.clone(),
            ..Ancestry::from(SessionOrigin::forked(params.session_id.clone()))
        },
        title: None,
        hidden: true,
    };
    adapter_fork(source, cwd, hidden, state)
        .await
        .map(|opened| opened.session_id)
}

async fn read_source(
    params: &ForkSessionRequest,
    state: &Arc<SharedState>,
) -> Result<(Option<uniji_protocol::session::ForkCapability>, Source), RpcError> {
    let sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get(&params.session_id) else {
        return Err(RpcError::unknown_session(&params.session_id));
    };
    let summary = crate::session_view::summary_of(state, &params.session_id, entry).await;
    let transcript = entry.transcript.lock().await.clone();
    Ok((
        summary.uniji.capabilities.fork,
        Source {
            adapter: entry.adapter.clone(),
            acp_session_id: entry.acp_session_id.clone(),
            cwd: entry.cwd.clone(),
            options: entry.config.options().to_vec(),
            prompt_capabilities: entry.prompt_capabilities.clone().unwrap_or_default(),
            system_prompt: params
                .system_prompt
                .clone()
                .or_else(|| entry.system_prompt.clone()),
            setup: entry.client_setup.clone().replaced(
                params.mcp_servers.clone(),
                params.additional_directories.clone(),
            ),
            transcript,
            inherits_through: entry.inherits_through.clone(),
        },
    ))
}

/// The fork's options and commands, as its session holds them.
pub(crate) async fn response(
    session_id: SessionId,
    history: ForkHistory,
    state: &SharedState,
) -> Result<Value, RpcError> {
    let (config_options, available_commands) = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .map(|entry| {
            (
                state.answered_options(&session_id, entry),
                entry.available_commands.clone(),
            )
        })
        .unwrap_or_default();
    serde_json::to_value(
        forked(session_id, history)
            .config_options(config_options)
            .available_commands(available_commands),
    )
    .map_err(|error| RpcError::internal_error(error.to_string()))
}

async fn record_source_worktree(state: &SharedState, source_id: &str, fork_id: &str) {
    let mut sessions = state.sessions.lock().await;
    let Some(cwd) = sessions
        .get(fork_id)
        .filter(|fork| fork.worktree.is_none())
        .and_then(|fork| fork.cwd.clone())
    else {
        return;
    };
    let Some(source) = crate::worktree::source_of(&sessions, source_id, &cwd) else {
        return;
    };
    if let Some(fork) = sessions.get_mut(fork_id) {
        fork.source_worktree = Some(source.clone());
        crate::session_file::record_worktree_source(state, fork_id, source).await;
    }
}

async fn empty_fork(
    from: Ancestry,
    source: &Source,
    cwd: Option<PathBuf>,
    title: Option<String>,
    state: &Arc<SharedState>,
) -> Result<Opened, RpcError> {
    let request = uniji_protocol::daemon::titled(
        NewSessionRequest {
            cwd,
            config_options: source.options.iter().filter_map(starting_value).collect(),
            system_prompt: source.system_prompt.clone(),
            mcp_servers: source.setup.mcp_servers.clone(),
            additional_directories: source.setup.additional_directories.clone(),
            ..NewSessionRequest::default()
        }
        .with_adapter(source.adapter.clone()),
        title,
    );
    let uniji = request.uniji();
    let opening = crate::ipc::create_session(request, uniji, Some(from), state, StartSource::Fork);
    Box::pin(opening).await.map(|(_, opened)| opened)
}

fn starting_value(option: &SessionConfigOption) -> Option<InitialSessionConfigOption> {
    let value = match &option.kind {
        SessionConfigKind::Select(select) => SessionConfigOptionValue::Id {
            value: select.current_value.clone(),
        },
        SessionConfigKind::Boolean(boolean) => SessionConfigOptionValue::Boolean {
            value: boolean.current_value,
        },
        _ => return None,
    };
    Some(InitialSessionConfigOption::new(
        option.config_id.clone(),
        value,
    ))
}

async fn adapter_fork(
    mut source: Source,
    cwd: Option<PathBuf>,
    fork: Forking,
    state: &Arc<SharedState>,
) -> Result<Opened, RpcError> {
    let Some(acp_session_id) = source.acp_session_id else {
        return Err(RpcError::fork_unsupported(
            &fork.from.origin.session_id,
            "the session has no agent session to fork",
        ));
    };
    let cwd = crate::ipc::cwd_or_own(cwd)?;
    if !fork.hidden {
        crate::shim::refuse_unhooked(state, &source.adapter, Some(&cwd), None).await?;
    }
    source.transcript.truncate(fork.kept);
    crate::explain::fail_running(&mut source.transcript);
    let cmd_tx = adapter_sender(state, Some(&source.adapter))
        .await
        .map_err(|error| error.unavailable())?;
    ask(&cmd_tx, "agent", |reply| DaemonCommand::OpenSession {
        ask: OpenAsk {
            cwd: Some(cwd),
            worktree: None,
            origin: OpenOrigin::Fork {
                from: fork.from,
                acp_session_id,
                cut: fork.message_id,
                seed: source.transcript,
            },
            title: fork.title,
            system_prompt: source.system_prompt,
            setup: source.setup,
            side_chat: fork.hidden,
            toolless: false,
        },
        reply,
    })
    .await?
}

#[cfg(test)]
mod cut_reader_tests {
    #[test]
    fn cut_readers_are_the_claude_and_codex_packages() {
        assert_eq!(
            super::cut_reader_packages(),
            [
                "@agentclientprotocol/claude-agent-acp",
                "@agentclientprotocol/codex-acp"
            ]
        );
    }
}

/// Where a session forking itself is cut: before the prompt of a turn still in the
/// transcript, so the fork carries every finished turn; `None` forks from now.
pub(crate) fn self_cut(transcript: &[TranscriptEntry]) -> Option<String> {
    let last = transcript.last()?;
    if matches!(last.body, EntryBody::TurnEnd(_)) {
        return None;
    }
    transcript
        .iter()
        .filter(|entry| entry.turn == last.turn)
        .find_map(|entry| entry.body.prompt_message_id().map(ToString::to_string))
}

#[cfg(test)]
mod self_cut_tests {
    use uniji_protocol::entry::{EntryBody, TranscriptEntry, TurnEndBody, v2};

    use super::self_cut;

    fn entry(id: u64, turn: u64, body: EntryBody) -> TranscriptEntry {
        TranscriptEntry {
            id,
            turn,
            recorded_at: 0,
            updated_at: 0,
            body,
        }
    }

    fn prompt(id: u64, turn: u64) -> TranscriptEntry {
        entry(
            id,
            turn,
            EntryBody::UserMessage(v2::UserMessage::new(format!("m{id}"))),
        )
    }

    #[test]
    fn a_turn_in_progress_is_cut_before_its_prompt() {
        let transcript = [
            prompt(1, 1),
            entry(
                2,
                1,
                EntryBody::TurnEnd(TurnEndBody {
                    stop_reason: "end_turn".to_string(),
                }),
            ),
            prompt(3, 2),
        ];
        assert_eq!(self_cut(&transcript).as_deref(), Some("m3"));
    }

    #[test]
    fn a_turn_another_session_opened_is_cut_before_its_message() {
        let sent = EntryBody::prompt(v2::UserMessage::new("m1"), Some("a-parent".to_string()));
        let transcript = [entry(1, 1, sent)];
        assert_eq!(self_cut(&transcript).as_deref(), Some("m1"));
        assert!(matches!(super::prompt_position(&transcript, "m1"), Ok(0)));
    }

    #[test]
    fn a_session_between_turns_forks_from_now() {
        let transcript = [
            prompt(1, 1),
            entry(
                2,
                1,
                EntryBody::TurnEnd(TurnEndBody {
                    stop_reason: "end_turn".to_string(),
                }),
            ),
        ];
        assert_eq!(self_cut(&transcript), None);
        assert_eq!(self_cut(&[]), None);
    }
}
