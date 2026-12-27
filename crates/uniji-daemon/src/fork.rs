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
        ForkHistory, ForkSessionRequest, NewSessionRequest, SessionId, SessionOrigin, forked,
    },
    session_options::InitialSessionConfigOption,
};
use uniji_server::air::AirName;
use uniji_server::fold::minted_message_id;

use crate::adapter::adapter_sender;
use crate::hooks::Opened;
use crate::state::{DaemonCommand, SharedState};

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

/// A fork from now is cut at the snapshot's end too, so a turn starting while
/// the adapter forks stays out of its context. A turn the adapter cannot keep
/// whole is refused rather than cut short: a tool call has no `messageId`.
pub(crate) fn cut(transcript: &[TranscriptEntry], before: Option<&str>) -> Result<Cut, RpcError> {
    let at = match before {
        None => transcript.len(),
        Some(before) => prompt_position(transcript, before)?,
    };
    cut_at(transcript, at).ok_or_else(|| {
        let point = before.map_or_else(|| "now".to_string(), |id| format!("before prompt {id}"));
        RpcError::no_fork_point(
            format!(
                "a fork {point} needs the turn before it to have ended on an agent message the agent can cut after"
            ),
            None,
        )
    })
}

/// How to cut before the entry at `at`, or `None` where no agent can.
pub(crate) fn cut_at(transcript: &[TranscriptEntry], at: usize) -> Option<Cut> {
    let preceding = &transcript[..at];
    if !preceding.iter().any(|entry| entry.body.is_prompt()) {
        return Some(Cut::BeforeAnyPrompt);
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
    let cut = cut(&source.transcript, uniji.message_id.as_deref())?;
    let cwd = crate::ipc::validated_cwd(params.cwd.clone().map(PathBuf::from))
        .await?
        .or(source.cwd.clone());

    let source_id = params.session_id.clone();
    let Opened { session_id, place } = match cut {
        Cut::BeforeAnyPrompt => empty_fork(&source_id, &source, cwd, title, state).await?,
        Cut::AfterAgentMessage { message_id, kept } => {
            let first_dropped = source
                .transcript
                .get(kept)
                .map_or(u64::MAX, |entry| entry.id);
            let forked = adapter_fork(
                &params.session_id,
                source,
                cwd,
                (message_id, kept),
                title,
                false,
                state,
            )
            .await?;
            state
                .extensions
                .forked(&params.session_id, &forked.session_id, first_dropped)
                .await;
            forked
        }
    };
    record_source_worktree(state, &params.session_id, &session_id).await;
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
    let Cut::AfterAgentMessage { message_id, kept } = cut(&source.transcript, None)? else {
        return Err(RpcError::no_fork_point(
            "the session has nothing to fork yet",
            None,
        ));
    };
    let cwd = source.cwd.clone();
    adapter_fork(
        &params.session_id,
        source,
        cwd,
        (message_id, kept),
        None,
        true,
        state,
    )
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
    source_id: &str,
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
    let opening = crate::ipc::create_session(
        request,
        uniji,
        Some(SessionOrigin::forked(source_id)),
        state,
        StartSource::Fork,
    );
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
    source_id: &str,
    mut source: Source,
    cwd: Option<PathBuf>,
    (cut, kept): (String, usize),
    title: Option<String>,
    side_chat: bool,
    state: &Arc<SharedState>,
) -> Result<Opened, RpcError> {
    let Some(acp_session_id) = source.acp_session_id else {
        return Err(RpcError::fork_unsupported(
            source_id,
            "the session has no agent session to fork",
        ));
    };
    let cwd = match cwd {
        Some(cwd) => cwd,
        None => std::env::current_dir().map_err(|error| {
            RpcError::internal_error(format!("resolving the working directory: {error}"))
        })?,
    };
    if !side_chat {
        crate::shim::refuse_unhooked(state, &source.adapter, Some(&cwd), None).await?;
    }
    source.transcript.truncate(kept);
    let cmd_tx = adapter_sender(state, Some(&source.adapter))
        .await
        .map_err(|error| error.unavailable())?;
    let (reply, replied) = tokio::sync::oneshot::channel();
    cmd_tx
        .send(DaemonCommand::ForkSession {
            source: source_id.to_string(),
            acp_session_id,
            cwd,
            cut,
            seed: source.transcript,
            title,
            system_prompt: source.system_prompt,
            setup: source.setup,
            side_chat,
            reply,
        })
        .map_err(|_| RpcError::unreachable("agent connection is not running"))?;
    replied
        .await
        .map_err(|_| RpcError::unreachable("agent connection dropped the reply"))?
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
