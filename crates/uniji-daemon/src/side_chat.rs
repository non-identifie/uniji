//! A hook's `side-chat` handler: a turn on a session of its own, whose reply is the hook's
//! answer. The session is hidden from the list, the bus, the hooks and the disk for the
//! daemon's life, and is deleted once the reply is read.
//!
//! A side chat a person asks for is an ordinary session `crate::fork` makes. What it shares with a
//! hook's is here: the mode it starts in, and the text its agent is told.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;

use uniji_config::{HookInput, SideChat, SideChatContext, SideChatMode};
use uniji_protocol::RpcError;
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::mode_risk::ModeRisk;
use uniji_protocol::prompt::{ContentBlock, PromptRequest, PromptRequestExt};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{DeleteSessionRequest, ForkSessionRequest, SessionId};
use uniji_protocol::session_options::{
    SessionConfigId, SessionConfigKind, SessionConfigOptionCategory, SessionConfigOptionValue,
    SessionConfigSelectOptions, SetSessionConfigOptionRequest, SetSessionConfigOptionResponse,
};

use crate::adapter::adapter_sender;
use crate::client_setup::ClientSetup;
use crate::session_file::Transcript;
use crate::state::{DaemonCommand, SharedState};

const TAIL_MESSAGES: usize = 40;
const TAIL_CHARS: usize = 24_000;
const POLL: Duration = Duration::from_millis(25);

/// Why a side chat gave no reply.
pub(crate) enum Unanswered {
    /// The deadline passed, while starting the session or waiting on its turn.
    TimedOut,
    /// Anything else, said as a person reads it.
    Failed(String),
}

impl From<String> for Unanswered {
    fn from(failure: String) -> Self {
        Self::Failed(failure)
    }
}

/// What a side chat is about.
pub(crate) struct Source {
    /// The session it may fork, absent outside Uniji.
    session_id: Option<SessionId>,
    adapter: String,
    model: Option<(SessionConfigId, String)>,
    cwd: Option<std::path::PathBuf>,
    transcript: Vec<TranscriptEntry>,
    /// A prompt the side chat judges before the session has it.
    pending: Option<String>,
}

impl Source {
    /// The session the event happened in, as the daemon holds it, or as the caller described it
    /// outside Uniji.
    pub(crate) async fn of(state: &SharedState, input: &HookInput) -> Result<Self, String> {
        let (envelope, pending) = match input {
            HookInput::Prompt(input) => (&input.envelope, Some(input.prompt.clone())),
            HookInput::Start(input) => (&input.envelope, None),
            _ => return Err("a side chat does not run on a tool call".into()),
        };
        let source = match &envelope.session_id {
            Some(session_id) => Self::hosted(state, session_id).await?,
            None => Self {
                session_id: None,
                adapter: envelope.agent.clone(),
                model: None,
                cwd: envelope.cwd.as_ref().map(Into::into),
                transcript: Vec::new(),
                pending: None,
            },
        };
        Ok(Self { pending, ..source })
    }

    /// The session `session_id` as the daemon holds it.
    pub(crate) async fn hosted(state: &SharedState, session_id: &str) -> Result<Self, String> {
        let sessions = state.sessions.lock().await;
        let entry = sessions
            .get(session_id)
            .ok_or_else(|| format!("the session {session_id} is gone"))?;
        Ok(Self {
            session_id: Some(session_id.to_string()),
            adapter: entry.adapter.clone(),
            model: entry.config.options().iter().find_map(|option| {
                match (&option.category, &option.kind) {
                    (
                        Some(SessionConfigOptionCategory::Model),
                        SessionConfigKind::Select(select),
                    ) => Some((option.config_id.clone(), select.current_value.0.to_string())),
                    _ => None,
                }
            }),
            cwd: entry.cwd.clone(),
            transcript: entry.transcript.lock().await.clone(),
            pending: None,
        })
    }
}

/// The side chat's reply to `chat.prompt`, read off its transcript once its turn has ended,
/// within `within` of the call. The session is deleted whichever way this returns, a start
/// that outlives the deadline included.
///
/// Run in a task of its own, so a caller that goes away leaves no side chat behind.
pub(crate) async fn reply(
    state: &Arc<SharedState>,
    chat: &SideChat,
    source: Source,
    within: Duration,
) -> Result<String, Unanswered> {
    let (_caller, gone) = oneshot::channel::<()>();
    let (state, chat) = (Arc::clone(state), chat.clone());
    tokio::spawn(async move { answer(&state, &chat, source, within, gone).await })
        .await
        .map_err(|error| Unanswered::Failed(error.to_string()))?
}

/// [`reply`], which gives up as at its deadline once `gone` says nobody reads the answer.
async fn answer(
    state: &Arc<SharedState>,
    chat: &SideChat,
    source: Source,
    within: Duration,
    gone: oneshot::Receiver<()>,
) -> Result<String, Unanswered> {
    let deadline = crate::hooks::deadline_in(within);
    let given_up = async move {
        tokio::select! {
            () = tokio::time::sleep_until(deadline) => {}
            _ = gone => {}
        }
    };
    tokio::pin!(given_up);
    let source = Arc::new(source);
    let mut starting = tokio::spawn({
        let (state, chat, source) = (Arc::clone(state), chat.clone(), Arc::clone(&source));
        async move { start(&state, &chat, &source).await }
    });
    let started = tokio::select! {
        biased;
        started = &mut starting => started,
        () = &mut given_up => {
            let state = Arc::clone(state);
            tokio::spawn(async move {
                if let Ok(Ok((late, _))) = starting.await {
                    forget(&state, &late).await;
                }
            });
            return Err(Unanswered::TimedOut);
        }
    };
    let (session_id, handed_tail) = started.map_err(|error| error.to_string())??;
    let asked = tokio::select! {
        biased;
        asked = ask(state, chat, &source, &session_id, handed_tail) => {
            asked.map_err(Unanswered::Failed)
        }
        () = &mut given_up => Err(Unanswered::TimedOut),
    };
    // Deleting the session stops the turn still running on it.
    forget(state, &session_id).await;
    asked
}

/// The session the side chat runs on, and whether the transcript's tail is still to be handed
/// to it: a fork already holds the context.
async fn start(
    state: &Arc<SharedState>,
    chat: &SideChat,
    source: &Source,
) -> Result<(SessionId, bool), String> {
    let same_agent = chat
        .agent
        .as_deref()
        .is_none_or(|agent| agent == source.adapter);
    if chat.context == SideChatContext::Fork
        && same_agent
        && let Some(source_id) = &source.session_id
    {
        match crate::fork::side_chat_fork(&ForkSessionRequest::new(source_id.clone()), state).await
        {
            Ok(forked) => return Ok((forked, false)),
            Err(refused) => {
                tracing::debug!(%source_id, %refused, "no fork for a side chat, handing the tail");
            }
        }
    }
    let agent = chat.agent.clone().unwrap_or_else(|| source.adapter.clone());
    let session_id = fresh(state, &agent, source.cwd.clone()).await?;
    Ok((session_id, chat.context != SideChatContext::None))
}

async fn fresh(
    state: &Arc<SharedState>,
    agent: &str,
    cwd: Option<std::path::PathBuf>,
) -> Result<SessionId, String> {
    let cmd_tx = adapter_sender(state, Some(agent))
        .await
        .map_err(|error| error.named_refusal().to_string())?;
    let (reply, replied) = tokio::sync::oneshot::channel();
    cmd_tx
        .send(DaemonCommand::NewSession {
            cwd,
            worktree: None,
            notify: false,
            scripted: false,
            unattended: false,
            side_chat: true,
            source: uniji_config::StartSource::New,
            from: None,
            title: None,
            config: Vec::new(),
            system_prompt: None,
            setup: ClientSetup::default(),
            reply,
        })
        .map_err(|_| format!("the {agent} agent's connection is not running"))?;
    replied
        .await
        .map_err(|_| format!("the {agent} agent dropped the reply"))?
        .map(|opened| opened.session_id)
        .map_err(|refused| refused.to_string())
}

async fn ask(
    state: &Arc<SharedState>,
    chat: &SideChat,
    source: &Source,
    session_id: &SessionId,
    handed_tail: bool,
) -> Result<String, String> {
    choose_mode(state, session_id, &chat.mode).await?;
    if let Some(model) = &chat.model {
        choose_model(state, session_id, model).await?;
    } else if chat
        .agent
        .as_deref()
        .is_none_or(|agent| agent == source.adapter)
        && let Some((_, model)) = &source.model
        && let Err(untaken) = choose_model(state, session_id, model).await
    {
        tracing::info!(%session_id, %untaken, "a side chat runs on its agent's default model");
    }
    let text = match handed_tail.then(|| tail_of(&source.transcript)) {
        Some(tail) if !tail.is_empty() => format!("{tail}\n\n{}", chat.prompt),
        _ => chat.prompt.clone(),
    };
    let text = match &source.pending {
        Some(pending) => format!("The prompt about to be sent:\n\n{pending}\n\n{text}"),
        None => text,
    };
    let transcript = transcript_of(state, session_id).await?;
    let before = transcript.lock().await.len();
    crate::ipc::handle_request(
        ClientRequest::Prompt(PromptRequest::text(session_id.clone(), text)),
        state,
    )
    .await
    .map_err(|refused| refused.to_string())?;
    loop {
        let ran = transcript
            .lock()
            .await
            .get(before..)
            .map(<[TranscriptEntry]>::to_vec)
            .unwrap_or_default();
        if let Some(ended) = ran
            .iter()
            .find(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
        {
            let EntryBody::TurnEnd(end) = &ended.body else {
                unreachable!("found as a turn end");
            };
            if end.stop_reason != "end_turn" {
                return Err(format!("the side chat ended its turn: {}", end.stop_reason));
            }
            let said: String = ran
                .iter()
                .filter(|entry| matches!(entry.body, EntryBody::AgentMessage(_)))
                .filter_map(|entry| entry.body.text())
                .collect();
            return if said.trim().is_empty() {
                Err(format!(
                    "the side chat said nothing (stop reason {})",
                    end.stop_reason
                ))
            } else {
                Ok(said)
            };
        }
        tokio::time::sleep(POLL).await;
    }
}

async fn transcript_of(state: &SharedState, session_id: &str) -> Result<Arc<Transcript>, String> {
    let sessions = state.sessions.lock().await;
    let entry = sessions
        .get(session_id)
        .ok_or("the side chat's session is gone")?;
    Ok(Arc::clone(&entry.transcript))
}

/// Sets the agent's preset for `mode`, failing where none fits: a write the agent never asks
/// about is not stopped by refusing its asks. A fork starts in its source's mode, so this runs
/// on every side chat.
async fn choose_mode(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    mode: &SideChatMode,
) -> Result<(), String> {
    let Some(offered) = offered_modes(state, session_id).await else {
        return match mode {
            SideChatMode::ReadOnly => {
                Err("the agent has no read-only preset; name a `mode` for this side chat".into())
            }
            SideChatMode::Preset(id) => Err(format!("the agent offers no mode, so not {id}")),
            _ => Ok(()),
        };
    };
    let Some(chosen) = mode_at(&offered.ids, mode) else {
        let wanted = String::from(mode.clone());
        return Err(format!(
            "the agent has no mode fitting {wanted}: {}",
            offered.ids.join(", ")
        ));
    };
    set_mode(state, session_id, &offered, &chosen).await
}

/// Puts a side chat a person asked for in its agent's lowest-risk mode, where it offers any.
pub(crate) async fn start_safest(
    state: &Arc<SharedState>,
    session_id: &SessionId,
) -> Result<(), String> {
    let Some(offered) = offered_modes(state, session_id).await else {
        return Ok(());
    };
    match safest(&offered.ids, &offered.current) {
        Some(chosen) => set_mode(state, session_id, &offered, chosen).await,
        None => Ok(()),
    }
}

/// The lowest-risk mode, the current one where another is no safer.
fn safest<'a>(ids: &'a [String], current: &str) -> Option<&'a String> {
    ids.iter()
        .min_by_key(|id| (ModeRisk::of_target(id), *id != current))
}

/// What a side chat's agent reads ahead of the first prompt: its parent's unfinished turn, then
/// the selection it was asked about. Empty once the transcript holds a prompt no hook sent.
pub(crate) async fn told_first(state: &SharedState, session_id: &str) -> Vec<ContentBlock> {
    let sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get(session_id) else {
        return Vec::new();
    };
    let selection = entry
        .origin
        .as_ref()
        .and_then(|origin| origin.selection.as_deref());
    let told: Vec<ContentBlock> = entry
        .unfinished_turn
        .as_deref()
        .map(ContentBlock::from)
        .into_iter()
        .chain(selection.map(quote))
        .collect();
    if told.is_empty() {
        return told;
    }
    let transcript = entry.transcript.lock().await;
    let asked = |body: &EntryBody| body.is_prompt() && !crate::hooks::is_a_hooks_prompt(body);
    if transcript.iter().any(|held| asked(&held.body)) {
        return Vec::new();
    }
    told
}

fn quote(selection: &str) -> ContentBlock {
    let quoted: Vec<String> = selection.lines().map(|line| format!("> {line}")).collect();
    ContentBlock::from(format!(
        "This question is about this part of the conversation:\n\n{}",
        quoted.join("\n")
    ))
}

/// The modes an agent offers in a session, and the one it is in.
struct OfferedModes {
    config_id: SessionConfigId,
    current: String,
    ids: Vec<String>,
}

async fn offered_modes(state: &SharedState, session_id: &str) -> Option<OfferedModes> {
    let sessions = state.sessions.lock().await;
    let options = sessions.get(session_id)?.config.options();
    options
        .iter()
        .find_map(|option| match (&option.category, &option.kind) {
            (Some(SessionConfigOptionCategory::Mode), SessionConfigKind::Select(select)) => {
                let ids = match &select.options {
                    SessionConfigSelectOptions::Ungrouped(choices) => choices
                        .iter()
                        .map(|choice| choice.value.0.to_string())
                        .collect(),
                    SessionConfigSelectOptions::Grouped(groups) => groups
                        .iter()
                        .flat_map(|group| &group.options)
                        .map(|choice| choice.value.0.to_string())
                        .collect(),
                    _ => Vec::new(),
                };
                Some(OfferedModes {
                    config_id: option.config_id.clone(),
                    current: select.current_value.0.to_string(),
                    ids,
                })
            }
            _ => None,
        })
}

async fn set_mode(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    offered: &OfferedModes,
    chosen: &str,
) -> Result<(), String> {
    if chosen == offered.current {
        return Ok(());
    }
    let set = SetSessionConfigOptionRequest::new(
        session_id.clone(),
        offered.config_id.clone(),
        SessionConfigOptionValue::Id {
            value: chosen.into(),
        },
    );
    let answered = crate::ipc::set_config_option(set, state)
        .await
        .map_err(|refused: RpcError| format!("the mode {chosen} was not taken: {refused}"))?;
    let answered: SetSessionConfigOptionResponse =
        serde_json::from_value(answered).map_err(|error| error.to_string())?;
    match answered
        .config_options
        .iter()
        .find(|option| option.config_id == offered.config_id)
        .map(|option| &option.kind)
    {
        Some(SessionConfigKind::Select(select)) if *select.current_value.0 == *chosen => Ok(()),
        _ => Err(format!("the agent did not take the mode {chosen}")),
    }
}

fn mode_at(ids: &[String], mode: &SideChatMode) -> Option<String> {
    let wanted = match mode {
        SideChatMode::Preset(id) => return ids.iter().find(|offered| *offered == id).cloned(),
        SideChatMode::ReadOnly => ModeRisk::Guarded,
        SideChatMode::Edit => ModeRisk::Edits,
        SideChatMode::Full => ModeRisk::Unguarded,
        _ => ModeRisk::Asks,
    };
    ids.iter()
        .rev()
        .map(|id| (ModeRisk::of_target(id), id))
        .filter(|(risk, _)| *risk <= wanted)
        .max_by_key(|(risk, id)| (*risk, ModeRisk::listed(id).is_some()))
        .map(|(_, id)| id.clone())
}

async fn choose_model(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    model: &str,
) -> Result<(), String> {
    let option = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(session_id)
            .and_then(|entry| {
                entry.config.options().iter().find(|option| {
                    option.category == Some(SessionConfigOptionCategory::Model)
                        && matches!(option.kind, SessionConfigKind::Select(_))
                })
            })
            .map(|option| option.config_id.clone())
    };
    let Some(config_id) = option else {
        return Err(format!("the agent has no model to choose ({model})"));
    };
    let set = SetSessionConfigOptionRequest::new(
        session_id.clone(),
        config_id,
        SessionConfigOptionValue::Id {
            value: model.into(),
        },
    );
    crate::ipc::set_config_option(set, state)
        .await
        .map(drop)
        .map_err(|refused: RpcError| format!("the model {model} was not taken: {refused}"))
}

/// Whether the transcript holds a message a side chat could be handed.
pub(crate) fn has_messages(transcript: &[TranscriptEntry]) -> bool {
    !tail_of(transcript).is_empty()
}

/// The end of the transcript as a hook's side chat is handed it, empty where nothing was said.
fn tail_of(transcript: &[TranscriptEntry]) -> String {
    last_messages(transcript)
        .map(|said| format!("The end of the conversation this question is about:\n\n{said}"))
        .unwrap_or_default()
}

/// The entries of a turn still running, as a side chat's agent is told of them.
pub(crate) fn unfinished_turn(entries: &[TranscriptEntry]) -> Option<String> {
    last_messages(entries).map(|said| {
        format!("The turn still running when this question was asked, so far:\n\n{said}")
    })
}

/// The last messages of `transcript` as plain text, cut to a size a prompt can carry.
fn last_messages(transcript: &[TranscriptEntry]) -> Option<String> {
    let said: Vec<(&str, String)> = transcript
        .iter()
        .filter_map(|entry| {
            let who = match entry.body {
                EntryBody::UserMessage(_) | EntryBody::SessionMessage(_) => "User",
                EntryBody::AgentMessage(_) => "Agent",
                _ => return None,
            };
            let text = entry.body.text()?;
            let text = text.trim();
            (!text.is_empty()).then(|| (who, text.to_string()))
        })
        .collect();
    let mut kept = Vec::new();
    let mut size = 0;
    for (who, text) in said.iter().rev().take(TAIL_MESSAGES) {
        let text = last_chars(text, TAIL_CHARS.saturating_sub(size));
        if text.is_empty() {
            break;
        }
        size += text.len();
        kept.push(format!("{who}: {text}"));
    }
    kept.reverse();
    (!kept.is_empty()).then(|| kept.join("\n\n"))
}

/// The last `limit` bytes of `text`, from a character boundary.
fn last_chars(text: &str, limit: usize) -> &str {
    let mut from = text.len().saturating_sub(limit);
    while !text.is_char_boundary(from) {
        from += 1;
    }
    &text[from..]
}

async fn forget(state: &Arc<SharedState>, session_id: &SessionId) {
    let deleted = crate::ipc::delete(DeleteSessionRequest::new(session_id.clone()), state).await;
    if let Err(refused) = deleted {
        tracing::warn!(%session_id, %refused, "a side chat's session was not deleted");
    }
}

#[cfg(test)]
mod tests {
    use uniji_protocol::entry::TranscriptEntry;

    use uniji_config::SideChatMode;

    use super::{TAIL_CHARS, TAIL_MESSAGES, mode_at, safest, tail_of, unfinished_turn};
    use crate::testing::{agent_text, user_text};

    fn entry(id: u64, body: uniji_protocol::entry::EntryBody) -> TranscriptEntry {
        TranscriptEntry {
            id,
            turn: 0,
            recorded_at: 0,
            updated_at: 0,
            body,
        }
    }

    #[test]
    fn the_tail_holds_its_size_whatever_the_newest_message_carries() {
        let long = "é".repeat(TAIL_CHARS);
        let transcript = [
            entry(1, user_text("earlier")(1)),
            entry(2, agent_text(&long)(2)),
        ];

        let tail = tail_of(&transcript);

        assert!(tail.len() < TAIL_CHARS + 100, "{}", tail.len());
        assert!(tail.contains("Agent: é"));
        assert!(!tail.contains("earlier"));
    }

    #[test]
    fn a_running_turn_is_told_as_a_hooks_tail_is_cut() {
        let asked = entry(1, user_text("why a queue?")(1));
        let said = [asked.clone(), entry(2, agent_text("Because")(2))];
        assert_eq!(
            unfinished_turn(&said).as_deref(),
            Some(
                "The turn still running when this question was asked, so far:\n\n\
                 User: why a queue?\n\nAgent: Because"
            )
        );
        assert_eq!(unfinished_turn(&[]), None);

        let long = agent_text(&"é".repeat(TAIL_CHARS));
        let mut chatty = vec![asked.clone()];
        chatty.extend(
            (2..)
                .take(TAIL_MESSAGES)
                .map(|id| entry(id, agent_text("on it")(id))),
        );
        for turn in [vec![asked, entry(2, long(2))], chatty] {
            let body = |text: &str| text.split_once("\n\n").expect("a heading").1.to_string();
            let told = body(&unfinished_turn(&turn).expect("told"));
            assert_eq!(told, body(&tail_of(&turn)));
            assert!(told.len() < TAIL_CHARS + 100, "{}", told.len());
            assert!(!told.contains("why a queue?"));
        }
    }

    #[test]
    fn a_mode_is_taken_at_its_risk_else_the_nearest_safer_one_and_a_preset_by_name() {
        let ids = |names: &[&str]| names.iter().map(ToString::to_string).collect::<Vec<_>>();
        let all = ids(&["default", "plan", "acceptEdits", "bypassPermissions"]);
        let asks_only = ids(&["default", "bypassPermissions"]);
        let preset = |id: &str| SideChatMode::Preset(id.into());
        let at = |ids: &[String], mode: SideChatMode| mode_at(ids, &mode);

        assert_eq!(at(&all, SideChatMode::ReadOnly).as_deref(), Some("plan"));
        assert_eq!(at(&all, SideChatMode::AskFirst).as_deref(), Some("default"));
        assert_eq!(at(&all, SideChatMode::Edit).as_deref(), Some("acceptEdits"));
        assert_eq!(
            at(&all, SideChatMode::Full).as_deref(),
            Some("bypassPermissions")
        );
        assert_eq!(at(&asks_only, SideChatMode::ReadOnly), None);
        assert_eq!(
            at(&asks_only, SideChatMode::Edit).as_deref(),
            Some("default")
        );
        assert_eq!(
            at(&all, preset("acceptEdits")).as_deref(),
            Some("acceptEdits")
        );
        assert_eq!(at(&asks_only, preset("plan")), None);
    }

    #[test]
    fn the_safest_mode_is_the_read_only_one_else_the_one_asking_most() {
        let ids = |names: &[&str]| names.iter().map(ToString::to_string).collect::<Vec<_>>();
        for (offered, current, expected) in [
            (
                &["bypassPermissions", "default", "plan"][..],
                "default",
                Some("plan"),
            ),
            (
                &["full-access", "acceptEdits", "default"],
                "full-access",
                Some("default"),
            ),
            (&["custom-mode", "default"], "custom-mode", Some("default")),
            (&["first", "second"], "second", Some("second")),
            (&[], "gone", None),
        ] {
            let offered = ids(offered);
            assert_eq!(safest(&offered, current).map(String::as_str), expected);
        }
    }

    #[test]
    fn a_preset_of_unknown_risk_is_never_taken_for_a_word_below_full() {
        let ids = |names: &[&str]| names.iter().map(ToString::to_string).collect::<Vec<_>>();
        let beside_default = ids(&["custom-mode", "default"]);
        let beside_plan = ids(&["plan", "custom-mode"]);
        let beside_bypass = ids(&["custom-mode", "bypassPermissions"]);

        for word in [SideChatMode::AskFirst, SideChatMode::Edit] {
            assert_eq!(mode_at(&beside_default, &word).as_deref(), Some("default"));
            assert_eq!(mode_at(&beside_plan, &word).as_deref(), Some("plan"));
            assert_eq!(mode_at(&beside_bypass, &word), None);
        }
        assert_eq!(
            mode_at(&beside_bypass, &SideChatMode::Full).as_deref(),
            Some("bypassPermissions")
        );
    }
}
