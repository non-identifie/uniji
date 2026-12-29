//! The hooks `config.toml` declares, run at the points of a session's life.
//!
//! Every event runs the `command` and `mcp-tool` handlers. `Stop` and `SessionStart` run
//! `followup`, `skill` and `side-chat` too, and `UserPromptSubmit` and `SessionTitle` run
//! `side-chat`. The agent's own hook raises the tool events and asks for them to be run, as it
//! does a prompt and a start in a session outside Uniji.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_client_protocol::schema::MaybeUndefined;
use serde::Serialize;
use serde_json::{Map, Value};
use uniji_config::{
    Handler, Hook, HookEnvelope, HookEvent, HookInput, OnFailure, PreArchiveInput, RaisedEnvelope,
    SideChat, StopInput, TitleHeld, ToolCall, ToolHookInput,
};
use uniji_protocol::daemon::{HookFailure, RunHooksResponse};
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::SessionNoticeNotification;
use uniji_protocol::session::SessionId;

use crate::agent_plugins::{AgentPlugins, Found, Problem};
use crate::declared_setup::DeclaredSetup;
use crate::shim::Agent;
use crate::state::{SessionEntry, SharedState};

mod answer;
mod archived;
mod command;
mod context;
mod contributed;
mod mcp;
mod portable;
mod requested;
mod source;
mod title;
mod worktree;

use answer::{Answer, read_guard, read_turn_end};
pub(crate) use archived::{Archiving, raise_archived};
pub(crate) use contributed::Contributors;
pub use contributed::{Answerer, Answers, ContributedHook};
use mcp::Servers;
pub use mcp::may_log;
pub use requested::{Caller, run_alone};
pub use source::Opened;
pub(crate) use source::{PromptPlace, start_input};
pub(crate) use title::from_side_chat;

pub(crate) use command::deadline_in;
use command::{Door, Ended, Failure, still_there};
use contributed::Step;

/// The `_meta` key a prompt a hook sent is recorded with, naming the hook's event.
pub(crate) const HOOK_META: &str = "sh.uniji/hook";

/// Whether the transcript's last prompt was a hook's, so a turn a restart handed over keeps
/// its `continuation_active`.
pub(crate) async fn last_prompt_was_a_hooks(transcript: &crate::session_file::Transcript) -> bool {
    let held = transcript.lock().await;
    held.iter()
        .rev()
        .find(|entry| entry.body.is_prompt())
        .is_some_and(|entry| is_a_hooks_prompt(&entry.body))
}

pub(crate) fn is_a_hooks_prompt(body: &EntryBody) -> bool {
    matches!(body, EntryBody::UserMessage(message)
        if matches!(&message.meta, MaybeUndefined::Value(meta) if meta.contains_key(HOOK_META)))
}

/// The `[[hooks]]` the daemon was started with, in the file's order, and what runs after them:
/// the agent plugins' hooks, then those the linked extensions contribute.
#[derive(Debug, Default)]
pub struct Hooks {
    declared: Vec<Hook>,
    plugins: AgentPlugins,
    /// What was wrong in the plugins' folder when it was last read, so it is logged once.
    plugin_problems: Mutex<Vec<Problem>>,
    socket: Option<PathBuf>,
    token: Option<String>,
    servers: Servers,
    failed_in: Mutex<HashSet<(SessionId, HookEvent)>>,
    lineup: source::Lineup,
    lined_prompts: source::Marks,
    waiting_archives: source::Marks,
    binds: source::Binds,
    archives: archived::Archives,
    contexts: context::Contexts,
    at_start: context::AtStart,
    contributors: Contributors,
}

/// What the hooks of a follow-up event decided, beyond answering.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Followed {
    /// A hook failed that `on-failure = "deny"` holds the pending action for.
    pub(crate) held: bool,
    /// A hook's prompt was queued as the session's next turn, which an armed archive waits out.
    pub(crate) prompted: bool,
}

/// A prompt to send a session on behalf of the hook `from`.
struct Prompt {
    event: HookEvent,
    from: String,
    text: String,
}

/// What the hooks of a turn's end answered so far.
#[derive(Default)]
struct Said {
    prompts: Vec<Prompt>,
    failures: Vec<HookFailure>,
    /// Which of `failures` is the first whose entry says `deny`.
    holder: Option<usize>,
}

/// What the guards of `PreArchive` decided.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// No guard objected.
    Allow,
    /// A guard refused, or failed where a failure reads as a refusal.
    Hold {
        /// What the person or the agent is told.
        detail: String,
        /// The first hook that refused, as its entry spells it.
        hook: String,
    },
    /// None refused, and this is what those that asked for a check first said.
    Check(String),
}

/// A failed hook, as a client is told of it.
struct Failed<'a> {
    event: HookEvent,
    hook: &'a str,
    detail: String,
}

/// What a guard did other than allow.
enum Objected {
    Denied(String),
    Check(String),
    Failed(Failure),
}

/// `objected`, unless it is a failure `step`'s entry lets through. `failed` is told of any.
fn standing<'h>(
    step: &Step<'h>,
    objected: Objected,
    failed: impl Fn(&Step<'h>, &Failure),
) -> Option<Objected> {
    if let Objected::Failed(failure) = &objected {
        failed(step, failure);
        if step.hook.failure() != OnFailure::Deny {
            return None;
        }
    }
    Some(objected)
}

/// What the guards of an archive decided together, from each objection and its hook.
fn combined(objections: &[(&str, Objected)]) -> Verdict {
    let mut each = objections.iter();
    let Some((hook, _)) = each.find(|(_, one)| !matches!(one, Objected::Check(_))) else {
        let checks = objections.iter().filter_map(|(_, one)| match one {
            Objected::Check(text) => Some(text.as_str()),
            Objected::Denied(_) | Objected::Failed(_) => None,
        });
        let checks: Vec<&str> = checks.collect();
        return if checks.is_empty() {
            Verdict::Allow
        } else {
            Verdict::Check(checks.join("\n\n"))
        };
    };
    let detail = match objections {
        [(_, Objected::Denied(reason))] => reason.clone(),
        [(hook, Objected::Failed(failure))] => format!("the hook `{hook}` {failure}"),
        several => {
            let told = several.iter().map(|(hook, one)| match one {
                Objected::Denied(text) | Objected::Check(text) => format!("`{hook}`: {text}"),
                Objected::Failed(failure) => format!("`{hook}` {failure}"),
            });
            told.collect::<Vec<_>>().join("\n\n")
        }
    };
    Verdict::Hold {
        detail,
        hook: (*hook).to_string(),
    }
}

impl Hooks {
    /// `socket` is what a command finds in `UNIJI_SOCKET`.
    #[must_use]
    pub fn new(declared: Vec<Hook>, socket: Option<PathBuf>) -> Self {
        Self {
            declared,
            plugins: AgentPlugins::default(),
            plugin_problems: Mutex::default(),
            socket,
            token: crate::session_token::random_hex(16)
                .inspect_err(|error| tracing::warn!(%error, "hooks are run with no token"))
                .ok(),
            servers: Servers::default(),
            failed_in: Mutex::default(),
            lineup: source::Lineup::default(),
            lined_prompts: source::Marks::default(),
            waiting_archives: source::Marks::default(),
            binds: source::Binds::default(),
            archives: archived::Archives::default(),
            contexts: context::Contexts::default(),
            at_start: context::AtStart::default(),
            contributors: Contributors::default(),
        }
    }

    /// Runs the hooks of `plugins` after the declared ones.
    #[must_use]
    pub fn with_agent_plugins(self, plugins: AgentPlugins) -> Self {
        Self { plugins, ..self }
    }

    /// The plugins there now, logging what is newly wrong with them.
    fn installed(&self) -> Found {
        let found = self.plugins.read();
        let mut known = self
            .plugin_problems
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *known != found.problems {
            for problem in found.problems.iter().filter(|one| !known.contains(one)) {
                tracing::warn!(plugin = problem.of, "agent plugin: {}", problem.detail);
            }
            known.clone_from(&found.problems);
        }
        found
    }

    /// Has the `mcp-tool` hooks call the servers `setup` declares.
    #[must_use]
    pub fn calling(self, setup: &DeclaredSetup) -> Self {
        Self {
            servers: Servers::from(setup),
            ..self
        }
    }

    /// In seconds, the most the hooks of one event a caller may ask for can take: each declared
    /// and contributed hook's timeout in turn, and one for the agent plugins'.
    #[must_use]
    pub fn longest_requested_event(&self) -> u64 {
        let plugins = self.installed();
        [
            HookEvent::PreToolUse,
            HookEvent::PostToolUse,
            HookEvent::UserPromptSubmit,
            HookEvent::SessionStart,
        ]
        .map(|event| {
            let hooks = self.steps(event);
            let plugins = if plugins.reaches(event) {
                portable::TIMEOUT_SECONDS
            } else {
                0
            };
            hooks.iter().fold(plugins, |sum, step| {
                sum.saturating_add(step.hook.timeout_seconds())
            })
        })
        .into_iter()
        .max()
        .unwrap_or_default()
    }

    /// Whether any hook is declared on a tool call, which only an agent's own hook raises. An
    /// agent plugin's or a contributed one is not a person's, so it refuses no session.
    pub(crate) fn are_on_tool_calls(&self) -> bool {
        self.declared.iter().any(|hook| hook.event.has_tool())
    }

    /// Whether any hook is declared before a tool call, where it can refuse one.
    pub(crate) fn guard_tool_calls(&self) -> bool {
        self.tool_call_guard().is_some()
    }

    /// The first hook declared before a tool call: its command's program, without the arguments,
    /// which may hold a secret the reader has no right to, or its entry's spelling.
    pub(crate) fn tool_call_guard(&self) -> Option<String> {
        let mut declared = self.declared.iter();
        let guard = declared.find(|hook| hook.event == HookEvent::PreToolUse)?;
        Some(match guard.handler() {
            Some(uniji_config::Handler::Command(command)) => shell_words::split(command)
                .ok()
                .and_then(|words| words.into_iter().next())
                .unwrap_or_default(),
            handler => handler
                .map_or("", uniji_config::Handler::spelling)
                .to_string(),
        })
    }

    /// Whether there is any `PreArchive` hook, which is what makes a swipe gated.
    pub(crate) fn guards_archive(&self) -> bool {
        !self.steps(HookEvent::PreArchive).is_empty()
    }

    /// Runs every `PreArchive` hook side by side, so whoever archives waits for the slowest
    /// alone, and combines what they object in their order. A hook that fails reads as `deny`
    /// unless its entry says `allow`.
    pub(crate) async fn archive_before(
        &self,
        state: &SharedState,
        ask: &PreArchiveInput,
    ) -> Verdict {
        let event = HookEvent::PreArchive;
        let guards = self.steps(event);
        let Ok(input) = fed(event, ask) else {
            return Verdict::Hold {
                detail: "the daemon could not describe this archive to its guards".into(),
                hook: guards.first().map_or("", Step::spelling).to_string(),
            };
        };
        let cwd = ask.envelope.cwd.as_deref().map(Path::new);
        let session_id = &ask.envelope.session_id;
        let failed = |step: &Step<'_>, failure: &Failure| {
            let spelled = step.spelling();
            tracing::warn!(
                %event,
                hook = spelled,
                session = session_id,
                "a hook {failure}"
            );
            if step.hook.failure() != OnFailure::Deny {
                let failed = Failed {
                    event,
                    hook: spelled,
                    detail: failure.to_string(),
                };
                self.show_failure(state, session_id, &failed, 1, false);
            }
        };
        let asked = guards
            .iter()
            .map(|step| self.objection(event, step, &input, still_there(cwd, event)));
        let answered = futures::future::join_all(asked).await;
        let objections = guards.iter().zip(answered).filter_map(|(step, objected)| {
            let objected = standing(step, objected?, failed)?;
            Some((step.spelling(), objected))
        });
        combined(&objections.collect::<Vec<_>>())
    }

    /// Runs `guards` in order, each in what `cwd` answers, up to the first that does not allow.
    /// `failed` is told of each that fails, which ends the run unless its entry says `allow`.
    async fn guarded<'s, 'h, 'c>(
        &self,
        event: HookEvent,
        guards: &'s [Step<'h>],
        input: &str,
        cwd: impl Fn() -> Option<&'c Path>,
        failed: impl Fn(&Step<'h>, &Failure),
    ) -> Option<(&'s Step<'h>, Objected)> {
        for step in guards {
            let objected = self.objection(event, step, input, cwd()).await;
            if let Some(objected) = objected.and_then(|one| standing(step, one, &failed)) {
                return Some((step, objected));
            }
        }
        None
    }

    /// What one guard did other than allow, a failure included whatever its entry makes of one.
    async fn objection(
        &self,
        event: HookEvent,
        step: &Step<'_>,
        input: &str,
        cwd: Option<&Path>,
    ) -> Option<Objected> {
        let answered = step
            .feed(input, cwd, self.door())
            .await
            .and_then(|ended| read_guard(event, ended));
        match answered {
            Ok(Answer::Allow) => None,
            Ok(Answer::Deny(reason)) => {
                Some(Objected::Denied(reason.unwrap_or_else(|| {
                    "the hook denied it and gave no reason".into()
                })))
            }
            Ok(Answer::Continue(text)) => Some(Objected::Check(text.trim().to_string())),
            Err(failure) => Some(Objected::Failed(failure)),
        }
    }

    /// Runs the hooks of an event an agent's own hook raised, `adapter` being the one the daemon
    /// started it under, if it did.
    pub(crate) async fn requested(
        &self,
        state: &Arc<SharedState>,
        input: HookInput,
        adapter: Option<&str>,
        caller: Caller<'_>,
    ) -> RunHooksResponse {
        match input {
            HookInput::Tool(input) => self.tool_event(state, input, caller).await,
            input => self.outside(state, input, adapter, caller).await,
        }
    }

    /// Runs the hooks of a tool event an agent's own hook raised. A session the daemon hosts is
    /// described by what the daemon holds of it, whatever the caller said; a side chat's calls
    /// raise nothing. Text for an agent that takes none on a call is sent once the turn ends.
    async fn tool_event(
        &self,
        state: &Arc<SharedState>,
        mut input: Box<ToolHookInput>,
        caller: Caller<'_>,
    ) -> RunHooksResponse {
        let event = input.event();
        let Some(plugins) = self.on(event) else {
            return RunHooksResponse::default();
        };
        let call = input.call_mut();
        let tool = call.tool_name.clone();
        let taking_none = Agent::named(&call.envelope.agent)
            .filter(|agent| !agent.takes_context_on_a_call())
            .map(|agent| (agent, call.tool_input.clone()));
        let hosted = describe(state, call).await;
        if hosted
            .as_deref()
            .is_some_and(|session_id| state.is_side_chat(session_id))
        {
            return RunHooksResponse::default();
        }
        let mark = hosted.as_deref().map_or(0, |id| self.contexts.mark(id));
        let input = HookInput::Tool(input);
        let mut ran = self.run(state, &plugins, input, caller).await;
        if let Some(session_id) = hosted {
            self.show_failures(state, &session_id, event, &ran);
            if let Some((agent, called_with)) = taking_none
                && !agent.refuses(&called_with, &ran.answer)
            {
                self.contexts
                    .hold(&session_id, mark, event, &tool, &mut ran);
            }
        }
        ran
    }

    /// Drops the text held for a session whose turn was cut off.
    pub(crate) fn forget_context(&self, session_id: &SessionId) {
        self.contexts.cut(session_id);
    }

    /// Runs the declared `Stop` hooks, the agent plugins' on `end_turn`, then the contributed
    /// ones, and sends one prompt unless this turn was a hook's or a failed hook holds its armed
    /// archive: the turn's held text, then the first answer, with the plugins' reasons behind it.
    pub(crate) async fn turn_end(&self, state: &Arc<SharedState>, turn: &StopInput) -> Followed {
        let Ok(input) = fed(HookEvent::Stop, turn) else {
            return Followed::default();
        };
        let cwd = turn.envelope.cwd.as_deref().map(Path::new);
        let mut said = Said::default();
        let contributed = self.contributed(HookEvent::Stop);
        for step in self.declared(HookEvent::Stop) {
            self.add_answer(state, &step, turn, (&input, cwd), &mut said)
                .await;
        }
        let plugins = self.installed();
        if let Some(reasons) =
            portable::stopped(&plugins, turn, self.door(), &mut said.failures).await
        {
            match said.prompts.first_mut() {
                Some(first) => first.text = format!("{}\n\n{reasons}", first.text),
                None => said.prompts.push(Prompt {
                    event: HookEvent::Stop,
                    from: "agent plugins".into(),
                    text: reasons,
                }),
            }
        }
        for step in &contributed {
            self.add_answer(state, step, turn, (&input, cwd), &mut said)
                .await;
        }
        let Said {
            mut prompts,
            failures,
            holder,
        } = said;
        let held = holder.is_some();
        let holding = holder.filter(|_| turn.armed);
        if let Some(named) = failures.get(holding.unwrap_or(0)) {
            let failed = Failed {
                event: HookEvent::Stop,
                hook: &named.hook,
                detail: named.detail.clone(),
            };
            self.show_failure(
                state,
                &turn.envelope.session_id,
                &failed,
                failures.len(),
                holding.is_some(),
            );
        }
        let context = self.contexts.take(&turn.envelope.session_id);
        if let Some(context) = &context {
            match prompts.first_mut() {
                Some(first) => first.text = format!("{}\n\n{}", context.text(), first.text),
                None => prompts.push(Prompt {
                    event: context.event,
                    from: "additional_context".into(),
                    text: context.text(),
                }),
            }
        }
        let prompted = !(held && turn.armed) && self.send_first(state, turn, prompts).await;
        if let Some(context) = context.filter(|_| !prompted && !turn.continuation_active) {
            self.contexts.keep(&turn.envelope.session_id, context);
        }
        Followed { held, prompted }
    }

    async fn add_answer(
        &self,
        state: &Arc<SharedState>,
        step: &Step<'_>,
        turn: &StopInput,
        fed: (&str, Option<&Path>),
        said: &mut Said,
    ) {
        match self.answer(state, step, turn, fed).await {
            Ok(Some(text)) => said.prompts.push(Prompt {
                event: HookEvent::Stop,
                from: step.spelling().to_string(),
                text,
            }),
            Ok(None) => {}
            Err(failure) => {
                tracing::warn!(
                    event = %step.hook.event,
                    hook = step.spelling(),
                    session = turn.envelope.session_id,
                    "a hook {failure}"
                );
                if step.hook.failure() == OnFailure::Deny {
                    said.holder.get_or_insert(said.failures.len());
                }
                said.failures.push(HookFailure {
                    hook: step.spelling().to_string(),
                    detail: failure.to_string(),
                });
            }
        }
    }

    /// What one hook answers: its plugin's, its command's or its MCP tool's, or the text of a
    /// `followup` or `skill`, which a turn a hook started never sends.
    async fn answer(
        &self,
        state: &Arc<SharedState>,
        step: &Step<'_>,
        turn: &StopInput,
        (input, cwd): (&str, Option<&Path>),
    ) -> Result<Option<String>, Failure> {
        match step.hook.handler() {
            None | Some(Handler::Command(_) | Handler::McpTool(_)) => step
                .feed(input, still_there(cwd, step.hook.event), self.door())
                .await
                .and_then(read_turn_end),
            Some(Handler::Followup(text)) if !turn.continuation_active => {
                Ok(Some(text.to_string()))
            }
            Some(Handler::Skill(skill)) if !turn.continuation_active => {
                Ok(Some(skill_prompt(skill)))
            }
            Some(Handler::SideChat(chat)) => {
                run_side_chat(state, &step.hook, chat, &turn.envelope.session_id)
                    .await
                    .and_then(|reply| read_turn_end(Ended::Answered(reply)))
            }
            Some(_) => Ok(None),
        }
    }

    async fn send_first(
        &self,
        state: &Arc<SharedState>,
        turn: &StopInput,
        prompts: Vec<Prompt>,
    ) -> bool {
        let mut prompts = prompts.into_iter();
        let Some(first) = prompts.next() else {
            return false;
        };
        for later in prompts {
            tracing::warn!(
                session = turn.envelope.session_id,
                hook = later.from,
                "a hook's prompt is dropped: only a turn's first is taken"
            );
        }
        if turn.continuation_active {
            tracing::warn!(
                session = turn.envelope.session_id,
                hook = first.from,
                "a hook's prompt is dropped: this turn was started by one"
            );
            return false;
        }
        let session_id = &turn.envelope.session_id;
        match crate::ipc::send_hook_prompt(state, session_id, first.event, first.text).await {
            Ok(sent) => sent,
            Err(error) => {
                tracing::warn!(
                    session = turn.envelope.session_id,
                    hook = first.from,
                    ?error,
                    "a hook's prompt could not be sent"
                );
                false
            }
        }
    }

    /// How a hook reaches this daemon, and the servers it may call.
    fn door(&self) -> Door<'_> {
        Door {
            socket: self.socket.as_deref(),
            token: self.token.as_deref(),
            servers: Some(&self.servers),
        }
    }

    /// Shows a session its first failure of an event, and each one that holds its armed archive.
    fn show_failure(
        &self,
        state: &SharedState,
        session_id: &SessionId,
        first: &Failed<'_>,
        failed: usize,
        holding: bool,
    ) {
        let unseen = self
            .failed_in
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert((session_id.clone(), first.event));
        if !unseen && !holding {
            return;
        }
        let more = match failed {
            1 => String::new(),
            n => format!(" {} more failed too.", n - 1),
        };
        let outcome = if holding {
            " The archive it guarded is held."
        } else {
            ""
        };
        let notice =
            v2::Notice::new(v2::NoticeSeverity::Warning, "A hook failed").description(format!(
                "The {} hook `{}` {}.{more}{outcome}",
                first.event, first.hook, first.detail
            ));
        state.publish(Event::SessionNotice(SessionNoticeNotification {
            session_id: session_id.clone(),
            notice,
        }));
    }
}

/// The reply of a hook's side chat about `source`, within the hook's timeout.
async fn side_chat_reply(
    state: &Arc<SharedState>,
    hook: &Hook,
    chat: &SideChat,
    source: Result<crate::side_chat::Source, String>,
) -> Result<String, Failure> {
    let seconds = hook.timeout_seconds();
    let within = Duration::from_secs(seconds);
    let source = source.map_err(Failure::Crashed)?;
    crate::side_chat::reply(state, chat, source, within)
        .await
        .map_err(|unanswered| match unanswered {
            crate::side_chat::Unanswered::TimedOut => Failure::TimedOut(seconds),
            crate::side_chat::Unanswered::Failed(failure) => Failure::Crashed(failure),
        })
}

/// Finds the session `call` was made in, by its Uniji id, else by the agent's own among those
/// an agent runs now, and puts what the daemon holds of it in the envelope. One it does not
/// host keeps what the caller said, less a Uniji session
/// and its title.
async fn describe(state: &SharedState, call: &mut ToolCall) -> Option<SessionId> {
    let sessions = state.sessions.lock().await;
    let said = &mut call.envelope;
    let asked = said.session_id.take();
    said.titled = TitleHeld::default();
    let (session_id, entry) = asked
        .and_then(|asked| sessions.get_key_value(&asked))
        .or_else(|| {
            let agents_own = said.agent_session_id.as_ref()?;
            let mut held = sessions.iter().filter(|(_, entry)| {
                entry.prompt_tx.is_some() && entry.acp_session_id.as_ref() == Some(agents_own)
            });
            held.next().filter(|_| held.next().is_none())
        })?;
    let mut held = RaisedEnvelope::from(envelope(state, session_id, entry));
    held.cwd = held.cwd.or(said.cwd.take());
    *said = held;
    Some(session_id.clone())
}

/// The reply of a hook's side chat about a session the daemon hosts.
async fn run_side_chat(
    state: &Arc<SharedState>,
    hook: &Hook,
    chat: &SideChat,
    session_id: &SessionId,
) -> Result<String, Failure> {
    let source = crate::side_chat::Source::hosted(state, session_id).await;
    side_chat_reply(state, hook, chat, source).await
}

/// The session file a hook is pointed to, absent when the daemon keeps no files.
fn transcript_path(state: &SharedState, session_id: &str) -> Option<String> {
    if matches!(state.persistence, crate::state::Persistence::Off) {
        return None;
    }
    let file = crate::session_file::transcript_file_name(session_id);
    Some(state.sessions_dir.join(file).to_string_lossy().into_owned())
}

fn titled(entry: &SessionEntry) -> TitleHeld {
    TitleHeld {
        title: Some(entry.label.clone()),
        title_source: entry.label_origin.source(),
    }
}

/// What every event carries about the session `entry` holds.
pub(crate) fn envelope(
    state: &SharedState,
    session_id: &str,
    entry: &SessionEntry,
) -> HookEnvelope {
    HookEnvelope {
        agent: entry.adapter.clone(),
        session_id: session_id.to_string(),
        agent_session_id: entry.acp_session_id.clone(),
        cwd: entry
            .cwd
            .as_ref()
            .map(|cwd| cwd.to_string_lossy().into_owned()),
        transcript_path: transcript_path(state, session_id),
        titled: titled(entry),
    }
}

/// The object a hook of `event` is fed.
fn fed(event: HookEvent, ask: &impl Serialize) -> serde_json::Result<String> {
    let mut input: Map<String, Value> = serde_json::from_value(serde_json::to_value(ask)?)?;
    input.insert("hook_event_name".into(), event.as_str().into());
    Ok(Value::Object(input).to_string())
}

fn skill_prompt(skill: &str) -> String {
    format!("Use the {skill} skill.")
}
