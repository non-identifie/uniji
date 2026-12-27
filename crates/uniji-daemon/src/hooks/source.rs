//! The two events the daemon raises itself for a session it hosts, which the agent's own hook
//! raises for any other: a prompt about to reach the agent, and a session that started.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use futures::future::BoxFuture;
use tokio::sync::OwnedMutexGuard;
use uniji_config::{HookEvent, HookInput, PromptInput, SessionStartInput, StartSource, TitleHeld};
use uniji_protocol::RpcError;
use uniji_protocol::daemon::{HookDecision, RunHooksResponse};
use uniji_protocol::prompt::ContentBlock;
use uniji_protocol::session::{SessionId, SessionInfo};

use super::{Caller, Failed, Hooks, envelope, requested};
use crate::agent_plugins::Found;
use crate::state::SharedState;

type Lines = HashMap<SessionId, Arc<tokio::sync::Mutex<()>>>;

/// Where a session's prompts wait on its hooks, in the order they came.
#[derive(Debug, Default)]
pub(super) struct Lineup(Mutex<Lines>);

/// Holds a session's later prompts back while it lives.
pub(crate) type Place = OwnedMutexGuard<()>;

/// The sessions something stands for, each for as long as a [`Mark`] on it lives.
#[derive(Debug, Default)]
pub(super) struct Marks(Mutex<HashMap<SessionId, Mark>>);

pub(crate) type Mark = Arc<()>;

impl Marks {
    fn mark(&self, session_id: &SessionId) -> Mark {
        let mut marks = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        marks.retain(|_, mark| Arc::strong_count(mark) > 1);
        Arc::clone(marks.entry(session_id.clone()).or_default())
    }

    fn stands(&self, session_id: &str) -> bool {
        let marks = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let mark = marks.get(session_id);
        mark.is_some_and(|mark| Arc::strong_count(mark) > 1)
    }
}

/// A prompt's place in its session's line, from before its hooks run until it is queued.
pub(crate) struct PromptPlace {
    _place: Place,
    _mark: Mark,
}

/// A session an agent opened, whose own prompts wait while `place` is held.
#[derive(Debug)]
pub struct Opened {
    /// The daemon's id for it.
    pub session_id: SessionId,
    pub(crate) place: Option<Place>,
}

impl From<SessionId> for Opened {
    fn from(session_id: SessionId) -> Self {
        Self {
            session_id,
            place: None,
        }
    }
}

impl Lineup {
    fn of(&self, session_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut lines = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        lines.retain(|_, line| Arc::strong_count(line) > 1);
        Arc::clone(lines.entry(session_id.to_string()).or_default())
    }

    fn is_held(&self, session_id: &str) -> bool {
        let lines = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let line = lines.get(session_id);
        line.is_some_and(|line| Arc::strong_count(line) > 1)
    }
}

/// An agent's name, and the directory it is opening a session in.
type Opening = (String, PathBuf);

/// The sessions agents are opening. An agent's own hook can run before the daemon has the
/// session's id to know it by.
#[derive(Debug, Default)]
pub(super) struct Binds(Arc<Mutex<Vec<Arc<Opening>>>>);

/// One bind, over once dropped.
pub(crate) struct Bind {
    held: Arc<Mutex<Vec<Arc<Opening>>>>,
    opening: Arc<Opening>,
}

impl Drop for Bind {
    fn drop(&mut self) {
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|opening| !Arc::ptr_eq(opening, &self.opening));
    }
}

fn resolved(cwd: &Path) -> PathBuf {
    std::fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf())
}

impl Binds {
    fn begin(&self, adapter: &str, cwd: &Path) -> Bind {
        let opening = Arc::new((adapter.to_string(), resolved(cwd)));
        let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.push(Arc::clone(&opening));
        Bind {
            held: Arc::clone(&self.0),
            opening,
        }
    }

    fn has(&self, adapter: &str, cwd: &Path) -> bool {
        let cwd = resolved(cwd);
        let held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.iter().any(|held| held.0 == adapter && held.1 == cwd)
    }
}

impl Hooks {
    /// The agent plugins there now, when they, the person or an extension have a hook on `event`.
    pub(super) fn on(&self, event: HookEvent) -> Option<Found> {
        let plugins = self.installed();
        let is_declared = self.declared.iter().any(|hook| hook.event == event);
        let is_reached =
            is_declared || plugins.reaches(event) || !self.contributed(event).is_empty();
        is_reached.then_some(plugins)
    }

    /// Says `adapter` is opening a session in `cwd`, until what it answers is dropped, which
    /// is once the session list has the agent's id for it.
    pub(crate) fn binding(&self, adapter: &str, cwd: &Path) -> Bind {
        self.binds.begin(adapter, cwd)
    }

    /// Whether the daemon raises this event itself, so the agent's own hook must not. `adapter`
    /// is the one the caller runs under, if the daemon started it.
    async fn raises(&self, state: &SharedState, input: &HookInput, adapter: Option<&str>) -> bool {
        let (envelope, starting) = match input {
            HookInput::Prompt(prompt) => (&prompt.envelope, false),
            HookInput::Start(start) => (&start.envelope, true),
            _ => return false,
        };
        // Before the session list, which a bind that ends meanwhile has reached.
        if starting
            && let (Some(adapter), Some(cwd)) = (adapter, envelope.cwd.as_deref())
            && self.binds.has(adapter, Path::new(cwd))
        {
            return true;
        }
        let sessions = state.sessions.lock().await;
        let named = envelope.session_id.as_ref();
        named.is_some_and(|id| sessions.contains_key(id))
            || envelope.agent_session_id.as_ref().is_some_and(|agents| {
                sessions.values().any(|entry| {
                    entry.prompt_tx.is_some() && entry.acp_session_id.as_ref() == Some(agents)
                })
            })
    }

    /// Runs the hooks of a prompt or a start in a session outside Uniji. One the daemon hosts
    /// has had its hooks run by the daemon, so it answers nothing here.
    pub(super) async fn outside(
        &self,
        state: &Arc<SharedState>,
        mut input: HookInput,
        adapter: Option<&str>,
        caller: Caller<'_>,
    ) -> RunHooksResponse {
        let Some(plugins) = self.on(input.event()) else {
            return RunHooksResponse::default();
        };
        if self.raises(state, &input, adapter).await {
            return RunHooksResponse::default();
        }
        let envelope = match &mut input {
            HookInput::Prompt(prompt) => &mut prompt.envelope,
            HookInput::Start(start) => {
                start.session = None;
                &mut start.envelope
            }
            _ => return RunHooksResponse::default(),
        };
        envelope.session_id = None;
        envelope.titled = TitleHeld::default();
        self.run(state, &plugins, input, caller).await
    }

    pub(super) async fn run(
        &self,
        state: &Arc<SharedState>,
        plugins: &Found,
        input: HookInput,
        caller: Caller<'_>,
    ) -> RunHooksResponse {
        requested::run(
            &self.declared,
            (plugins, &self.contributed(input.event())),
            input,
            caller,
            self.door(),
            Some(state),
        )
        .await
    }

    /// Runs the hooks of a prompt someone sent to a session the daemon hosts, and changes it as
    /// they say. What it answers keeps the session's prompts in the order they came, and is held
    /// until this one is queued.
    ///
    /// # Errors
    ///
    /// The refusal of a hook that denied it.
    // Boxed: a side chat's own prompt comes back through here.
    pub(crate) fn prompt_submitted<'a>(
        &'a self,
        state: &'a Arc<SharedState>,
        session_id: &'a SessionId,
        prompt: &'a mut Vec<ContentBlock>,
    ) -> BoxFuture<'a, Result<Option<PromptPlace>, RpcError>> {
        Box::pin(async move {
            let guards = self.on(HookEvent::UserPromptSubmit);
            if (guards.is_none() && !self.lineup.is_held(session_id))
                || state.is_side_chat(session_id)
            {
                return Ok(None);
            }
            let place = self.line_up_prompt(session_id).await;
            let Some(plugins) = guards else {
                return Ok(Some(place));
            };
            let envelope = {
                let sessions = state.sessions.lock().await;
                let entry = sessions.get(session_id);
                entry.map(|entry| envelope(state, session_id, entry).into())
            };
            let Some(envelope) = envelope else {
                return Ok(Some(place));
            };
            let input = HookInput::Prompt(PromptInput {
                envelope,
                prompt: text_of(prompt),
            });
            let caller = Caller::default();
            let ran = self.run(state, &plugins, input, caller).await;
            self.show_failures(state, session_id, HookEvent::UserPromptSubmit, &ran);
            if ran.answer.decision == Some(HookDecision::Deny) {
                let reason = ran.answer.reason.unwrap_or_default();
                return Err(RpcError::prompt_denied(&reason));
            }
            let rewritten = ran.answer.updated_input;
            if let Some(text) = rewritten.as_ref().and_then(|input| input.as_str()) {
                replace_text(prompt, text);
            }
            let unheard = ran.failures.iter().map(|failure| {
                format!(
                    "The hook `{}` failed, so it had no say on this prompt.",
                    failure.hook
                )
            });
            prompt.extend(
                ran.answer
                    .additional_context
                    .into_iter()
                    .chain(unheard)
                    .map(ContentBlock::from),
            );
            Ok(Some(place))
        })
    }

    /// Waits behind every prompt of the session whose hooks are running, and holds back the ones
    /// after.
    pub(crate) async fn line_up(&self, session_id: &SessionId) -> Place {
        self.lineup.of(session_id).lock_owned().await
    }

    pub(crate) async fn line_up_prompt(&self, session_id: &SessionId) -> PromptPlace {
        let mark = self.lined_prompts.mark(session_id);
        PromptPlace {
            _place: self.line_up(session_id).await,
            _mark: mark,
        }
    }

    /// Whether a prompt of the session holds the line or waits in it.
    pub(crate) fn holds_a_prompt(&self, session_id: &str) -> bool {
        self.lined_prompts.stands(session_id)
    }

    /// Has each prompt accepted while the mark lives arm the session.
    pub(crate) fn mark_waiting_archive(&self, session_id: &SessionId) -> Mark {
        self.waiting_archives.mark(session_id)
    }

    pub(crate) fn has_waiting_archive(&self, session_id: &str) -> bool {
        self.waiting_archives.stands(session_id)
    }

    /// How many prompts and archives of the session hold the line or wait in it.
    #[cfg(feature = "testing")]
    #[must_use]
    pub fn lined_up(&self, session_id: &str) -> usize {
        let lines = self.lineup.0.lock().unwrap_or_else(PoisonError::into_inner);
        lines
            .get(session_id)
            .map_or(0, |line| Arc::strong_count(line) - 1)
    }

    /// Holds a new session's own prompts back until its start's hooks have run. Taken before
    /// any client can know the session, so nothing is ahead of it, and whether or not it has any
    /// yet: a plugin may bring one before they run.
    pub(crate) fn hold_prompts(&self, session_id: &SessionId) -> Option<Place> {
        self.lineup.of(session_id).try_lock_owned().ok()
    }

    /// Runs the hooks of a session that started, apart from the caller, and sends the agent the
    /// first prompt one of them answers. The session's own prompts wait for that while `place`
    /// is held.
    pub(crate) async fn session_started(
        &self,
        state: &Arc<SharedState>,
        session_id: &SessionId,
        source: StartSource,
        place: Option<Place>,
    ) {
        let Some(plugins) = self
            .on(HookEvent::SessionStart)
            .filter(|_| !state.is_side_chat(session_id))
        else {
            return;
        };
        let Some(started) = start_input(state, session_id, source).await else {
            return;
        };
        let Ok(session) = started.session.map(encoded).transpose() else {
            return;
        };
        let input = HookInput::Start(SessionStartInput {
            envelope: started.envelope,
            source,
            session,
        });
        let (state, session_id) = (Arc::clone(state), session_id.clone());
        let running: BoxFuture<'static, ()> = Box::pin(async move {
            let _place = place;
            let ran = state
                .hooks
                .run(&state, &plugins, input, Caller::default())
                .await;
            state
                .hooks
                .show_failures(&state, &session_id, HookEvent::SessionStart, &ran);
            if let Some(context) = ran.answer.additional_context {
                let hooks = &state.hooks;
                hooks.hold_from_start(&state, &session_id, context).await;
            }
            if ran.answer.decision == Some(HookDecision::Continue)
                && let Some(text) = ran.answer.reason
            {
                let event = HookEvent::SessionStart;
                if let Err(error) =
                    crate::ipc::send_hook_prompt(&state, &session_id, event, text).await
                {
                    tracing::warn!(session_id, ?error, "a hook's prompt could not be sent");
                }
            }
        });
        tokio::spawn(running);
    }

    /// Keeps what a start's hooks had to say for the session's first prompt, unless the session
    /// was deleted while they ran.
    pub(crate) async fn hold_from_start(
        &self,
        state: &SharedState,
        session_id: &SessionId,
        text: String,
    ) {
        let sessions = state.sessions.lock().await;
        if sessions.contains_key(session_id) {
            self.at_start.hold(session_id, text);
        }
    }

    /// Drops the text of a deleted session's start. Called under the lock on the sessions, so no
    /// hook still running puts it back.
    pub(crate) fn forget_start(&self, session_id: &SessionId) {
        self.at_start.take(session_id);
    }

    /// Adds what the hooks of the session's start had to tell its agent to `prompt`, the first
    /// the agent takes.
    pub(crate) fn tell_of_start(&self, session_id: &SessionId, prompt: &mut Vec<ContentBlock>) {
        prompt.extend(self.at_start.take(session_id).map(ContentBlock::from));
    }

    pub(super) fn show_failures(
        &self,
        state: &SharedState,
        session_id: &SessionId,
        event: HookEvent,
        ran: &RunHooksResponse,
    ) {
        if let Some(first) = ran.failures.first() {
            let first = Failed {
                event,
                hook: &first.hook,
                detail: first.detail.clone(),
            };
            self.show_failure(state, session_id, &first, ran.failures.len(), false);
        }
    }
}

fn encoded(session: SessionInfo) -> serde_json::Result<serde_json::Map<String, serde_json::Value>> {
    serde_json::from_value(serde_json::to_value(session)?)
}

/// What a `SessionStart` hook and a plugin read of a session the daemon hosts, `None` once it
/// is gone.
pub(crate) async fn start_input(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    source: StartSource,
) -> Option<SessionStartInput<SessionInfo>> {
    let sessions = state.sessions.lock().await;
    let entry = sessions.get(session_id)?;
    Some(SessionStartInput {
        envelope: envelope(state, session_id, entry).into(),
        source,
        session: Some(crate::session_view::summary_of(state, session_id, entry).await),
    })
}

/// A prompt's text blocks, one a line.
fn text_of(prompt: &[ContentBlock]) -> String {
    let texts = prompt.iter().filter_map(|block| match block {
        ContentBlock::Text(text) => Some(text.text.as_str()),
        _ => None,
    });
    texts.collect::<Vec<_>>().join("\n")
}

/// Puts `text` where the prompt's first text block was, in place of all of them, and keeps its
/// links and media.
fn replace_text(prompt: &mut Vec<ContentBlock>, text: &str) {
    let is_text = |block: &ContentBlock| matches!(block, ContentBlock::Text(_));
    let at = prompt.iter().position(is_text).unwrap_or_default();
    prompt.retain(|block| !is_text(block));
    prompt.insert(at, ContentBlock::from(text));
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn blocks(blocks: serde_json::Value) -> Vec<ContentBlock> {
        serde_json::from_value(blocks).expect("blocks")
    }

    #[test]
    fn a_new_text_replaces_every_text_block_and_keeps_the_rest() {
        let link = json!({"type": "resource_link", "name": "a", "uri": "file:///a"});
        let mut prompt = blocks(json!([
            link, {"type": "text", "text": "read"}, link, {"type": "text", "text": "it"},
        ]));
        assert_eq!(text_of(&prompt), "read\nit");
        replace_text(&mut prompt, "skim it");
        assert_eq!(
            serde_json::to_value(&prompt).expect("encodes"),
            json!([link, {"type": "text", "text": "skim it"}, link])
        );

        let mut wordless = blocks(json!([link]));
        assert_eq!(text_of(&wordless), "");
        replace_text(&mut wordless, "open this");
        assert_eq!(text_of(&wordless), "open this");
        assert_eq!(wordless.len(), 2);
    }

    #[test]
    fn a_bind_is_known_by_its_agent_and_directory_until_it_ends() {
        let binds = Binds::default();
        let dir = tempfile::tempdir().expect("a directory");
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(dir.path(), &link).expect("links");
        let first = binds.begin("claude", dir.path());
        let second = binds.begin("claude", &link);
        drop(first);
        assert!(binds.has("claude", dir.path()), "the other bind still runs");
        assert!(!binds.has("codex", dir.path()));
        assert!(!binds.has("claude", Path::new("/")));
        drop(second);
        assert!(!binds.has("claude", dir.path()));
    }
}
