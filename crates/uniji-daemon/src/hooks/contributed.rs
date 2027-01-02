//! The hooks linked extensions contribute, run after the person's own and the agent plugins'.

use std::borrow::Cow;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use serde_json::Value;
use tokio::time::{Instant, timeout_at};
use uniji_config::{Handler, Hook, HookEvent};

use super::Hooks;
use super::command::{self, Door, Ended, Failure, OUTPUT_LIMIT};
use crate::agent_plugins::Launch;
use crate::extension::{DaemonExtension, Peer};
use crate::peer_requests::Unanswered;

/// How much of a plugin's own words a failure quotes.
const QUOTED: usize = 1000;

/// A hook an extension contributes.
#[derive(Debug, Clone)]
pub struct ContributedHook {
    /// When it runs, for how long, and what its failure reads as. It names no handler.
    pub entry: Hook,
    /// What answers it.
    pub answers: Answers,
}

/// What answers a hook an extension contributes.
#[derive(Debug, Clone)]
#[allow(
    clippy::exhaustive_enums,
    reason = "one the runner skipped would refuse nothing"
)]
pub enum Answers {
    /// A connection, asked over it.
    Connection(Answerer),
    /// A plugin's program, run and read as a `command` is.
    Program(Launch),
}

impl Answers {
    fn spelling(&self) -> String {
        match self {
            Self::Connection(answerer) => answerer.name.clone(),
            Self::Program(launch) => launch.spelling(),
        }
    }

    async fn feed(&self, hook: &Hook, input: &str, door: Door<'_>) -> Result<Ended, Failure> {
        match self {
            Self::Connection(answerer) => answerer.ask(input, hook.timeout_seconds()).await,
            Self::Program(launch) => {
                let command = launch.command().map_err(Failure::Crashed)?;
                command::fed(hook, command, input, door).await
            }
        }
    }
}

/// A connection that answers an event, sent it as a request.
#[derive(Debug, Clone)]
pub struct Answerer {
    /// What a failure calls it.
    pub name: String,
    /// The connection.
    pub peer: Peer,
    /// The request's method, whose params are the object a command is fed.
    pub method: &'static str,
}

impl Answerer {
    async fn ask(&self, input: &str, seconds: u64) -> Result<Ended, Failure> {
        let params: Value =
            serde_json::from_str(input).map_err(|error| Failure::Crashed(error.to_string()))?;
        let asked = self.peer.request(self.method, params);
        let result = tokio::time::timeout(Duration::from_secs(seconds), asked)
            .await
            .map_err(|_| Failure::TimedOut(seconds))?
            .map_err(|unanswered| {
                Failure::Unanswered(match unanswered {
                    Unanswered::Refused(error) => {
                        let said: String = error.message.chars().take(QUOTED).collect();
                        format!("the plugin answered an error: {said}")
                    }
                    Unanswered::Gone => "the plugin's connection ended first".into(),
                })
            })?;
        let answer = match result {
            Value::Null => String::new(),
            Value::Object(answer) => Value::Object(answer).to_string(),
            _ => {
                return Err(Failure::BadOutput(
                    "the plugin's answer is no object".into(),
                ));
            }
        };
        if answer.len() > OUTPUT_LIMIT {
            return Err(Failure::BadOutput(format!(
                "more than {OUTPUT_LIMIT} bytes in the plugin's answer"
            )));
        }
        Ok(Ended::Answered(answer))
    }
}

/// The linked extensions, which are asked for their hooks at each event.
#[derive(Clone, Default)]
pub(crate) struct Contributors(pub(crate) Arc<OnceLock<Vec<Arc<dyn DaemonExtension>>>>);

impl std::fmt::Debug for Contributors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Contributors").finish()
    }
}

impl Contributors {
    fn hooks(&self, event: HookEvent) -> impl Iterator<Item = ContributedHook> {
        let linked = self.0.get().into_iter().flatten();
        linked
            .flat_map(|extension| extension.hooks())
            .filter(move |hook| hook.entry.event == event)
    }
}

/// One hook of an event's run, whoever declared it.
pub(super) struct Step<'a> {
    pub(super) hook: Cow<'a, Hook>,
    /// What answers it, and what that is called; `None` for one that names its handler.
    answers: Option<(String, Answers)>,
    /// When whoever raised the event stops waiting, less what the answer takes to reach it.
    until: Option<Instant>,
}

impl<'a> From<&'a Hook> for Step<'a> {
    fn from(hook: &'a Hook) -> Self {
        Self {
            hook: Cow::Borrowed(hook),
            answers: None,
            until: None,
        }
    }
}

impl From<ContributedHook> for Step<'_> {
    fn from(hook: ContributedHook) -> Self {
        Self {
            hook: Cow::Owned(hook.entry),
            answers: Some((hook.answers.spelling(), hook.answers)),
            until: None,
        }
    }
}

impl Step<'_> {
    /// What the hook is called where it is refused or fails.
    pub(super) fn spelling(&self) -> &str {
        match &self.answers {
            Some((name, _)) => name,
            None => self.hook.handler().map_or("", Handler::spelling),
        }
    }

    pub(super) fn warn(&self, session: Option<&str>, failure: &Failure) {
        tracing::warn!(
            event = %self.hook.event,
            hook = self.spelling(),
            session,
            "a hook {failure}"
        );
    }

    /// The same hook, ended before the caller stops waiting, whose answer would be lost with it.
    pub(super) fn within(&self, until: Option<Instant>) -> Self {
        let mut hook = self.hook.clone();
        let left = until.map(super::portable::left_of);
        let seconds = left.map(|left| left.as_secs() + u64::from(left.subsec_nanos() > 0));
        if let Some(seconds) = seconds.filter(|seconds| *seconds < hook.timeout_seconds()) {
            hook.to_mut().timeout = Some(seconds);
        }
        Self {
            hook,
            answers: self.answers.clone(),
            until: left.map(|left| Instant::now() + left),
        }
    }

    /// Has a plugin, a command or an MCP tool answer `input`, the event as one JSON object.
    pub(super) async fn feed(
        &self,
        input: &str,
        cwd: Option<&Path>,
        door: Door<'_>,
    ) -> Result<Ended, Failure> {
        let answered = async {
            match &self.answers {
                Some((_, answers)) => answers.feed(&self.hook, input, door).await,
                None => command::feed(&self.hook, input, cwd, door).await,
            }
        };
        match self.until {
            Some(until) => timeout_at(until, answered)
                .await
                .unwrap_or_else(|_| Err(Failure::TimedOut(self.hook.timeout_seconds()))),
            None => answered.await,
        }
    }
}

impl Hooks {
    /// Runs what `contributors` contribute after everything else.
    #[must_use]
    pub(crate) fn with_contributors(self, contributors: Contributors) -> Self {
        Self {
            contributors,
            ..self
        }
    }

    /// The hooks the extensions contribute to `event` now, in their order.
    pub(super) fn contributed(&self, event: HookEvent) -> Vec<Step<'static>> {
        self.contributors.hooks(event).map(Step::from).collect()
    }

    /// The person's hooks of `event`, in the file's order.
    pub(super) fn declared(&self, event: HookEvent) -> impl Iterator<Item = Step<'_>> {
        let declared = self.declared.iter();
        declared
            .filter(move |hook| hook.event == event)
            .map(Step::from)
    }

    /// The person's hooks of an event, then the contributed ones; an agent plugin's run apart.
    pub(super) fn steps(&self, event: HookEvent) -> Vec<Step<'_>> {
        self.declared(event)
            .chain(self.contributed(event))
            .collect()
    }
}
