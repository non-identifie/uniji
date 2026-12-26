//! What a hook reads on the events either the daemon or an agent's own hook raises.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{
    Hook, HookEnvelope, HookEvent, MisplacedResult, StartSource, TitleHeld, ToolHookInput,
};

/// The session an event happened in, whether the daemon or an agent's own hook raised it. A
/// session the daemon hosts has its whole [`HookEnvelope`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RaisedEnvelope {
    /// The agent's id, as `config.toml` declares it, or the agent's own name outside Uniji.
    pub agent: String,
    /// The Uniji session, absent outside Uniji.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// The agent's own id for the session, where it gave one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session_id: Option<String>,
    /// The session's directory, where it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// The session file of a session the daemon hosts, which a hook may read and must not
    /// write; the agent's own transcript outside Uniji, where one is known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transcript_path: Option<String>,
    /// The title of a session the daemon hosts, empty for any other.
    #[serde(flatten)]
    pub titled: TitleHeld,
}

impl From<HookEnvelope> for RaisedEnvelope {
    fn from(hosted: HookEnvelope) -> Self {
        Self {
            agent: hosted.agent,
            session_id: Some(hosted.session_id),
            agent_session_id: hosted.agent_session_id,
            cwd: hosted.cwd,
            transcript_path: hosted.transcript_path,
            titled: hosted.titled,
        }
    }
}

/// What a `UserPromptSubmit` hook reads beside its `hook_event_name`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PromptInput {
    /// The session the prompt was sent to.
    #[serde(flatten)]
    pub envelope: RaisedEnvelope,
    /// The prompt's text.
    pub prompt: String,
}

/// What a `SessionStart` hook reads beside its `hook_event_name`. `S` is the session as the
/// session list shows it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[schemars(rename = "SessionStartInput")]
pub struct SessionStartInput<S = Map<String, Value>> {
    /// The session that started.
    #[serde(flatten)]
    pub envelope: RaisedEnvelope,
    /// Where it came from.
    pub source: StartSource,
    /// The session as the session list shows it, absent outside Uniji.
    #[serde(
        default = "Option::<S>::default",
        skip_serializing_if = "Option::<S>::is_none"
    )]
    pub session: Option<S>,
}

/// An event a caller may ask the hooks of.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum HookInput {
    /// A tool call, before or after it ran.
    Tool(Box<ToolHookInput>),
    /// A prompt about to reach the agent.
    Prompt(PromptInput),
    /// A session that started.
    Start(SessionStartInput),
}

/// Why an object is no event a caller may ask the hooks of.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum UnreadInput {
    /// It has no such event, or lacks a member the event requires.
    #[error(transparent)]
    Shape(#[from] serde_json::Error),
    /// Its `tool_profile` does not fit its event.
    #[error(transparent)]
    Result(#[from] MisplacedResult),
}

const EVENT: &str = "hook_event_name";

impl HookInput {
    /// Reads the event off the object a hook reads.
    ///
    /// # Errors
    ///
    /// When the object names another event, or does not hold what its event requires.
    pub fn read(input: Map<String, Value>) -> Result<Self, UnreadInput> {
        let event = input.get(EVENT).and_then(Value::as_str);
        let prompt = event == Some(HookEvent::UserPromptSubmit.as_str());
        let start = event == Some(HookEvent::SessionStart.as_str());
        let input = Value::Object(input);
        if prompt {
            return Ok(Self::Prompt(serde_json::from_value(input)?));
        }
        if start {
            return Ok(Self::Start(serde_json::from_value(input)?));
        }
        let input: ToolHookInput = serde_json::from_value(input)?;
        input.check()?;
        Ok(Self::Tool(Box::new(input)))
    }

    /// The object a hook reads.
    ///
    /// # Errors
    ///
    /// When a value in it has no JSON form.
    pub fn to_object(&self) -> serde_json::Result<Map<String, Value>> {
        let written = match self {
            Self::Tool(input) => serde_json::to_value(input),
            Self::Prompt(input) => serde_json::to_value(input),
            Self::Start(input) => serde_json::to_value(input),
        }?;
        let mut object: Map<String, Value> = serde_json::from_value(written)?;
        object.insert(EVENT.into(), self.event().as_str().into());
        Ok(object)
    }

    /// The event whose hooks read it.
    #[must_use]
    pub fn event(&self) -> HookEvent {
        match self {
            Self::Tool(input) => input.event(),
            Self::Prompt(_) => HookEvent::UserPromptSubmit,
            Self::Start(_) => HookEvent::SessionStart,
        }
    }

    /// The directory the event happened in.
    #[must_use]
    pub fn cwd(&self) -> Option<&str> {
        self.envelope().cwd.as_deref()
    }

    /// The Uniji session it happened in.
    #[must_use]
    pub fn session_id(&self) -> Option<&str> {
        self.envelope().session_id.as_deref()
    }

    fn envelope(&self) -> &RaisedEnvelope {
        match self {
            Self::Tool(input) => &input.call().envelope,
            Self::Prompt(input) => &input.envelope,
            Self::Start(input) => &input.envelope,
        }
    }

    /// Whether `hook` is declared on this event and not narrowed away from it.
    #[must_use]
    pub fn reaches(&self, hook: &Hook) -> bool {
        let narrowed = match self {
            Self::Tool(input) => {
                let placed = input.call().tool_profile.as_ref();
                hook.tool.as_ref().is_none_or(|tool| tool.matches(placed))
            }
            Self::Prompt(_) => true,
            Self::Start(input) => hook.source.is_none_or(|source| source == input.source),
        };
        hook.event == self.event() && narrowed
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn read(input: &Value) -> Result<HookInput, UnreadInput> {
        HookInput::read(input.as_object().cloned().expect("an object"))
    }

    #[test]
    fn each_event_reads_back_as_written() {
        for input in [
            json!({"hook_event_name": "UserPromptSubmit", "agent": "claude", "prompt": "hi"}),
            json!({"hook_event_name": "SessionStart", "agent": "claude", "cwd": "/w",
                "source": "fork", "session": {"sessionId": "claude:1"}}),
            json!({"hook_event_name": "PreToolUse", "agent": "claude", "tool_use_id": "u",
                "tool_name": "Bash", "tool_input": {}}),
        ] {
            let event = read(&input).expect("reads");
            assert_eq!(Value::Object(event.to_object().expect("writes")), input);
            assert_eq!(event.event().as_str(), input["hook_event_name"]);
        }
    }

    #[test]
    fn an_event_nobody_may_ask_for_or_missing_a_member_is_refused() {
        for input in [
            json!({"hook_event_name": "Stop", "agent": "claude"}),
            json!({"agent": "claude", "prompt": "hi"}),
            json!({"hook_event_name": "UserPromptSubmit", "agent": "claude"}),
            json!({"hook_event_name": "SessionStart", "agent": "claude"}),
            json!({"hook_event_name": "SessionStart", "agent": "claude", "source": "compact"}),
        ] {
            read(&input).expect_err(&input.to_string());
        }
    }

    fn parse(more: &str) -> Result<Hook, crate::UserConfigError> {
        let source = format!("[[hooks]]\n{more}\n");
        crate::UserConfig::parse(&source, std::path::Path::new("config.toml"))
            .map(|config| config.hooks[0].clone())
    }

    #[test]
    fn source_narrows_a_session_start() {
        let start = |source| {
            read(&json!({"hook_event_name": "SessionStart", "agent": "a", "source": source}))
                .expect("reads")
        };
        let any = parse("event = \"SessionStart\"\ncommand = \"b\"").expect("accepted");
        let forks = parse("event = \"SessionStart\"\nsource = \"fork\"\ncommand = \"b\"")
            .expect("accepted");
        assert!(start("new").reaches(&any) && start("fork").reaches(&any));
        assert!(start("fork").reaches(&forks));
        assert!(!start("new").reaches(&forks) && !start("resume").reaches(&forks));
    }

    #[test]
    fn each_event_takes_the_handlers_that_can_answer_it() {
        let chat = "side-chat = { prompt = \"x\" }";
        for (event, handler, taken) in [
            ("UserPromptSubmit", "command = \"b\"", true),
            ("UserPromptSubmit", chat, true),
            ("UserPromptSubmit", "followup = \"x\"", false),
            ("UserPromptSubmit", "skill = \"x\"", false),
            (
                "UserPromptSubmit",
                "command = \"b\"\nsource = \"new\"",
                false,
            ),
            (
                "UserPromptSubmit",
                "command = \"b\"\ntool = \"shell\"",
                false,
            ),
            ("SessionStart", "command = \"b\"", true),
            ("SessionStart", chat, true),
            ("SessionStart", "followup = \"x\"", true),
            ("SessionStart", "skill = \"x\"", true),
            (
                "SessionStart",
                "command = \"b\"\nsource = \"compact\"",
                false,
            ),
            ("SessionStart", "command = \"b\"\ntool = \"shell\"", false),
        ] {
            let read = parse(&format!("event = \"{event}\"\n{handler}"));
            assert_eq!(read.is_ok(), taken, "{event} {handler}: {read:?}");
        }
    }
}
