//! `[[hooks]]`: what a person declares to run at a point of a session's life, and the
//! catalog of those points that plugins subscribe to as well.

use std::fmt;
use std::path::Path;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::tool_hooks::ToolFilter;
use crate::user_config::UserConfigError;

/// What a command hook may run for, unless its entry sets `timeout`.
pub const DEFAULT_TIMEOUT_SECONDS: u64 = 30;

/// What an observer's command may run for, unless its entry sets `timeout`.
pub const OBSERVER_TIMEOUT_SECONDS: u64 = 300;

/// One point of a session's life a hook can name, by Claude Code's name for it.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
#[non_exhaustive]
pub enum HookEvent {
    /// The daemon finished starting.
    DaemonStart,
    /// A session started, whatever its source.
    SessionStart,
    /// A session stopped being live.
    SessionEnd,
    /// Someone sent the agent a prompt, and the hook may refuse it, replace its text, or add to
    /// it.
    UserPromptSubmit,
    /// A turn ended. A `[[hooks]]` entry runs after neither a cancel nor a failure, and a plugin
    /// is told of every ending.
    Stop,
    /// A session is about to archive, and the hook may refuse or ask the agent to check first.
    PreArchive,
    /// A session was archived, and the removal of its worktree finished or declined.
    PostArchive,
    /// The daemon made or rebuilt a session's worktree, and the hook may refuse it.
    PostWorktreeCreate,
    /// An agent is about to run a tool, and the hook may refuse, ask the person, or change the
    /// input.
    PreToolUse,
    /// An agent ran a tool, and the hook may hand the agent more context.
    PostToolUse,
    /// A title is asked for, and the hook may give it.
    SessionTitle,
}

/// How an event runs its hooks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum HookKind {
    /// Run after the fact, with nothing left to refuse. Only `PostToolUse` is waited for, and may
    /// answer context for the model.
    Observer,
    /// Awaited once the turn or the session start has settled, and may answer `continue`.
    FollowUp,
    /// Awaited before the action, and answers `allow`, `deny`, or what else its event reads.
    Guard,
    /// Awaited in place of the default logic, and answers a value or nothing.
    Provider,
}

impl HookEvent {
    /// Every event of the catalog.
    pub const ALL: [Self; 11] = [
        Self::DaemonStart,
        Self::SessionStart,
        Self::SessionEnd,
        Self::UserPromptSubmit,
        Self::Stop,
        Self::PreArchive,
        Self::PostArchive,
        Self::PostWorktreeCreate,
        Self::PreToolUse,
        Self::PostToolUse,
        Self::SessionTitle,
    ];

    /// The name on the wire, which `hook_event_name` carries.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DaemonStart => "DaemonStart",
            Self::SessionStart => "SessionStart",
            Self::SessionEnd => "SessionEnd",
            Self::UserPromptSubmit => "UserPromptSubmit",
            Self::Stop => "Stop",
            Self::PreArchive => "PreArchive",
            Self::PostArchive => "PostArchive",
            Self::PostWorktreeCreate => "PostWorktreeCreate",
            Self::PreToolUse => "PreToolUse",
            Self::PostToolUse => "PostToolUse",
            Self::SessionTitle => "SessionTitle",
        }
    }

    /// How the event runs its hooks.
    #[must_use]
    pub fn kind(self) -> HookKind {
        match self {
            Self::DaemonStart | Self::SessionEnd | Self::PostArchive | Self::PostToolUse => {
                HookKind::Observer
            }
            Self::SessionStart | Self::Stop => HookKind::FollowUp,
            Self::UserPromptSubmit
            | Self::PreArchive
            | Self::PostWorktreeCreate
            | Self::PreToolUse => HookKind::Guard,
            Self::SessionTitle => HookKind::Provider,
        }
    }

    /// Whether a turn can start at the event, so a `followup` or `skill` handler has somewhere to
    /// land.
    #[must_use]
    pub fn can_start_a_turn(self) -> bool {
        matches!(self, Self::SessionStart | Self::Stop | Self::PreArchive)
    }

    /// Whether the daemon runs `[[hooks]]` entries for the event. A declaration for any other
    /// would never run, which is a gate silently dropped.
    #[must_use]
    pub fn runs_from_the_file(self) -> bool {
        !matches!(self, Self::DaemonStart | Self::SessionEnd)
    }

    /// Whether the event is about a tool call, which `tool` narrows.
    #[must_use]
    pub fn has_tool(self) -> bool {
        matches!(self, Self::PreToolUse | Self::PostToolUse)
    }

    /// Whether a `side-chat` can answer the event.
    #[must_use]
    pub fn takes_a_side_chat(self) -> bool {
        matches!(
            self,
            Self::SessionStart | Self::UserPromptSubmit | Self::Stop | Self::SessionTitle
        )
    }

    /// Whether a plugin may be told of the event without answering it. A guard, a provider and a
    /// tool call wait on an answer, so they go only to a plugin registered to give one.
    #[must_use]
    pub fn notifies_plugins(self) -> bool {
        !matches!(self.kind(), HookKind::Guard | HookKind::Provider) && !self.has_tool()
    }
}

impl fmt::Display for HookEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What a hook that crashes, times out or answers badly is read as.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum OnFailure {
    /// The action goes ahead as if the hook had no opinion.
    Allow,
    /// The action is held.
    Deny,
}

/// One `[[hooks]]` entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct Hook {
    /// The event it runs at, by its name. An unknown event refuses the file.
    pub event: HookEvent,
    /// Narrows a tool event to one kind of call. Refused on an event that has none.
    pub tool: Option<ToolFilter>,
    /// Narrows `SessionStart` to one source. Refused on any other event.
    pub source: Option<StartSource>,
    /// The command to run, split as a POSIX shell splits words, `~` expanded. It is fed one
    /// JSON object on standard input and answers on standard output or by exit code.
    pub command: Option<String>,
    /// Text sent to the session's agent as a new turn.
    pub followup: Option<String>,
    /// A skill the session's agent is asked to use, as a `followup` does.
    pub skill: Option<String>,
    /// A turn on another session, whose reply is read as a command's answer.
    pub side_chat: Option<SideChat>,
    /// A tool of an MCP server the daemon connects to, handed the event as its arguments and
    /// whose result is read as a command's answer.
    pub mcp_tool: Option<McpTool>,
    /// Seconds before the command is killed, or the tool given up on, and the hook fails. Defaults to 30, or 300
    /// for an observer.
    pub timeout: Option<u64>,
    /// What a failure reads as, overriding the event's default.
    pub on_failure: Option<OnFailure>,
}

/// What a hook runs, one of the five handlers an entry names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Handler<'a> {
    /// A process fed the event on standard input.
    Command(&'a str),
    /// Text sent to the session's agent.
    Followup(&'a str),
    /// A skill the agent is asked to use.
    Skill(&'a str),
    /// A turn on another session.
    SideChat(&'a SideChat),
    /// A tool of a declared MCP server.
    McpTool(&'a McpTool),
}

impl<'a> Handler<'a> {
    /// What the entry spells: its command, its text, its skill or its tool, or `side-chat`.
    #[must_use]
    pub fn spelling(self) -> &'a str {
        match self {
            Self::Command(text) | Self::Followup(text) | Self::Skill(text) => text,
            Self::SideChat(_) => "side-chat",
            Self::McpTool(call) => &call.tool,
        }
    }
}

impl Hook {
    /// The handler the entry names. `None` for a hook a plugin registered, which its connection
    /// answers, and for an entry not validated yet.
    #[must_use]
    pub fn handler(&self) -> Option<Handler<'_>> {
        let mut named = [
            self.command.as_deref().map(Handler::Command),
            self.followup.as_deref().map(Handler::Followup),
            self.skill.as_deref().map(Handler::Skill),
            self.side_chat.as_ref().map(Handler::SideChat),
            self.mcp_tool.as_ref().map(Handler::McpTool),
        ]
        .into_iter()
        .flatten();
        named.next().filter(|_| named.next().is_none())
    }

    /// The seconds the command runs for: the entry's, else the event kind's default.
    #[must_use]
    pub fn timeout_seconds(&self) -> u64 {
        self.timeout.unwrap_or(match self.event.kind() {
            HookKind::Observer => OBSERVER_TIMEOUT_SECONDS,
            HookKind::FollowUp | HookKind::Guard | HookKind::Provider => DEFAULT_TIMEOUT_SECONDS,
        })
    }

    /// The entry's own reading of a failure, else the event's default: `PreArchive` refuses,
    /// since an archive can be forced, `PostWorktreeCreate` since a session can start without a
    /// worktree, `SessionTitle` refuses the title asked for, and every other event goes on.
    #[must_use]
    pub fn failure(&self) -> OnFailure {
        self.on_failure.unwrap_or(match self.event {
            HookEvent::PreArchive | HookEvent::PostWorktreeCreate | HookEvent::SessionTitle => {
                OnFailure::Deny
            }
            _ => OnFailure::Allow,
        })
    }

    pub(crate) fn validate(&self, path: &Path, index: usize) -> Result<(), UserConfigError> {
        self.check().map_err(|problem| UserConfigError::Hook {
            path: path.to_path_buf(),
            index,
            problem,
        })
    }

    /// Checks that the entry names one handler, and that it would run where the entry puts it.
    ///
    /// # Errors
    ///
    /// Why it would not.
    pub fn check(&self) -> Result<(), String> {
        let Some(handler) = self.handler() else {
            return Err(
                "exactly one of `command`, `followup`, `skill`, `side-chat` and `mcp-tool` is \
                 required"
                    .into(),
            );
        };
        if matches!(handler, Handler::Followup(_) | Handler::Skill(_))
            && !self.event.can_start_a_turn()
        {
            return Err(format!(
                "`followup` and `skill` need an event where a turn can start, and {} has none",
                self.event
            ));
        }
        if matches!(handler, Handler::Followup(_) | Handler::Skill(_))
            && self.event == HookEvent::PreArchive
        {
            return Err(format!(
                "`followup` and `skill` are not run on {} by this build",
                self.event
            ));
        }
        if matches!(handler, Handler::SideChat(_)) && !self.event.takes_a_side_chat() {
            return Err(format!("`side-chat` does not run on {}", self.event));
        }
        self.check_moment()?;
        match handler {
            Handler::Command(command) => match shell_words::split(command) {
                Ok(words)
                    if words
                        .first()
                        .is_none_or(|program| program.trim().is_empty()) =>
                {
                    return Err("`command` is empty".into());
                }
                Ok(_) => {}
                Err(err) => return Err(format!("`command` does not split: {err}")),
            },
            Handler::Followup(text) | Handler::Skill(text) if text.trim().is_empty() => {
                return Err("`followup` and `skill` must not be empty".into());
            }
            Handler::SideChat(chat) => chat.validate()?,
            Handler::McpTool(call) if call.tool.trim().is_empty() => {
                return Err("`mcp-tool.tool` is empty".into());
            }
            Handler::Followup(_) | Handler::Skill(_) | Handler::McpTool(_) => {}
        }
        Ok(())
    }

    /// Checks when the entry runs and for how long, and nothing of its handler, for one that a
    /// plugin answers.
    ///
    /// # Errors
    ///
    /// Why it would never run, or never hold what it says it does.
    pub fn check_moment(&self) -> Result<(), String> {
        if !self.event.runs_from_the_file() {
            return Err(format!("{} is not run as a hook by this build", self.event));
        }
        if self.tool.is_some() && !self.event.has_tool() {
            return Err(format!("{} has no tool to narrow", self.event));
        }
        if self.source.is_some() && self.event != HookEvent::SessionStart {
            return Err(format!(
                "`source` narrows SessionStart only, not {}",
                self.event
            ));
        }
        if self.event.kind() == HookKind::Observer && self.on_failure == Some(OnFailure::Deny) {
            return Err(format!(
                "`on-failure = \"deny\"` has nothing to refuse on {}, which runs after the fact",
                self.event
            ));
        }
        if self.timeout == Some(0) {
            return Err("`timeout` must be at least 1 second".into());
        }
        Ok(())
    }
}

/// Where a started session came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StartSource {
    /// Created with nothing in it.
    New,
    /// A session that already was, whose agent started again.
    Resume,
    /// Created from another session.
    Fork,
}

impl StartSource {
    /// Whether a hook's `continue` starts a turn. A session that already was spends none.
    #[must_use]
    pub fn can_start_a_turn(self) -> bool {
        matches!(self, Self::New | Self::Fork)
    }
}

/// How much of the session a side chat is handed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum SideChatContext {
    /// A fork where the backend forks, else the tail.
    #[default]
    Fork,
    /// The transcript's tail.
    Tail,
    /// Nothing.
    None,
}

/// How much a side chat may do: a risk that holds on every agent, or one agent's own preset.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(from = "String", into = "String")]
#[non_exhaustive]
pub enum SideChatMode {
    /// Plans or reads.
    #[default]
    ReadOnly,
    /// Asks before acting.
    AskFirst,
    /// Edits without asking.
    Edit,
    /// Runs anything without asking.
    Full,
    /// A preset the agent names, such as one that may run tests.
    Preset(String),
}

impl From<String> for SideChatMode {
    fn from(word: String) -> Self {
        match word.as_str() {
            "read-only" => Self::ReadOnly,
            "ask-first" => Self::AskFirst,
            "edit" => Self::Edit,
            "full" => Self::Full,
            _ => Self::Preset(word),
        }
    }
}

impl From<SideChatMode> for String {
    fn from(mode: SideChatMode) -> Self {
        match mode {
            SideChatMode::ReadOnly => "read-only".into(),
            SideChatMode::AskFirst => "ask-first".into(),
            SideChatMode::Edit => "edit".into(),
            SideChatMode::Full => "full".into(),
            SideChatMode::Preset(id) => id,
        }
    }
}

/// A turn on another session, whose reply is the hook's answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct SideChat {
    /// The agent it runs on; the session's by default.
    pub agent: Option<String>,
    /// The model it runs on; the session's by default.
    pub model: Option<String>,
    /// What the side chat is asked.
    pub prompt: String,
    /// What it is handed of the session.
    #[serde(default)]
    pub context: SideChatContext,
    /// How much it may do: `read-only` (the default), `ask-first`, `edit`, `full`, or a
    /// preset id of the agent's.
    #[serde(default)]
    pub mode: SideChatMode,
}

impl SideChat {
    fn validate(&self) -> Result<(), String> {
        let blank = |text: &Option<String>| text.as_deref().is_some_and(|t| t.trim().is_empty());
        if self.prompt.trim().is_empty() {
            return Err("`side-chat.prompt` is empty".into());
        }
        if blank(&self.agent) || blank(&self.model) {
            return Err("`side-chat.agent` and `side-chat.model` are named or left out".into());
        }
        if matches!(&self.mode, SideChatMode::Preset(id) if id.trim().is_empty()) {
            return Err("`side-chat.mode` is empty".into());
        }
        Ok(())
    }
}

/// A tool whose result is the hook's answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct McpTool {
    /// The server, by the name of the `[tools.<name>]` entry that declares it.
    pub server: String,
    /// The tool, by the server's own name for it.
    pub tool: String,
}

/// Where a session's title came from, highest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TitleSource {
    /// A person gave it, or asked for it to be generated.
    Person,
    /// It was generated for an agent or a hook that asked.
    Generated,
    /// The agent volunteered it.
    Agent,
    /// The first line of the first prompt.
    Prompt,
}

/// The title of a session the daemon hosts, as a hook reads it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct TitleHeld {
    /// The session's title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Where the title came from, absent while it is the one minted with the session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title_source: Option<TitleSource>,
}

/// What every event of a session carries.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct HookEnvelope {
    /// The agent's id, as `config.toml` declares it.
    pub agent: String,
    /// The Uniji session the event is about.
    pub session_id: String,
    /// The agent's own id for the session, where it gave one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session_id: Option<String>,
    /// The session's directory, where it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// The session file: the daemon's JSON Lines record of the session, which a hook may read
    /// and must not write. Absent when the daemon keeps no files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transcript_path: Option<String>,
    /// The session's title.
    #[serde(flatten)]
    pub titled: TitleHeld,
}

/// What a `Stop` hook reads beside its `hook_event_name`: the envelope every event carries, and
/// the turn's own fields. A command is fed it on standard input, and a plugin receives it whole.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct StopInput {
    /// What every event carries.
    #[serde(flatten)]
    pub envelope: HookEnvelope,
    /// How the turn ended, as the agent reported it.
    pub stop_reason: String,
    /// Whether a hook's `continue` started the turn.
    pub continuation_active: bool,
    /// Whether an archive was armed for the turn's end, and fires once the hooks have run.
    pub armed: bool,
}

/// Who asked for an archive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ArchiveOrigin {
    /// A person, by a swipe or `/archive` in a client.
    Client,
    /// An agent archiving its own session with `archive_session`.
    Tool,
    /// An agent archiving another session with `archive_session({id})`.
    Agent,
}

/// What a `PreArchive` hook reads beside its `hook_event_name`: the envelope every event
/// carries, and the archive's own fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct PreArchiveInput {
    /// What every event carries.
    #[serde(flatten)]
    pub envelope: HookEnvelope,
    /// The worktree the daemon made for the session, which the archive may remove.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
    /// Who asked.
    pub origin: ArchiveOrigin,
    /// The session of the agent asking, for an archive of another session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<String>,
    /// What the asking agent said it checked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Whether a turn is running in the session.
    pub running: bool,
    /// How many background tasks the session has running.
    pub background_tasks: u32,
}

/// What became of an archived session's worktree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TreeRemoval {
    /// The tree is gone.
    Removed,
    /// The tree is still on disk.
    Kept,
    /// The daemon made no tree for the session.
    #[serde(rename = "none")]
    NoTree,
}

/// What a `PostArchive` hook reads beside its `hook_event_name`: the envelope every event
/// carries, and what became of the session's worktree. A command is fed it on standard input,
/// and a plugin receives it whole.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct PostArchiveInput {
    /// What every event carries.
    #[serde(flatten)]
    pub envelope: HookEnvelope,
    /// The worktree the daemon made for the session, on disk or not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
    /// What the archive did with it.
    pub removal: TreeRemoval,
    /// Why the tree was kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept_because: Option<String>,
}

/// What a `PostWorktreeCreate` hook reads beside its `hook_event_name`: the envelope, with no
/// session named, and the worktree the daemon made. A command is fed it on standard input.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct PostWorktreeCreateInput {
    /// The agent about to start, and the worktree as its `cwd`.
    #[serde(flatten)]
    pub envelope: crate::RaisedEnvelope,
    /// The worktree's directory.
    pub path: String,
    /// The branch it has checked out, absent on a detached `HEAD`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// The repository's main checkout.
    pub main_checkout: String,
    /// Whether a session that already was got its removed tree back.
    pub recreated: bool,
}

/// What a `SessionTitle` hook reads beside its `hook_event_name`: the envelope every event
/// carries, and the title it may replace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct SessionTitleInput {
    /// What every event carries.
    #[serde(flatten)]
    pub envelope: HookEnvelope,
    /// The title the session has now, as `title` says.
    pub current_title: String,
}
