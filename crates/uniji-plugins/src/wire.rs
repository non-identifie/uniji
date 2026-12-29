//! The plugin surface's messages: what a plugin's process asks of the daemon, and what the daemon
//! delivers to it. A process speaks the protocol's `trusted` profile, a privileged consumer
//! rather than a second protocol.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use uniji_protocol::{
    RpcError,
    event::{Event, ExtensionEvent},
    session::{SessionId, SessionInfo},
};

/// The plugin surface's request methods.
pub mod method {
    /// Read the plugin command registry. A **client** method, deliberately: a
    /// composer has to be able to surface commands without being a plugin.
    pub const LIST_COMMANDS: &str = "list_commands";
    /// Run a registered command. Also a client method, for the same reason.
    pub const INVOKE_COMMAND: &str = "invoke_command";

    /// Replace the events the connection is told of. A contribution method, served only to a
    /// connection that declared [`uniji_protocol::daemon::Profile::Trusted`].
    pub const SUBSCRIBE_HOOKS: &str = "subscribe_hooks";
    /// Replace the connection's whole command set.
    pub const REGISTER_COMMANDS: &str = "register_commands";

    /// Replace every event the connection answers.
    pub const REGISTER_HOOKS: &str = "register_hooks";

    /// File a session under *Needs you*, as its agent's own `request_attention` does.
    pub const REQUEST_ATTENTION: &str = "request_attention";

    /// Replace every item the connection publishes, whichever session each is for.
    pub const PUBLISH_ITEMS: &str = "publish_items";
    /// Use a control of an item. A client method, as [`INVOKE_COMMAND`] is.
    pub const INVOKE_CONTROL: &str = "invoke_control";
    /// Asked **by the daemon** of the plugin that published the control a client used.
    pub const CONTROL_INVOKED: &str = "control_invoked";

    /// Asked **by the daemon** of a plugin that registered for the event: the event a command
    /// is fed, whose result is the object a command prints. A subscriber is sent the
    /// notification of the same name, so a connection that does both gets both.
    pub const HOOK_EVENT: &str = "hook_event";

    /// Install and enable the companion a server pushes through. Served where
    /// [`super::PUSH_INSTALL_KEY`] is declared, which the daemon never does.
    pub const PUSH_INSTALL: &str = "_sh.uniji/push/install";
}

/// Under `capabilities._meta`: the server installs its push companion on request.
pub const PUSH_INSTALL_KEY: &str = "sh.uniji/pushInstall";

/// What [`PUSH_INSTALL_KEY`] holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PushInstallCapability {
    /// Where the companion is installed from, which a client names before asking.
    pub source: String,
}

/// [`method::REQUEST_ATTENTION`]'s params.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RequestAttentionRequest {
    /// The session a person is asked to look at.
    pub session_id: SessionId,
    /// What the person is asked to do, in one line.
    pub reason: String,
}

/// The answer to [`method::REQUEST_ATTENTION`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RequestAttentionResponse {}

/// The key of a session's row, beside `sh.uniji/session`, that holds its items.
pub const ITEMS_KEY: &str = "sh.uniji/items";

/// [`method::PUBLISH_ITEMS`]'s params: everything the connection publishes, in place of what it
/// published before.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PublishItemsRequest {
    /// The plugin's own name for itself, which a client sends back to use a control.
    pub plugin: String,
    /// Its items, in the order each session's row holds them.
    #[serde(default)]
    pub items: Vec<PublishedItem>,
}

/// The answer to [`method::PUBLISH_ITEMS`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PublishItemsResponse {
    /// The sessions named that this daemon does not hold, whose items no client sees.
    pub unknown_sessions: Vec<SessionId>,
}

/// An item and the session it is for.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PublishedItem {
    /// The session that works on it.
    pub session_id: SessionId,
    /// What it works on.
    #[serde(flatten)]
    pub item: Item,
}

/// One thing a session works on outside Uniji.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Item {
    /// The plugin's own name for the item, unique among those it publishes for the session.
    pub id: String,
    /// What sort of thing it is, which picks the glyph.
    pub kind: ItemKind,
    /// What such a thing is called, as a person reads it.
    pub name: String,
    /// Which one it is.
    pub label: String,
    /// Where it opens.
    pub url: String,
    /// Where it stands.
    pub state: ItemState,
    /// More about it, in the order it is shown.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub facts: Vec<ItemFact>,
    /// When it was read, in Unix epoch milliseconds.
    pub read_at: u64,
    /// How long after `read_at` the reading is good for, in milliseconds.
    pub holds_for: u64,
    /// What a person may do about it, in the order it is shown.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub controls: Vec<ItemControl>,
}

/// What sort of thing an item is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ItemKind {
    /// A change proposed to a repository.
    ChangeRequest,
    /// Something to be done.
    Task,
    /// A kind this build does not know, kept as received. Drawn with a plain glyph.
    #[serde(untagged)]
    Other(String),
}

/// Where an item stands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ItemState {
    /// The state in words, shown and read aloud.
    pub word: String,
    /// The state's shape.
    pub mark: ItemMark,
    /// How much it asks of a person, which picks the item that speaks for the session.
    pub urgency: ItemUrgency,
    /// When the state last changed, in Unix epoch milliseconds: the latest wins between two
    /// items as urgent.
    pub changed_at: u64,
}

/// The shape a state is drawn in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ItemMark {
    /// It conflicts with something else.
    Conflict,
    /// Something about it failed.
    Failed,
    /// Changes to it are asked for.
    Changes,
    /// Something about it is running.
    Running,
    /// It is not ready to be looked at.
    Draft,
    /// It is ready to go ahead.
    Ready,
    /// It went in.
    Merged,
    /// It was closed.
    Closed,
    /// No shape: the kind's glyph alone.
    #[serde(rename = "none")]
    Unmarked,
    /// A mark this build does not know, kept as received. Read by the state's `word`.
    #[serde(untagged)]
    Other(String),
}

/// How much an item asks of a person, most first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ItemUrgency {
    /// It is stuck until somebody acts.
    Blocked,
    /// It is under way.
    Active,
    /// It waits to be taken further.
    Ready,
    /// Nothing is left to do.
    Done,
    /// An urgency this build does not know, kept as received. It ranks last.
    #[serde(untagged)]
    Other(String),
}

/// A label and its value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ItemFact {
    /// What the value is of.
    pub label: String,
    /// The value.
    pub value: String,
}

/// Something a person may do about an item.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ItemControl {
    /// The plugin's own name for the control, unique in the item.
    pub id: String,
    /// How it is used.
    #[serde(rename = "type")]
    pub control_type: ControlType,
    /// What it says.
    pub label: String,
    /// The heading it goes under. Neighbours with the same one share it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// What it is set to: a boolean for a `switch`, absent for a `button`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<serde_json::Value>,
}

/// How a control is used.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ControlType {
    /// On or off.
    Switch,
    /// Pressed.
    Button,
    /// A type this build does not know, kept as received. A client draws nothing for it.
    #[serde(untagged)]
    Other(String),
}

/// What [`ITEMS_KEY`] holds on a session's row.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SessionItems {
    /// The session's items, by plugin name and then in the order each plugin gave.
    pub items: Vec<SessionItem>,
}

/// An item as a session's row holds it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SessionItem {
    /// The plugin that published it.
    pub plugin: String,
    /// The item, as published.
    #[serde(flatten)]
    pub item: Item,
}

/// [`method::INVOKE_CONTROL`]'s params: the control as the row held it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct InvokeControlRequest {
    /// The session whose row held the item.
    pub session_id: SessionId,
    /// The item's `plugin`.
    pub plugin: String,
    /// The item's `id`.
    pub item: String,
    /// The control's `id`.
    pub control: String,
    /// What to set it to: a boolean for a `switch`, absent for a `button`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<serde_json::Value>,
}

/// The answer to [`method::INVOKE_CONTROL`], once the plugin took it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct InvokeControlResponse {}

/// [`method::CONTROL_INVOKED`]'s params. An error in answer refuses, its `message` the sentence
/// the person reads.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ControlInvokedRequest {
    /// The session the item was published for.
    pub session_id: SessionId,
    /// The item's `id`.
    pub item: String,
    /// The control's `id`.
    pub control: String,
    /// What to set it to: a boolean for a `switch`, absent for a `button`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<serde_json::Value>,
}

/// The answer to [`method::CONTROL_INVOKED`]. The daemon reads nothing of it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ControlInvokedResponse {}

/// [`method::PUSH_INSTALL`]'s params.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PushInstallRequest {}

/// What a successful [`method::PUSH_INSTALL`] answers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PushInstallResponse {
    /// The installed companion's version, as `sh.uniji/push` now declares it.
    pub version: String,
}

/// The plugin surface's notification names.
pub mod notification {
    /// The command registry changed — a plugin registered, re-registered, or
    /// went away. Broadcast as an [`Event::Extension`](uniji_protocol::event::Event::Extension)
    /// on no topic, so it reaches every promoted connection: a client learns about
    /// a new command without reconnecting.
    pub const COMMANDS_CHANGED: &str = "commands_changed";

    /// One delivered lifecycle hook, carrying a [`super::HookEventNotification`].
    ///
    /// Deliberately *not* an [`Event`](uniji_protocol::event::Event): an `Event` is broadcast to
    /// every promoted connection, while a hook goes only to the plugins that
    /// subscribed to that member of the vocabulary. Routing is the difference,
    /// so the type is too.
    pub const HOOK_EVENT: &str = "hook_event";

    /// One invocation, delivered to the plugin that owns the command. Not an
    /// [`Event`](uniji_protocol::event::Event) for the same reason a hook is not: it is routed to one
    /// connection, not broadcast.
    pub const COMMAND_INVOKED: &str = "command_invoked";
}

pub use uniji_config::HookEvent;
use uniji_config::{Hook, OnFailure, StartSource, ToolFilter};

/// Why a session stopped being live.
///
/// A plugin branches on it. A reason this build does not know is `Other`, with the string kept.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SessionCloseReason {
    /// The adapter process behind the session exited under it. The Uniji session
    /// survives in the session list — it has a transcript and an identity — but the
    /// ACP session it was bound to is gone.
    AdapterExited,
    /// A client called `close` on it. The same end state as
    /// [`Self::AdapterExited`] — unbound, still in the session list — reached
    /// deliberately rather than by something going wrong, which is the whole
    /// distinction a plugin branching on this reason is branching on. A session
    /// closed this way is **not** flagged errored.
    ClientRequested,
    /// A reason this build does not know, kept as received. Read as a session
    /// that closed for an unknown reason.
    #[serde(untagged)]
    Other(String),
}

/// One delivered hook. Internally tagged on `hook_event_name`, so each member carries
/// exactly its own payload: a flat struct of optional fields would put three
/// nulls on the wire for every `DaemonStart`, and leave a plugin unable to
/// tell "absent because this event has no session" from "absent because the
/// daemon forgot".
// docs/plugin-protocol.md § `hook_event`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "hook_event_name", rename_all_fields = "snake_case")]
#[non_exhaustive]
pub enum HookEventNotification {
    /// The daemon finished starting.
    DaemonStart {
        /// The version agreed with *this* plugin, not the daemon's own — it is
        /// the one that governs what the daemon will send it.
        protocol_version: String,
    },
    /// A session started. The payload is the one a `SessionStart` command reads.
    SessionStart(Box<uniji_config::SessionStartInput<SessionInfo>>),
    /// A session stopped being live.
    SessionEnd {
        /// The session that closed.
        session_id: SessionId,
        /// Why it closed.
        reason: SessionCloseReason,
    },
    /// A turn ended. The payload is the one a `Stop` command reads.
    Stop(Box<uniji_config::StopInput>),
    /// A session was archived. The payload is the one a `PostArchive` command reads.
    PostArchive(Box<uniji_config::PostArchiveInput>),
}

impl HookEventNotification {
    /// Which subscription this delivery is routed by.
    #[must_use]
    pub(crate) fn event(&self) -> HookEvent {
        match self {
            Self::DaemonStart { .. } => HookEvent::DaemonStart,
            Self::SessionStart(_) => HookEvent::SessionStart,
            Self::SessionEnd { .. } => HookEvent::SessionEnd,
            Self::Stop(_) => HookEvent::Stop,
            Self::PostArchive(_) => HookEvent::PostArchive,
        }
    }
}

/// `subscribe_hooks` — the first contribution verb, and the reason the `trusted`
/// profile is a gate rather than a label. Replaces the connection's whole
/// subscription set rather than adding to it, so a plugin's state after the call
/// is what it just sent, not what it sent plus whatever it forgot.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SubscribeHooksRequest {
    #[serde(default)]
    pub(crate) events: Vec<HookEvent>,
}

/// Echoes the subscription back, deduplicated and ordered, so a plugin can see
/// what the daemon actually recorded rather than assume.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SubscribeHooksResponse {
    /// The subscription as recorded.
    pub events: Vec<HookEvent>,
}

/// `register_hooks` — a plugin answers events, as a `[[hooks]]` command does. Replaces every
/// event the connection answered.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RegisterHooksRequest {
    /// The plugin's own name for itself, which a failure is told under.
    pub plugin: String,
    /// The events it answers, in the order it is asked.
    pub hooks: Vec<AnsweredHook>,
}

/// One event a plugin answers. Its members are those of a `[[hooks]]` entry, in `snake_case`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AnsweredHook {
    /// The event, any but `DaemonStart` and `SessionEnd`, which wait on no answer.
    pub event: HookEvent,
    /// Narrows a tool event to one kind of call. Refused on an event that has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<ToolFilter>,
    /// Narrows `SessionStart` to one source. Refused on any other event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<StartSource>,
    /// Seconds before the request is withdrawn and the hook fails. Defaults to 30, or 300 for
    /// an observer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u64>,
    /// What a failure reads as, overriding the event's default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_failure: Option<OnFailure>,
}

impl AnsweredHook {
    pub(crate) fn resolved(hook: &Hook) -> Self {
        Self {
            event: hook.event,
            tool: hook.tool.clone(),
            source: hook.source,
            timeout: Some(hook.timeout_seconds()),
            on_failure: Some(hook.failure()),
        }
    }
}

impl From<AnsweredHook> for Hook {
    fn from(hook: AnsweredHook) -> Self {
        Self {
            event: hook.event,
            tool: hook.tool,
            source: hook.source,
            command: None,
            followup: None,
            skill: None,
            side_chat: None,
            mcp_tool: None,
            timeout: hook.timeout,
            on_failure: hook.on_failure,
        }
    }
}

/// Echoes the registration back with each default filled in.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RegisterHooksResponse {
    /// The registration as recorded.
    pub hooks: Vec<AnsweredHook>,
}

/// One event asked of a plugin that answers it: the object a `[[hooks]]` command is fed, in the
/// hooks' own `snake_case`.
// docs/plugin-protocol.md § What each event reads and takes
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "hook_event_name")]
#[non_exhaustive]
pub enum HookEventRequest {
    /// A session started.
    SessionStart(Box<uniji_config::SessionStartInput<SessionInfo>>),
    /// A prompt is about to reach the agent.
    UserPromptSubmit(Box<uniji_config::PromptInput>),
    /// A turn ended.
    Stop(Box<uniji_config::StopInput>),
    /// A session is about to be archived.
    PreArchive(Box<uniji_config::PreArchiveInput>),
    /// A session was archived.
    PostArchive(Box<uniji_config::PostArchiveInput>),
    /// The daemon made a session's worktree.
    PostWorktreeCreate(Box<uniji_config::PostWorktreeCreateInput>),
    /// A tool is about to run.
    PreToolUse(Box<uniji_config::ToolCall>),
    /// A tool ran.
    PostToolUse(Box<uniji_config::ToolCallEnded>),
    /// A session's title was asked for.
    SessionTitle(Box<uniji_config::SessionTitleInput>),
}

/// What a plugin answers an event with. `null` is no opinion, as an empty object is.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(transparent)]
pub struct HookEventResponse(pub Option<HookEventAnswer>);

/// The object a `[[hooks]]` command prints.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct HookEventAnswer {
    /// What becomes of the action; the event says which it reads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision: Option<HookEventDecision>,
    /// Why, or the text a `continue` sends the agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// What replaces a tool's input, or a prompt's text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_input: Option<serde_json::Value>,
    /// Text for the agent's model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub additional_context: Option<String>,
    /// The title, for `SessionTitle`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

/// A decision a plugin gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum HookEventDecision {
    /// The action goes ahead.
    Allow,
    /// The action is refused.
    Deny,
    /// The person decides.
    Ask,
    /// The session's agent is sent the `reason`.
    Continue,
}

/// Separates a plugin's name from its command in a qualified command name
/// (`recap:summarize`). The same character session ids are built from, and
/// unavailable inside either half for the same reason: without that, `a:b`
/// registering `c` and `a` registering `b:c` would name one command.
pub(crate) const COMMAND_SEPARATOR: char = uniji_config::ADAPTER_ID_SEPARATOR;

/// A contribution method was called on a connection that initialized as
/// `client`. Its own code rather than `METHOD_NOT_FOUND`: the method exists.
pub const PLUGIN_PROFILE_REQUIRED: i64 = -31005;
/// No plugin offers the invoked command. Its own code rather than
/// `METHOD_NOT_FOUND`, which would send a client looking for a protocol mismatch
/// instead of a plugin that had gone away.
pub const UNKNOWN_COMMAND: i64 = -31006;
/// The invoked name is claimed by more than one plugin; the qualified names it
/// could have meant are in `data.candidates`.
pub const AMBIGUOUS_COMMAND: i64 = -31007;

/// No plugin offers the control: its item or its plugin is gone, and nothing was asked.
pub const UNKNOWN_CONTROL: i64 = -31021;
/// The plugin refused, and the message is its own sentence, for the person.
pub const CONTROL_REFUSED: i64 = -31022;
/// The plugin was asked and gave no answer, so what was asked may have been done.
pub const CONTROL_UNANSWERED: i64 = -31023;

pub(crate) fn plugin_profile_required(method: &str) -> RpcError {
    RpcError::new(
        PLUGIN_PROFILE_REQUIRED,
        format!("{method} is a contribution verb; this connection handshook as `client`"),
    )
}

pub(crate) fn unknown_command(name: &str) -> RpcError {
    RpcError::new(
        UNKNOWN_COMMAND,
        format!("no plugin offers the command {name:?}"),
    )
}

pub(crate) fn ambiguous_command(name: &str, candidates: &[String]) -> RpcError {
    RpcError::new(
        AMBIGUOUS_COMMAND,
        format!(
            "{name:?} is claimed by more than one plugin; invoke one of {}",
            candidates.join(", ")
        ),
    )
    .with_data(serde_json::json!({ "candidates": candidates }))
}

pub(crate) fn unknown_control() -> RpcError {
    RpcError::new(UNKNOWN_CONTROL, "no plugin offers this control any more")
}

pub(crate) fn control_refused(sentence: &str) -> RpcError {
    RpcError::new(CONTROL_REFUSED, sentence)
}

pub(crate) fn control_unanswered() -> RpcError {
    RpcError::new(
        CONTROL_UNANSWERED,
        "the plugin gave no answer, and may have done what was asked",
    )
}

/// One command a plugin contributes: what a composer needs to offer it, and no more.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub(crate) struct CommandSpec {
    pub(crate) name: String,
    /// One line, shown beside the name wherever a client lists commands.
    #[serde(default)]
    pub(crate) description: String,
}

/// One command as the *registry* serves it, which is not quite as the plugin
/// declared it — see [`invoke_as`](Self::invoke_as).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RegisteredCommand {
    /// Which plugin contributed it.
    pub plugin: String,
    /// The name the plugin registered.
    pub command: String,
    /// **What a client offers, and sends back to `invoke_command`.**
    ///
    /// The bare `command` while exactly one plugin claims that name, and the
    /// qualified `plugin:command` once more than one does. Resolved by the
    /// daemon rather than by each client, so the collision rule is applied once
    /// and every client agrees about which name means what.
    pub invoke_as: String,
    /// What the plugin says the command does.
    pub description: String,
}

/// `register_commands` — the second contribution verb. Replaces the
/// connection's whole command set rather than adding to it, for the reason
/// [`SubscribeHooksRequest`] does: a plugin's state after the call is what it
/// just sent.
///
/// `plugin` is **self-declared and unverified**: a process connects back over the
/// ordinary socket, and the person approved it to run with full protocol access.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RegisterCommandsRequest {
    pub(crate) plugin: String,
    #[serde(default)]
    pub(crate) commands: Vec<CommandSpec>,
}

/// Echoes back what the daemon recorded *for this plugin*, resolved names and
/// all — so a plugin whose bare name was taken by a collision can see that it
/// is now offered qualified rather than assume it kept the short form.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RegisterCommandsResponse {
    /// The plugin's commands as the registry now offers them.
    pub commands: Vec<RegisteredCommand>,
}

/// `list_commands` — the whole registry, for any client. A **client** verb, not
/// a plugin one: the reach rule is that plugin output renders on every client,
/// and a composer that could only learn about commands by being a plugin would
/// be exactly the local-only surface the rule exists to prevent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ListCommandsResponse {
    /// Every registered command, ordered by plugin and then command.
    pub commands: Vec<RegisteredCommand>,
}

/// The registry after a change, pushed to every promoted connection.
///
/// A full snapshot rather than a delta: the registry is small, and a client that
/// missed one delta would be wrong about the command list until it reconnected
/// — which is the failure the live push exists to remove.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CommandsChangedNotification {
    /// Every registered command after the change.
    pub commands: Vec<RegisteredCommand>,
}

impl CommandsChangedNotification {
    /// The broadcast this snapshot goes out as. It names no session, so it is on
    /// no topic: the registry is a daemon-wide fact, in nobody's resume coordinates.
    ///
    /// # Errors
    ///
    /// An error when the snapshot cannot be encoded as JSON.
    pub fn into_event(self) -> Result<Event, serde_json::Error> {
        Ok(Event::Extension(ExtensionEvent {
            method: notification::COMMANDS_CHANGED,
            session_id: None,
            params: serde_json::to_value(self)?,
        }))
    }
}

/// `invoke_command` — a client asking for a registered verb to run. `name` is
/// the [`invoke_as`](RegisteredCommand::invoke_as) the registry served.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct InvokeCommandRequest {
    pub(crate) name: String,
    /// The session the composer was in, when it was in one. A command that acts
    /// on "the current session" has no other way to learn which that is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) session_id: Option<SessionId>,
    /// Everything the user typed after the command name, unparsed. Splitting it
    /// is the plugin's business — the daemon has no idea what any command's
    /// arguments mean.
    #[serde(default)]
    pub(crate) args: String,
}

/// `invoke_command` acknowledges that the invocation reached the owning plugin,
/// not that the plugin did anything with it: a command's effect arrives through
/// the ordinary session verbs the plugin calls back, on their own timing. Empty,
/// so it can gain members.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct InvokeCommandResponse {}

/// One invocation delivered to the plugin that owns the command.
///
/// Routed to that one connection rather than broadcast, like a hook and unlike
/// an [`Event`] — a command belongs to the plugin that registered it.
/// `command` is the **bare** name the plugin registered, never the qualified
/// form: a plugin should not have to strip its own name back off, nor behave
/// differently because some other plugin happens to have collided with it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CommandInvokedNotification {
    /// The bare name the plugin registered.
    pub command: String,
    /// The session the composer was in, when it was in one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    /// Everything the user typed after the command name, unparsed.
    #[serde(default)]
    pub args: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use uniji_protocol::session::SessionInfoMeta;

    #[test]
    fn the_plugin_codes_lie_outside_acps_reserved_ranges() {
        for code in [
            PLUGIN_PROFILE_REQUIRED,
            UNKNOWN_COMMAND,
            AMBIGUOUS_COMMAND,
            UNKNOWN_CONTROL,
            CONTROL_REFUSED,
            CONTROL_UNANSWERED,
        ] {
            assert!(
                !(-32768..=-32000).contains(&code) && !(-32899..=-32800).contains(&code),
                "{code}"
            );
        }
    }

    #[test]
    fn hook_names_are_claude_codes_on_the_wire() {
        for event in HookEvent::ALL {
            let value = serde_json::to_value(event).expect("serializes");
            assert_eq!(value, json!(event.as_str()));
            assert!(
                event.as_str().starts_with(char::is_uppercase) && !event.as_str().contains('.'),
                "the hook vocabulary is Claude Code's PascalCase, unlike the notification methods"
            );
        }
    }

    fn turn_payload() -> uniji_config::StopInput {
        uniji_config::StopInput {
            envelope: uniji_config::HookEnvelope {
                agent: "claude".to_string(),
                session_id: "abc".to_string(),
                ..Default::default()
            },
            stop_reason: "end_turn".to_string(),
            continuation_active: false,
            armed: true,
        }
    }

    /// The tag is the routing key, and every member has to carry only its own
    /// payload — that is what the internally-tagged shape buys.
    #[test]
    fn a_hook_delivery_is_tagged_by_its_event_and_carries_only_its_own_payload() {
        let params = HookEventNotification::Stop(Box::new(turn_payload()));
        assert_eq!(
            serde_json::to_value(&params).expect("serializes"),
            json!({
                "hook_event_name": "Stop",
                "agent": "claude",
                "session_id": "abc",
                "stop_reason": "end_turn",
                "continuation_active": false,
                "armed": true,
            })
        );
        assert_eq!(params.event(), HookEvent::Stop);

        let started = HookEventNotification::DaemonStart {
            protocol_version: "1.2.0".to_string(),
        };
        assert_eq!(
            serde_json::to_value(&started).expect("serializes"),
            json!({"hook_event_name": "DaemonStart", "protocol_version": "1.2.0"}),
            "an event with no session must not carry a null one"
        );

        let closed = HookEventNotification::SessionEnd {
            session_id: "abc".to_string(),
            reason: SessionCloseReason::AdapterExited,
        };
        assert_eq!(
            serde_json::to_value(&closed).expect("serializes"),
            json!({"hook_event_name": "SessionEnd", "session_id": "abc", "reason": "adapter_exited"})
        );

        // The second reason is wire surface exactly as the first is: a plugin
        // branches on the string, so the rename is asserted rather than
        // inferred from the variant's name.
        let requested = HookEventNotification::SessionEnd {
            session_id: "abc".to_string(),
            reason: SessionCloseReason::ClientRequested,
        };
        assert_eq!(
            serde_json::to_value(&requested).expect("serializes"),
            json!({"hook_event_name": "SessionEnd", "session_id": "abc", "reason": "client_requested"})
        );
    }

    #[test]
    fn a_hook_delivery_round_trips() {
        for params in [
            HookEventNotification::DaemonStart {
                protocol_version: "1.2.0".to_string(),
            },
            HookEventNotification::SessionStart(Box::new(uniji_config::SessionStartInput {
                envelope: uniji_config::RaisedEnvelope {
                    agent: "claude".to_string(),
                    session_id: Some("abc".to_string()),
                    ..uniji_config::RaisedEnvelope::default()
                },
                source: uniji_config::StartSource::Resume,
                session: Some(SessionInfo {
                    id: "abc".to_string(),
                    title: "Session 1".to_string(),
                    cwd: Some(std::path::PathBuf::from("/tmp/work")),
                    updated_at: None,
                    additional_directories: Vec::new(),
                    archived: None,
                    uniji: SessionInfoMeta {
                        adapter: "claude".to_string(),
                        created_at: 3,
                        state: Some(uniji_protocol::session::SessionState::Idle),
                        last_error: None,
                        headline: None,
                        capabilities: uniji_protocol::session::SessionInfoCapabilities::default(),
                        prompt_capabilities: Box::default(),
                        archived_at: None,
                        usage: None,
                        account: None,
                        settings: None,
                        checkout: None,
                        last_prompt_at: None,
                        turn_started_at: None,
                        agent_session_id: None,
                        background: None,
                        background_paused: None,
                        unread_since: None,
                        mark: uniji_protocol::session::SessionMark::Unmarked,
                        needs_user: None,
                        attention: None,
                        pending_archive: None,
                        unattended: false,
                        parent: None,
                        origin: None,
                        subagent: false,
                    },
                    extensions: serde_json::Map::new(),
                }),
            })),
            HookEventNotification::SessionEnd {
                session_id: "abc".to_string(),
                reason: SessionCloseReason::AdapterExited,
            },
            HookEventNotification::Stop(Box::new(turn_payload())),
            HookEventNotification::PostArchive(Box::new(uniji_config::PostArchiveInput {
                envelope: turn_payload().envelope,
                worktree: Some("/tmp/tree".to_string()),
                removal: uniji_config::TreeRemoval::Kept,
                kept_because: Some("a process works in it".to_string()),
            })),
        ] {
            let encoded = serde_json::to_value(&params).expect("serializes");
            let decoded: HookEventNotification = serde_json::from_value(encoded).expect("decodes");
            assert_eq!(decoded, params);
        }
    }

    #[test]
    fn an_unheard_of_close_reason_keeps_the_hook_and_round_trips_unchanged() {
        let wire =
            json!({"hook_event_name": "SessionEnd", "session_id": "abc", "reason": "evicted"});
        let decoded: HookEventNotification =
            serde_json::from_value(wire.clone()).expect("an unknown reason must not fail the hook");
        assert_eq!(
            decoded,
            HookEventNotification::SessionEnd {
                session_id: "abc".to_string(),
                reason: SessionCloseReason::Other("evicted".to_string()),
            }
        );
        assert_eq!(serde_json::to_value(&decoded).expect("serializes"), wire);
    }

    /// Every event of `ALL` round-trips through its name, and their count is pinned.
    #[test]
    fn every_hook_event_round_trips_through_its_name() {
        for event in HookEvent::ALL {
            let decoded: HookEvent =
                serde_json::from_value(json!(event.as_str())).expect("decodes");
            assert_eq!(decoded, event);
        }
        assert_eq!(HookEvent::ALL.len(), 11, "the daemon runs eleven");
    }

    #[test]
    fn subscribe_hooks_params_decode_from_an_empty_object() {
        let params: SubscribeHooksRequest =
            serde_json::from_value(json!({})).expect("an empty subscription is legal");
        assert_eq!(params.events, [] as [HookEvent; 0]);
    }

    #[test]
    fn a_registered_command_carries_the_name_a_client_should_offer() {
        let value = serde_json::to_value(RegisteredCommand {
            plugin: "recap".to_string(),
            command: "summarize".to_string(),
            invoke_as: "recap:summarize".to_string(),
            description: "recap the session".to_string(),
        })
        .expect("serializes");

        assert_eq!(
            value,
            json!({
                "plugin": "recap",
                "command": "summarize",
                "invoke_as": "recap:summarize",
                "description": "recap the session",
            })
        );
    }

    /// A description is what a composer renders beside the name; a plugin that
    /// omits it registers a command with none, not a manifest that fails.
    #[test]
    fn a_command_spec_decodes_without_a_description() {
        let spec: CommandSpec =
            serde_json::from_value(json!({"name": "summarize"})).expect("a bare name is legal");
        assert_eq!(spec.name, "summarize");
        assert_eq!(spec.description, "");

        let params: RegisterCommandsRequest = serde_json::from_value(json!({"plugin": "recap"}))
            .expect("registering nothing is legal — it withdraws everything");
        assert_eq!(params.commands, [] as [CommandSpec; 0]);
    }

    /// `session_id` is absent, never null, when a composer had no session open
    /// — the distinction [`HookEventNotification`] is internally tagged for.
    #[test]
    fn an_invocation_without_a_session_carries_no_session_key() {
        let params = InvokeCommandRequest {
            name: "summarize".to_string(),
            session_id: None,
            args: String::new(),
        };
        assert_eq!(
            serde_json::to_value(&params).expect("serializes"),
            json!({"name": "summarize", "args": ""})
        );

        let delivered = CommandInvokedNotification {
            command: "summarize".to_string(),
            session_id: Some("stub:1".to_string()),
            args: "last 3 turns".to_string(),
        };
        assert_eq!(
            serde_json::to_value(&delivered).expect("serializes"),
            json!({"command": "summarize", "session_id": "stub:1", "args": "last 3 turns"})
        );
    }

    #[test]
    fn an_invocation_decodes_from_a_name_alone() {
        let params: InvokeCommandRequest =
            serde_json::from_value(json!({"name": "summarize"})).expect("decodes");
        assert_eq!(params.session_id, None);
        assert_eq!(params.args, "");
    }

    /// The qualified form is built from the separator session ids already use,
    /// so a name carrying it is refused rather than making the two halves
    /// unrecoverable.
    #[test]
    fn the_command_separator_is_the_one_session_ids_are_built_from() {
        assert_eq!(COMMAND_SEPARATOR, ':');
    }

    #[test]
    fn the_close_reason_keeps_its_spelling() {
        assert_eq!(
            serde_json::to_value(SessionCloseReason::AdapterExited).expect("serializes"),
            json!("adapter_exited")
        );
    }

    #[test]
    fn a_registry_snapshot_goes_out_on_no_topic_under_commands_changed() {
        let event = CommandsChangedNotification::default()
            .into_event()
            .expect("serializes");
        assert_eq!(event.method(), notification::COMMANDS_CHANGED);
        assert_eq!(event.topic(), None);
        assert_eq!(event.params().expect("serializes"), json!({"commands": []}));
    }
}
