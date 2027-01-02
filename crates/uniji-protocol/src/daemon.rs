//! What the daemon serves beyond the protocol: the methods its own session tools call, the
//! `trusted` profile they connect as, `_sh.uniji/shutdown`, `_sh.uniji/agents/reload` and
//! `_sh.uniji/hook/run`.

use crate::envelope::{RpcError, error_code};
use crate::initialize::{Implementation, InitializeRequest, InitializeRequestExt as _};
use crate::meta;
use crate::method as protocol;
use crate::session::{NewSessionRequest, SessionId, SessionInfo};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// The method names only the daemon serves.
pub mod method {
    /// Stop the daemon once the answer is written.
    pub const SHUTDOWN: &str = "_sh.uniji/shutdown";
    /// Reread the agents from the configuration the daemon was started with.
    pub const RELOAD_AGENTS: &str = "_sh.uniji/agents/reload";
    /// List the servers running on the daemon's machine that its configuration does not
    /// declare.
    pub const DISCOVER_SERVERS: &str = "_sh.uniji/server/discover";
    /// Run the hooks the configuration declares for an event an agent's own hook raised.
    pub const RUN_HOOKS: &str = "_sh.uniji/hook/run";
    /// Archive the session a token is bound to once its turn ends. The token is the authority.
    pub const SELF_ARCHIVE: &str = "_sh.uniji/self/archive";
    /// Say a person is what the session bound to a token waits on.
    pub const SELF_NEEDS_USER: &str = "_sh.uniji/self/needs_user";
    /// Set a person's title on the session a token is bound to, replacing any.
    pub const SELF_SET_TITLE: &str = "_sh.uniji/self/set_title";
    /// Fork the session a token is bound to.
    pub const SELF_FORK: &str = "_sh.uniji/self/fork";
    /// Start a session from the session a token is bound to, recording the caller as its
    /// parent.
    pub const SELF_START: &str = "_sh.uniji/self/start";
    /// List the sessions the daemon holds, under the authority of a token.
    pub const SELF_LIST: &str = "_sh.uniji/self/list";
    /// Close a session, under the authority of a token.
    pub const SELF_CLOSE: &str = "_sh.uniji/self/close";
    /// Send a message to another session, under the authority of a token.
    pub const SELF_SEND: &str = "_sh.uniji/self/send";
    /// Attach a file to the turn of the session a token is bound to.
    pub const SELF_ATTACH: &str = "_sh.uniji/self/attach";
    /// Ask the person on the calling session's card for a mode a start scheduled for later
    /// names, when it asks less than the caller's.
    pub const SELF_ASK_MODE: &str = "_sh.uniji/self/ask_mode";
    /// Change a session's options, under the authority of a token.
    pub const SELF_CONFIGURE: &str = "_sh.uniji/self/configure";
}

/// The capabilities, under `capabilities._meta`, that announce [`method`].
pub mod key {
    /// The daemon serves [`super::method::SHUTDOWN`].
    pub const SHUTDOWN: &str = "sh.uniji/shutdown";
    /// The daemon serves [`super::method::RELOAD_AGENTS`].
    pub const RELOAD_AGENTS: &str = "sh.uniji/reloadAgents";
    /// The daemon serves [`super::method::DISCOVER_SERVERS`].
    pub const DISCOVER_SERVERS: &str = "sh.uniji/discoverServers";
    /// The daemon serves [`super::method::RUN_HOOKS`].
    pub const RUN_HOOKS: &str = "sh.uniji/runHooks";
    /// The daemon serves the `_sh.uniji/self/*` methods.
    pub const SESSION_TOOLS: &str = "sh.uniji/sessionTools";
}

/// The member of `initialize`'s `sh.uniji/initialize` naming the [`Profile`].
pub const PROFILE_MEMBER: &str = "profile";

/// What a connection says it is: which methods it is served, which notifications reach it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Profile {
    /// A program a person uses, or any ACP client.
    Client,
    /// The connection the daemon's own tools, plugins and `uniji hook` use. The hub links it to no
    /// relayed server.
    Trusted,
}

impl Profile {
    /// The profile `initialize` declares. Read as a member on its own, so an absent or
    /// undecodable one is a client and leaves the protocol's members to read as they are.
    #[must_use]
    pub fn declared(initialize: &InitializeRequest) -> Self {
        meta::member(
            initialize.meta.as_ref(),
            meta::key::INITIALIZE,
            PROFILE_MEMBER,
        )
        .and_then(|value| Self::deserialize(value).ok())
        .unwrap_or(Self::Client)
    }

    fn name(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Trusted => "trusted",
        }
    }
}

/// A Uniji peer's `initialize`, declaring `profile`.
#[must_use]
pub fn initialize_as(info: Implementation, profile: Profile) -> InitializeRequest {
    let mut request = InitializeRequest::uniji_client(info);
    if let Some(members) = request
        .meta
        .as_mut()
        .and_then(|held| held.get_mut(meta::key::INITIALIZE))
        .and_then(Value::as_object_mut)
    {
        members.insert(PROFILE_MEMBER.to_string(), Value::from(profile.name()));
    }
    request
}

const SELF_METHODS: [&str; 11] = [
    method::SELF_ARCHIVE,
    method::SELF_NEEDS_USER,
    method::SELF_SET_TITLE,
    method::SELF_FORK,
    method::SELF_START,
    method::SELF_LIST,
    method::SELF_CLOSE,
    method::SELF_SEND,
    method::SELF_ATTACH,
    method::SELF_ASK_MODE,
    method::SELF_CONFIGURE,
];

const TRUSTED_GRANTED: [&str; 19] = [
    protocol::INITIALIZE,
    protocol::LIST_SESSIONS,
    protocol::NEW_SESSION,
    protocol::SESSION_OPTIONS,
    protocol::OPEN_SESSION,
    protocol::PAGE,
    protocol::PROMPT,
    protocol::FILE_UPLOAD,
    protocol::FILE_FETCH,
    protocol::PERMISSION_RESPOND,
    protocol::ELICITATION_RESPOND,
    protocol::SET_TITLE,
    protocol::FORK,
    protocol::RESUME,
    protocol::SET_CONFIG_OPTION,
    protocol::SUBSCRIBE,
    protocol::LIST_DIRECTORY,
    protocol::LIST_AGENTS,
    method::RUN_HOOKS,
];

const OWN: [&str; 4] = [
    method::SHUTDOWN,
    method::RELOAD_AGENTS,
    method::DISCOVER_SERVERS,
    method::RUN_HOOKS,
];

/// Whether `method` is one only the daemon serves.
#[must_use]
pub fn owns(method: &str) -> bool {
    OWN.contains(&method) || SELF_METHODS.contains(&method)
}

/// Whether `profile` is granted `method`. A method nobody defines is granted to a client,
/// whose dispatch answers that it is unknown.
#[must_use]
pub fn granted(profile: Profile, method: &str) -> bool {
    match profile {
        Profile::Client => true,
        Profile::Trusted => TRUSTED_GRANTED.contains(&method) || SELF_METHODS.contains(&method),
    }
}

/// What a method [`granted`] withholds is refused with: a method nobody defines is unknown
/// to every profile.
#[must_use]
pub fn withheld(method: &str) -> RpcError {
    if protocol::ALL.contains(&method) || owns(method) {
        refused_to(Profile::Trusted, method)
    } else {
        RpcError::method_not_found(method)
    }
}

/// `-31009`: a method that exists, and that `profile` is not granted.
#[must_use]
pub fn refused_to(profile: Profile, method: &str) -> RpcError {
    RpcError::new(
        error_code::METHOD_NOT_GRANTED,
        format!(
            "{method} is not granted to the `{}` profile",
            profile.name()
        ),
    )
}

/// The `_meta` key of the daemon's own members on `session/new` and on its rows, beside the
/// protocol's.
pub const SESSION_KEY: &str = "sh.uniji/daemon";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct DaemonSession {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    scripted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    title: Option<String>,
}

/// Asks for a session a program starts rather than a person in a client.
#[must_use]
pub fn scripted(mut request: NewSessionRequest) -> NewSessionRequest {
    meta::put(
        &mut request.meta,
        SESSION_KEY,
        &DaemonSession {
            scripted: true,
            ..DaemonSession::default()
        },
    );
    request
}

/// Names the session at creation, as a person names it, so its first
/// `session_changed` already carries the title. `None` leaves the request as it is.
#[must_use]
pub fn titled(mut request: NewSessionRequest, title: Option<String>) -> NewSessionRequest {
    if let Some(title) = title {
        meta::update::<DaemonSession>(&mut request.meta, SESSION_KEY, |held| {
            held.title = Some(title);
        });
    }
    request
}

/// Absent or `null` is none.
///
/// # Errors
///
/// When the title is there but is not a string.
pub fn asked_title(request: &NewSessionRequest) -> serde_json::Result<Option<String>> {
    meta::member(request.meta.as_ref(), SESSION_KEY, "title")
        .map_or(Ok(None), |title| serde_json::from_value(title.clone()))
}

/// Absent or undecodable is false.
#[must_use]
pub fn asks_scripted(request: &NewSessionRequest) -> bool {
    meta::get::<DaemonSession>(request.meta.as_ref(), SESSION_KEY).is_some_and(|held| held.scripted)
}

fn mark(row: &mut SessionInfo, change: impl FnOnce(&mut DaemonSession)) {
    let mut held = row
        .extension::<DaemonSession>(SESSION_KEY)
        .unwrap_or_default();
    change(&mut held);
    row.set_extension(SESSION_KEY, &held);
}

/// Says on `row` that a program started its session.
pub fn mark_scripted(row: &mut SessionInfo) {
    mark(row, |held| held.scripted = true);
}

/// Absent or undecodable is false.
#[must_use]
pub fn is_scripted(row: &SessionInfo) -> bool {
    row.extension::<DaemonSession>(SESSION_KEY)
        .is_some_and(|held| held.scripted)
}

/// `_sh.uniji/self/archive`'s params: an agent asks for its session to be archived
/// once its running turn ends normally.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArchiveSelfRequest {
    /// The token bound to the calling session.
    pub token: String,
    /// Another session to archive at once, unless a `PreArchive` hook refuses or asks to check
    /// first. Absent, or naming the calling session, archives the caller as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    /// What the agent checked, for a guard to read. Absent when it checked nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Skips the guards of `PreArchive`. Absent means false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force: Option<bool>,
}

impl ArchiveSelfRequest {
    /// A request naming no note and no force.
    #[must_use]
    pub fn new(token: impl Into<String>, session_id: Option<SessionId>) -> Self {
        Self {
            token: token.into(),
            session_id,
            note: None,
            force: None,
        }
    }
}

/// What became of an agent's request to archive its session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
// `Other` already keeps every outcome this version does not know.
#[allow(clippy::exhaustive_enums)]
pub enum ArchiveSelfOutcome {
    /// A turn is running or queued: the session archives once its turn ends normally.
    Armed,
    /// No turn was running: the session is archived.
    Archived,
    /// A guard asked the caller to check first: nothing is archived, and the response's
    /// `prompt` says what to check.
    Checking,
    /// An outcome this build does not know, kept as received. Read as neither.
    #[serde(untagged)]
    Other(String),
}

/// The answer to `_sh.uniji/self/archive`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveSelfResponse {
    /// What became of the request.
    pub outcome: ArchiveSelfOutcome,
    /// What a guard asked the caller to check, when the outcome is `checking`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
}

/// `_sh.uniji/self/needs_user`'s params: an agent says nothing moves until a person acts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NeedsUserRequest {
    /// The token bound to the calling session.
    pub token: String,
    /// What a person has to do, one line of 1 to 200 characters.
    pub reason: String,
    /// What to read before acting: Markdown, 1 to 2,000 characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<String>,
}

/// The answer to `_sh.uniji/self/needs_user`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NeedsUserResponse {
    /// The person dismissed this reason and has not written since, so nothing shows.
    /// Absent when the request shows.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dismissed: bool,
}

/// `_sh.uniji/self/set_title`'s params: the session a token is bound to names itself, as a
/// person's `session/set_title` would, or asks for a generated title. Answered with the title
/// stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetSelfTitleRequest {
    /// The token bound to the calling session.
    pub token: String,
    /// The title, checked as `session/set_title` checks one. Absent asks for one to be
    /// generated, which leaves a person's title in place.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

/// `_sh.uniji/self/fork`'s params: the session a token is bound to is forked. Answered as
/// `session/fork` is, with the fork's id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ForkSelfRequest {
    /// The token bound to the calling session.
    pub token: String,
    /// The fork's title, checked as `session/set_title` checks one, before anything is
    /// forked. Kept as a title a person gave.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

/// `_sh.uniji/self/start`'s params: the session a token is bound to starts another, recorded as
/// its parent. Answered as `session/new` is, with the new session's id, plus `worktreeSource`, a
/// [`WorktreeSource`], when the daemon cut a worktree for it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StartSelfRequest {
    /// The token bound to the calling session.
    pub token: String,
    /// The agent, by the name `sh.uniji/agents` declares; absent is the calling
    /// session's, or the daemon's default when the caller is no session of the daemon's own.
    #[serde(default, rename = "agent", skip_serializing_if = "Option::is_none")]
    pub adapter: Option<String>,
    /// Where the session runs, or the repository a worktree is cut from; absent is the
    /// calling session's directory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Runs the session in a new worktree of the repository holding `cwd`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<bool>,
    /// The new session's title, checked as `session/set_title` checks one, before anything is
    /// started. Kept as a title a person gave.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Sent as the new session's first prompt, without waiting for its turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    /// Starting values, as `session/new`'s; one the session does not hold refuses the start
    /// and leaves no session.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_options: Vec<crate::session_options::InitialSessionConfigOption>,
    /// Starts the session unattended, as `session/new`'s `unattended` does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unattended: Option<bool>,
    /// Sends the calling session a message once the turn `prompt` starts has ended. Needs a
    /// `prompt`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify_on_finish: Option<bool>,
}

/// The checkout a started session's worktree was cut from, as it stood just before.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeSource {
    /// The commit its `HEAD` named, abbreviated as git does.
    pub commit: String,
    /// The branch it had checked out; absent on a detached head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// It had uncommitted changes, untracked files included, which the worktree lacks. Absent
    /// when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dirty: bool,
    /// How the branch stood against its upstream as last fetched; absent when it tracks nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream: Option<crate::session::Tracking>,
}

/// `_sh.uniji/self/list`'s params: every session the daemon holds, for a token still bound.
/// Answered as `session/list` is, plus `caller`, the calling session's id, and `callerAgent`, the
/// agent a start naming none runs on, each absent when there is none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListSelfRequest {
    /// The token bound to the calling session.
    pub token: String,
    /// Includes archived sessions; absent or false leaves them out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived: Option<bool>,
}

/// `_sh.uniji/self/close`'s params: a session closed, as `session/close` closes it, for a token
/// still bound. Answered as `session/close` is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloseSelfRequest {
    /// The token bound to the calling session.
    pub token: String,
    /// The session to close, any the daemon holds.
    pub session_id: SessionId,
}

/// `_sh.uniji/self/send`'s params: a message to another session, as its next prompt naming the
/// caller as its sender, for a token still bound.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendSelfRequest {
    /// The token bound to the calling session.
    pub token: String,
    /// The session to send to: any unarchived one the daemon holds, except the caller.
    pub session_id: SessionId,
    /// What the recipient's agent reads, after a line naming the caller.
    pub message: String,
}

/// `_sh.uniji/self/send`'s result, answered once the message is accepted, before its turn runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendSelfResponse {
    /// A turn was running on the recipient, so the message waits behind it.
    pub queued: bool,
}

/// The options to change on a session, each by a value or a name its agent offers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OptionChanges {
    /// The option of category `model`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// The option of category `thought_level`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    /// The option of category `mode`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// Any other option by its `configId`: a choice, or a boolean.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub options: BTreeMap<String, Value>,
}

/// `_sh.uniji/self/configure`'s params: a session's options changed, for a token still bound.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigureSelfRequest {
    /// The token bound to the calling session.
    pub token: String,
    /// The session to change; absent is the caller.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    /// What to change.
    #[serde(flatten)]
    pub changes: OptionChanges,
}

/// `_sh.uniji/self/configure`'s result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigureSelfResponse {
    /// The session's whole option set, as `session/set_config_option` answers it.
    pub config_options: Vec<crate::session_options::SessionConfigOption>,
}

/// `_sh.uniji/self/attach`'s params: a file the session a token is bound to hands the person,
/// recorded in its turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AttachSelfRequest {
    /// The token bound to the calling session.
    pub token: String,
    /// The file: absolute, under `~/`, or relative to the session's directory.
    pub path: String,
}

/// `_sh.uniji/self/attach`'s result: the link the turn now carries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttachSelfResponse {
    /// The `resource_link` recorded, as the transcript holds it.
    pub link: crate::entry::v2::ResourceLink,
}

/// `_sh.uniji/self/ask_mode`'s params: the starting values of a session the calling session
/// schedules for later.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AskModeRequest {
    /// The token bound to the calling session.
    pub token: String,
    /// The starting values the scheduled session will name.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_options: Vec<crate::session_options::InitialSessionConfigOption>,
}

/// `_sh.uniji/self/ask_mode`'s result, answered once the mode needs no asking or the person
/// allowed it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AskModeResponse {}

/// `_sh.uniji/shutdown`'s result, written before the daemon stops.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShutdownResponse {}

/// `_sh.uniji/agents/reload`'s result: what the reread changed, each list in declaration order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReloadAgentsResponse {
    /// The agents still declared, now with another command.
    pub changed: Vec<String>,
    /// The agents declared now and not before.
    #[serde(default)]
    pub added: Vec<String>,
    /// The agents declared before and not now, in the order they were declared.
    #[serde(default)]
    pub removed: Vec<String>,
}

/// `_sh.uniji/server/discover`'s result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoverServersResponse {
    /// The servers found, none of them declared; empty when nothing was found.
    pub servers: Vec<DiscoveredServer>,
}

/// A server on the daemon's machine that its configuration does not declare.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveredServer {
    /// Its kind, as `[servers.<id>] kind` reads.
    pub kind: String,
    /// Where the daemon's machine reaches it, as `[servers.<id>] address` reads; `None` for a
    /// kind that is looked up, which may be installed and not running.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
    /// The `uniji server add` command that declares it, run on the daemon's machine.
    pub command: String,
}

/// What [`key::RUN_HOOKS`] carries.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunHooksCapability {
    /// The seconds the hooks of one event may take together, the longest of the events': what
    /// a caller waits before it gives up on an answer.
    pub timeout: u64,
}

/// `_sh.uniji/hook/run`'s params.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunHooksRequest {
    /// The event as a hook reads it, `hook_event_name` included, in the hooks' own
    /// `snake_case`.
    pub input: serde_json::Map<String, Value>,
    /// The adapter the caller runs under, which a daemon names in the environment of every
    /// agent it starts. Absent from an agent no daemon started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adapter: Option<String>,
    /// The directory the agent's own process runs in, for a plugin's hook alone, which has to
    /// be told of one: what it reads where `input` names no directory of the session's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// The seconds the caller waits for the answer. The hooks of plugins, which run last, end
    /// before that, so what the others answered still reaches it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u64>,
}

/// `_sh.uniji/hook/run`'s result.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RunHooksResponse {
    /// What the hooks answered together; empty when none had an opinion.
    pub answer: HookAnswer,
    /// The hooks that failed, in the order they ran, whatever their failure was read as.
    #[serde(default)]
    pub failures: Vec<HookFailure>,
}

/// The object a hook answers with, in the hooks' own `snake_case`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HookAnswer {
    /// Absent when no hook had an opinion, which is not an `allow`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision: Option<HookDecision>,
    /// Why; always there on a `deny`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// What replaces the tool's input, or the prompt's text, when it goes ahead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_input: Option<Value>,
    /// Text for the agent's model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub additional_context: Option<String>,
}

/// What a guard or a follow-up decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum HookDecision {
    /// The action goes ahead.
    Allow,
    /// The action is refused.
    Deny,
    /// The person decides.
    Ask,
    /// The session's agent is sent the `reason`.
    Continue,
}

/// A hook that crashed, timed out or answered badly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookFailure {
    /// What the hook runs, as declared: a command, a text, a skill or an MCP tool's name. `side-chat`
    /// for a side chat, and a plugin's name for a hook it registered.
    pub hook: String,
    /// What went wrong, to read after the hook's name.
    pub detail: String,
}

/// A method only the daemon serves, decoded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
// Serializes as the params alone; `method` names the verb.
#[serde(untagged)]
// The daemon dispatches every request exhaustively, so a new method must break it.
#[allow(clippy::exhaustive_enums)]
pub enum DaemonRequest {
    /// The calling session archives once its turn ends.
    ArchiveSelf(ArchiveSelfRequest),
    /// The calling session waits on a person.
    NeedsUser(NeedsUserRequest),
    /// The calling session titles itself.
    SetSelfTitle(SetSelfTitleRequest),
    /// The calling session forks.
    ForkSelf(ForkSelfRequest),
    /// The calling session starts another, as its parent.
    StartSelf(StartSelfRequest),
    /// The calling session lists every session.
    ListSelf(ListSelfRequest),
    /// The calling session closes a session.
    CloseSelf(CloseSelfRequest),
    /// The calling session messages another.
    SendSelf(SendSelfRequest),
    /// The calling session attaches a file to its turn.
    AttachSelf(AttachSelfRequest),
    /// The calling session asks for a mode it schedules a session in.
    AskMode(AskModeRequest),
    /// The calling session changes a session's options.
    ConfigureSelf(ConfigureSelfRequest),
    /// The daemon stops.
    Shutdown,
    /// The daemon rereads its agents.
    ReloadAgents,
    /// The daemon lists the servers beside it that it does not declare.
    DiscoverServers,
    /// The daemon runs an event's hooks.
    RunHooks(RunHooksRequest),
}

impl DaemonRequest {
    /// # Errors
    ///
    /// `METHOD_NOT_FOUND` for a method the daemon does not own, and `INVALID_PARAMS` for
    /// params that do not decode.
    pub fn decode(method_name: &str, params: Value) -> Result<Self, RpcError> {
        fn params_of<T: serde::de::DeserializeOwned>(params: Value) -> Result<T, RpcError> {
            serde_json::from_value(params)
                .map_err(|error| RpcError::invalid_params(error.to_string()))
        }
        match method_name {
            method::SELF_ARCHIVE => params_of(params).map(Self::ArchiveSelf),
            method::SELF_NEEDS_USER => params_of(params).map(Self::NeedsUser),
            method::SELF_SET_TITLE => params_of(params).map(Self::SetSelfTitle),
            method::SELF_FORK => params_of(params).map(Self::ForkSelf),
            method::SELF_START => params_of(params).map(Self::StartSelf),
            method::SELF_LIST => params_of(params).map(Self::ListSelf),
            method::SELF_CLOSE => params_of(params).map(Self::CloseSelf),
            method::SELF_SEND => params_of(params).map(Self::SendSelf),
            method::SELF_ATTACH => params_of(params).map(Self::AttachSelf),
            method::SELF_ASK_MODE => params_of(params).map(Self::AskMode),
            method::SELF_CONFIGURE => params_of(params).map(Self::ConfigureSelf),
            method::SHUTDOWN => Ok(Self::Shutdown),
            method::RELOAD_AGENTS => Ok(Self::ReloadAgents),
            method::DISCOVER_SERVERS => Ok(Self::DiscoverServers),
            method::RUN_HOOKS => params_of(params).map(Self::RunHooks),
            unknown => Err(RpcError::method_not_found(unknown)),
        }
    }

    /// The method name this request is sent as.
    #[must_use]
    pub fn method(&self) -> &'static str {
        match self {
            Self::ArchiveSelf(_) => method::SELF_ARCHIVE,
            Self::NeedsUser(_) => method::SELF_NEEDS_USER,
            Self::SetSelfTitle(_) => method::SELF_SET_TITLE,
            Self::ForkSelf(_) => method::SELF_FORK,
            Self::StartSelf(_) => method::SELF_START,
            Self::ListSelf(_) => method::SELF_LIST,
            Self::CloseSelf(_) => method::SELF_CLOSE,
            Self::SendSelf(_) => method::SELF_SEND,
            Self::AttachSelf(_) => method::SELF_ATTACH,
            Self::AskMode(_) => method::SELF_ASK_MODE,
            Self::ConfigureSelf(_) => method::SELF_CONFIGURE,
            Self::Shutdown => method::SHUTDOWN,
            Self::ReloadAgents => method::RELOAD_AGENTS,
            Self::DiscoverServers => method::DISCOVER_SERVERS,
            Self::RunHooks(_) => method::RUN_HOOKS,
        }
    }

    /// The params this request is sent with.
    #[must_use]
    pub fn params(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn scripted_sits_under_the_daemons_key() {
        let asked = scripted(NewSessionRequest::default());
        assert_eq!(
            serde_json::to_value(&asked).expect("serializes")["_meta"],
            json!({"sh.uniji/daemon": {"scripted": true}})
        );
        assert!(asks_scripted(&asked));
        assert!(!asks_scripted(&NewSessionRequest::default()));

        let mut row: SessionInfo = serde_json::from_value(json!({
            "sessionId": "s", "title": "t", "cwd": null,
            "_meta": {"sh.uniji/session": {
                "agent": "a", "createdAt": 1, "state": "idle",
                "lastError": null, "headline": null, "capabilities": {},
                "promptCapabilities": {}, "archivedAt": null, "usage": null,
                "account": null, "settings": null, "checkout": null,
                "lastPromptAt": null, "turnStartedAt": null, "agentSessionId": null,
            }},
        }))
        .expect("a row");
        assert!(!is_scripted(&row));
        mark_scripted(&mut row);
        let written = serde_json::to_value(&row).expect("serializes");
        assert_eq!(
            written["_meta"]["sh.uniji/daemon"],
            json!({"scripted": true})
        );
        assert!(
            written["_meta"]["sh.uniji/session"]
                .get("scripted")
                .is_none()
        );
        assert!(is_scripted(
            &serde_json::from_value(written).expect("reads back")
        ));
    }

    #[test]
    fn an_archive_outcome_is_a_string_and_an_unknown_one_is_kept() {
        for (wire, outcome) in [
            ("armed", ArchiveSelfOutcome::Armed),
            ("archived", ArchiveSelfOutcome::Archived),
            ("checking", ArchiveSelfOutcome::Checking),
            ("held", ArchiveSelfOutcome::Other("held".to_string())),
        ] {
            let answer = ArchiveSelfResponse {
                outcome,
                prompt: None,
            };
            let encoded = serde_json::to_value(&answer).expect("encodes");
            assert_eq!(encoded, json!({"outcome": wire}));
            let decoded: ArchiveSelfResponse = serde_json::from_value(encoded).expect("decodes");
            assert_eq!(decoded, answer);
        }
    }

    #[test]
    fn a_profile_is_read_beside_the_protocols_members() {
        let trusted = initialize_as(Implementation::new("t", "0"), Profile::Trusted);
        assert_eq!(Profile::declared(&trusted), Profile::Trusted);
        assert!(trusted.declares_uniji());

        let plain = InitializeRequest::uniji_client(Implementation::new("t", "0"));
        assert_eq!(Profile::declared(&plain), Profile::Client);

        let odd: InitializeRequest = serde_json::from_value(json!({
            "protocolVersion": 2,
            "info": {"name": "t", "version": "0"},
            "_meta": {"sh.uniji/initialize": {"profile": "operator", "version": "0.1.0"}},
        }))
        .expect("decodes");
        assert_eq!(Profile::declared(&odd), Profile::Client);
        assert!(odd.declares_uniji());
    }

    #[test]
    fn the_trusted_profile_is_refused_what_only_a_client_is_granted_and_no_more() {
        let mut expected = vec![
            protocol::ARCHIVE,
            protocol::AUTH_LOGIN,
            protocol::AUTH_LOGOUT,
            protocol::AUTH_STATUS,
            protocol::CLOSE,
            protocol::DELETE,
            protocol::DETACH,
            protocol::DISARM_ARCHIVE,
            protocol::DIFF,
            protocol::DISMISS_ATTENTION,
            protocol::EXPLAIN,
            protocol::LIST_ACCOUNTS,
            protocol::MARK_READ,
            protocol::PUSH_REGISTER,
            protocol::REFERENCES,
            protocol::REWIND,
            protocol::SESSION_REWIND,
            protocol::SET_MARK,
            protocol::SET_PARENT,
            protocol::TERMINAL_CANCEL,
            protocol::TOOL_CALL_CANCEL,
            protocol::UNARCHIVE,
            method::SHUTDOWN,
            method::RELOAD_AGENTS,
            method::DISCOVER_SERVERS,
        ];
        let mut refused: Vec<&str> = protocol::ALL
            .iter()
            .chain(OWN.iter())
            .chain(SELF_METHODS.iter())
            .copied()
            .filter(|name| !granted(Profile::Trusted, name))
            .collect();
        expected.sort_unstable();
        refused.sort_unstable();
        assert_eq!(refused, expected);
        for name in refused {
            assert!(granted(Profile::Client, name), "{name}");
            assert_eq!(
                withheld(name).code,
                error_code::METHOD_NOT_GRANTED,
                "{name}"
            );
        }
    }

    #[test]
    fn a_method_nobody_defines_is_unknown_to_the_trusted_profile() {
        assert!(!granted(Profile::Trusted, "_sh.uniji/made/up"));
        assert_eq!(
            withheld("_sh.uniji/made/up").code,
            error_code::METHOD_NOT_FOUND
        );
    }

    #[test]
    fn a_reload_answered_by_an_older_daemon_still_reads() {
        let answer: ReloadAgentsResponse =
            serde_json::from_value(json!({"changed": ["sample"]})).expect("decodes");
        assert_eq!(answer.changed, ["sample"]);
        assert!(answer.added.is_empty() && answer.removed.is_empty());
    }

    #[test]
    fn a_daemon_request_round_trips_through_its_method_and_params() {
        for request in [
            DaemonRequest::ForkSelf(ForkSelfRequest {
                token: "tok".to_string(),
                title: Some("t".to_string()),
            }),
            DaemonRequest::SendSelf(SendSelfRequest {
                token: "tok".to_string(),
                session_id: "s:1".to_string(),
                message: "hi".to_string(),
            }),
            DaemonRequest::ConfigureSelf(ConfigureSelfRequest {
                token: "tok".to_string(),
                session_id: None,
                changes: OptionChanges {
                    model: Some("opus".to_string()),
                    options: [("ultracode".to_string(), json!(true))].into(),
                    ..OptionChanges::default()
                },
            }),
            DaemonRequest::ReloadAgents,
            DaemonRequest::RunHooks(RunHooksRequest {
                input: [("hook_event_name".to_string(), json!("PreToolUse"))]
                    .into_iter()
                    .collect(),
                adapter: Some("sample".to_string()),
                cwd: None,
                timeout: Some(25),
            }),
        ] {
            let decoded =
                DaemonRequest::decode(request.method(), request.params()).expect("decodes");
            assert_eq!(decoded, request);
        }
        assert!(!owns(protocol::FORK));
        assert!(DaemonRequest::decode(protocol::FORK, Value::Null).is_err());
    }
}
