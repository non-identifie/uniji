//! Sessions: the row that describes one session, and the params and results of
//! the methods and notifications that create, change and report it.
//!
//! The protocol specification's *Session setup* and *Session state* pages
//! state the rules.

use std::borrow::Cow;
use std::path::PathBuf;

pub use agent_client_protocol_schema::v2::{
    ArchiveSessionRequest, ArchiveSessionResponse, CloseSessionRequest, CloseSessionResponse,
    CursorId, CursorUpdate, DeleteSessionRequest, DeleteSessionResponse, ForkSessionResponse,
    ListSessionsRequest, NewSessionResponse, ResumeSessionResponse, RewindSessionRequest,
    RewindSessionResponse, SessionArchiveFilter, SetSessionTitleRequest, SetSessionTitleResponse,
    UnarchiveSessionRequest, UnarchiveSessionResponse,
};
use agent_client_protocol_schema::v2::{
    IdempotencyKey, PromptCapabilities, SessionConfigId, SessionConfigOptionCategory,
};
pub use agent_client_protocol_schema::v2::{
    McpCapabilities, McpHttpCapabilities, McpServer, McpServerHttp, McpServerStdio,
    McpStdioCapabilities, SessionAdditionalDirectoriesCapabilities,
};
pub use agent_client_protocol_schema::v2::{
    SessionSystemPromptCapabilities, SessionSystemPromptModeCapabilities,
    SessionSystemPromptOverrideCapabilities, SystemPrompt, SystemPromptMode,
};
use schemars::{JsonSchema, Schema, SchemaGenerator};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::elicitation::ElicitationRequestedNotification;
use crate::entry::{self, v2};
use crate::envelope::RpcError;
use crate::initialize::{AdvertisedAgent, AgentCapabilities, Meta, SessionCapabilities};
use crate::meta::{self, key};
use crate::permission::PermissionRequestedNotification;
use crate::prompt::{ContentBlock, PromptSuggestion, TurnState};
use crate::sequence::Seq;
use crate::session_options::{InitialSessionConfigOption, SessionConfigOption};

mod cursor;

pub use cursor::*;

/// A session's id, minted by the server and opaque to a client.
pub type SessionId = String;

/// What a session is doing, and whether an agent is bound to it. The protocol specification's
/// *Session state* page, § State, states the rules.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SessionState {
    /// A turn is running, or has been accepted and is queued to run.
    Running,
    /// A permission or an elicitation is pending: the turn waits until somebody answers it.
    RequiresAction,
    /// An agent is bound, and nothing is running or waiting on a person.
    Idle,
    /// No agent, and nothing went wrong: restored after a restart and never prompted, or released
    /// by `session/close` or `session/archive`. The next prompt binds one.
    #[serde(rename = "_sh.uniji/asleep")]
    Asleep,
    /// No agent, because the connection to the session's agent ended under it. The next prompt
    /// binds one.
    #[serde(rename = "_sh.uniji/lost")]
    Lost,
    /// A value this build does not know, kept as received. Read as unbound,
    /// never as [`Self::Idle`].
    #[serde(untagged)]
    Other(String),
}

impl SessionState {
    /// Whether an agent stands behind the session.
    pub fn is_bound(&self) -> bool {
        matches!(self, Self::Running | Self::RequiresAction | Self::Idle)
    }

    /// Whether a turn is running or accepted, one waiting on a person included.
    pub fn has_turn(&self) -> bool {
        matches!(self, Self::Running | Self::RequiresAction)
    }

    /// What a client holding this status reads once a `state_update` says `state`. An `idle`
    /// binds no agent: a server sends one after the row that says a session lost its own.
    #[must_use]
    pub fn moved_by(&self, state: TurnState) -> Self {
        match state {
            TurnState::Running => Self::Running,
            TurnState::RequiresAction => Self::RequiresAction,
            TurnState::Idle if self.is_bound() => Self::Idle,
            TurnState::Idle => self.clone(),
        }
    }
}

impl SessionInfo {
    /// The status to show for the row. A row that states none reads as idle, as one a client
    /// holds nothing else on does.
    #[must_use]
    pub fn status(&self) -> &SessionState {
        self.uniji.state.as_ref().unwrap_or(&SessionState::Idle)
    }

    /// The repository `checkout` names.
    #[must_use]
    pub fn repo(&self) -> Option<&str> {
        self.uniji.checkout.as_ref()?.repo.as_deref()
    }

    /// This pushed row as a client holding `held` takes it, `active` saying whether the session is
    /// active on the client's connection, where `state_update` carries its turn state instead.
    #[must_use]
    pub fn pushed_over(mut self, held: Option<&Self>, active: bool) -> Self {
        let held_bound = held.map(Self::status).filter(|status| status.is_bound());
        match (&self.uniji.state, held_bound) {
            (None, held) => self.uniji.state = Some(held.unwrap_or(&SessionState::Idle).clone()),
            (Some(stated), Some(held)) if active && stated.is_bound() => {
                self.uniji.state = Some(held.clone());
            }
            _ => {}
        }
        self
    }
}

/// Where a person has put a session in the list.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SessionMark {
    /// Kept at the top of the list.
    Pinned,
    /// Neither pinned nor parked, sent as an absent `mark`.
    #[default]
    #[serde(rename = "default")]
    Unmarked,
    /// Kept out of the way, below the rest.
    Parked,
    /// A value this build does not know, kept as received. Read as [`Self::Unmarked`], and refused
    /// by `_sh.uniji/session/set_mark`.
    #[serde(untagged)]
    Other(String),
}

impl SessionMark {
    /// Whether the session carries no mark.
    #[must_use]
    pub fn is_unmarked(&self) -> bool {
        *self == Self::Unmarked
    }
}

/// ACP's `SessionInfo`, with Uniji's members under `_meta["sh.uniji/session"]`.
#[derive(Debug, Clone, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionInfo {
    /// The session's id.
    #[serde(rename = "sessionId")]
    pub id: SessionId,
    /// The session's title, never empty.
    pub title: String,
    /// The absolute directory the session runs in; null when the server does not know it.
    #[schemars(with = "Nullable<PathBuf>")]
    pub cwd: Option<PathBuf>,
    /// ACP's own member: when the session last recorded a transcript entry, in RFC 3339;
    /// absent when it has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    /// ACP's `SessionInfo.archived`, sent by a server that advertises
    /// `capabilities.session.archive`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived: Option<bool>,
    /// ACP's `SessionInfo.additionalDirectories`: the session's roots beyond
    /// `cwd`, in order; absent when it has none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub additional_directories: Vec<PathBuf>,
    /// Uniji's members, under `sh.uniji/session`.
    #[serde(rename = "_meta")]
    #[schemars(with = "SessionInfoMetaMap")]
    pub uniji: SessionInfoMeta,
    /// The `_meta` keys beside `sh.uniji/session`, kept as they come: what a server or an
    /// extension adds to a row outside the protocol.
    #[serde(skip)]
    pub extensions: Meta,
}

/// What Uniji adds to `SessionInfo`, under `sh.uniji/session`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionInfoMeta {
    /// The name of the agent the session runs on.
    #[serde(rename = "agent")]
    pub adapter: String,
    /// When the session was minted, in Unix epoch milliseconds.
    pub created_at: u64,
    /// The session's state, never null; absent on a pushed row whose server does not know the
    /// turn state of a session with an agent bound, and only there. The protocol specification's
    /// *Session state* page states the rules.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "SessionState")]
    pub state: Option<SessionState>,
    /// Why the session's most recent turn failed; null when it did not. Live state: a server
    /// restart clears it.
    #[schemars(with = "Nullable<String>")]
    pub last_error: Option<String>,
    /// What the session is doing, in one phrase, sent whole however long; null when no entry says.
    /// The protocol specification's *Session state* page, § Headline, states how it is read.
    #[schemars(with = "Nullable<String>")]
    pub headline: Option<String>,
    /// What a client may send to the session over its turn and its history, ACP's per-session
    /// `capabilities`. Empty while no agent is bound: what the next bind serves may differ.
    pub capabilities: SessionInfoCapabilities,
    /// Grants nothing while no agent is bound, for the reason
    /// [`Self::capabilities`] is empty then.
    // Boxed to keep `Event::SessionChanged` within clippy's `large_enum_variant`.
    pub prompt_capabilities: Box<PromptCapabilities>,
    /// When the session was archived, in Unix epoch milliseconds; `None` while
    /// it is active.
    #[schemars(with = "Nullable<u64>")]
    pub archived_at: Option<u64>,
    /// How full the context window is; the last reading is kept after the
    /// agent stops reporting one.
    #[schemars(with = "Nullable<SessionUsage>")]
    pub usage: Option<SessionUsage>,
    /// The `accountId` of the account the session runs under; `None` until the
    /// server has resolved it.
    #[schemars(with = "Nullable<String>")]
    pub account: Option<String>,
    /// The current value of each of the session's config options, in the
    /// order the options are listed.
    #[schemars(with = "Nullable<Vec<SettingReading>>")]
    pub settings: Option<Vec<SettingReading>>,
    // Boxed to keep `Event::SessionChanged` within clippy's `large_enum_variant`.
    /// The git checkout `cwd` is in.
    #[schemars(with = "Nullable<Box<Checkout>>")]
    pub checkout: Option<Box<Checkout>>,
    /// When a person last prompted the session, in Unix epoch milliseconds.
    #[schemars(with = "Nullable<u64>")]
    pub last_prompt_at: Option<u64>,
    /// When the running turn started, in Unix epoch milliseconds.
    #[schemars(with = "Nullable<u64>")]
    pub turn_started_at: Option<u64>,
    /// The ACP session's id as the agent knows it — what the agent's own resume takes.
    #[schemars(with = "Nullable<String>")]
    pub agent_session_id: Option<String>,
    /// How many pieces of the session's work are still live in the background,
    /// paused ones included; absent when the server cannot observe them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background: Option<u32>,
    /// How many of `background` are paused, never more than it; absent when none is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_paused: Option<u32>,
    /// The earliest turn end no client has read, in Unix epoch milliseconds;
    /// absent when read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unread_since: Option<u64>,
    /// Where a person keeps the session in the list; absent when unmarked.
    #[serde(default, skip_serializing_if = "SessionMark::is_unmarked")]
    pub mark: SessionMark,
    /// What the agent says a person has to do before anything moves; absent
    /// when nobody is awaited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needs_user: Option<String>,
    /// Started unattended: nobody watches it until it needs a person. Absent when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unattended: bool,
    /// The session whose agent started this one; absent when none did, as for a fork.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<SessionId>,
    /// An agent's own sub-agent: listed while it runs or needs its reader, and taking no prompt,
    /// mark or archive. Absent when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub subagent: bool,
}

/// The schema of a member that is always sent, as `null` when it has no value.
/// [`Option`] alone would leave it out of `required`.
struct Nullable<T>(std::marker::PhantomData<T>);

impl<T: JsonSchema> JsonSchema for Nullable<T> {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> Cow<'static, str> {
        Option::<T>::schema_name()
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        Option::<T>::json_schema(generator)
    }
}

/// `_meta` as [`SessionInfo`] carries it.
#[derive(JsonSchema)]
#[allow(dead_code, reason = "Read for its schema alone.")]
struct SessionInfoMetaMap {
    #[serde(rename = "sh.uniji/session")]
    session: SessionInfoMeta,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SessionInfoOut<'a> {
    session_id: &'a SessionId,
    title: &'a str,
    cwd: Option<&'a PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    updated_at: Option<&'a String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    archived: Option<bool>,
    #[serde(skip_serializing_if = "<[PathBuf]>::is_empty")]
    additional_directories: &'a [PathBuf],
    #[serde(rename = "_meta")]
    meta: SessionInfoMetaOut<'a>,
}

struct SessionInfoMetaOut<'a> {
    session: &'a SessionInfoMeta,
    extensions: &'a Meta,
}

/// `sh.uniji/session` is always the typed summary: an extension under that key is never written.
impl Serialize for SessionInfoMetaOut<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap as _;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry(key::SESSION, self.session)?;
        for (name, value) in self.extensions {
            if name != key::SESSION {
                map.serialize_entry(name, value)?;
            }
        }
        map.end()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionInfoIn {
    session_id: SessionId,
    title: String,
    cwd: Option<PathBuf>,
    #[serde(default)]
    updated_at: Option<String>,
    #[serde(default)]
    archived: Option<bool>,
    #[serde(default)]
    additional_directories: Vec<PathBuf>,
    #[serde(rename = "_meta")]
    meta: SessionInfoMetaIn,
}

#[derive(Deserialize)]
struct SessionInfoMetaIn {
    #[serde(rename = "sh.uniji/session")]
    session: SessionInfoMeta,
    #[serde(flatten)]
    extensions: Meta,
}

impl Serialize for SessionInfo {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        SessionInfoOut {
            session_id: &self.id,
            title: &self.title,
            cwd: self.cwd.as_ref(),
            updated_at: self.updated_at.as_ref(),
            archived: self.archived,
            additional_directories: &self.additional_directories,
            meta: SessionInfoMetaOut {
                session: &self.uniji,
                extensions: &self.extensions,
            },
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SessionInfo {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let read = SessionInfoIn::deserialize(deserializer)?;
        Ok(Self {
            id: read.session_id,
            title: read.title,
            cwd: read.cwd,
            updated_at: read.updated_at,
            archived: read.archived,
            additional_directories: read.additional_directories,
            uniji: read.meta.session,
            extensions: read.meta.extensions,
        })
    }
}

impl SessionInfo {
    /// Absent or undecodable is `None`.
    #[must_use]
    pub fn extension<T: DeserializeOwned>(&self, key: &str) -> Option<T> {
        meta::get(Some(&self.extensions), key)
    }

    /// Puts `value` under `key` beside `sh.uniji/session`, which no extension replaces.
    pub fn set_extension(&mut self, key: &str, value: &impl Serialize) {
        if key == meta::key::SESSION {
            return;
        }
        if let Ok(value) = serde_json::to_value(value) {
            self.extensions.insert(key.to_string(), value);
        }
    }
}

/// What a client may send to a session over its turn and its history, each in ACP
/// v2's per-session capability form: present means served.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SessionInfoCapabilities {
    /// `session/cancel` stops the running turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel: Option<CancelCapability>,
    /// A `session/prompt` delivered as a steer reaches the running turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steer: Option<SteerCapability>,
    /// `_sh.uniji/session/rewind` is served, in these modes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rewind: Option<RewindCapability>,
    /// `session/fork` is served, with these histories.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork: Option<ForkCapability>,
}

impl SessionInfoCapabilities {
    /// What a bound session serves: cancel always, steer when `steer` holds.
    pub fn bound(steer: bool) -> Self {
        Self {
            cancel: Some(CancelCapability {}),
            steer: steer.then_some(SteerCapability {}),
            rewind: None,
            fork: None,
        }
    }
}

/// Which ways `_sh.uniji/session/rewind` can cut the session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RewindCapability {
    /// The modes served.
    pub modes: Vec<RewindMode>,
    /// What a rewind does to a turn running on the session.
    pub during_turn: RewindDuringTurn,
}

/// What a rewind does to a turn running on the session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RewindDuringTurn {
    /// The rewind stops the turn first.
    Stop,
    /// The rewind is refused while a turn runs.
    Refuse,
    /// A value this version does not know, kept as received. Read as
    /// [`Self::Refuse`].
    #[serde(untagged)]
    Other(String),
}

/// Whether a session can fork, and the histories a fork of it can carry.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ForkCapability {
    /// The histories a fork can carry.
    pub history: Vec<ForkHistory>,
}

/// `session/cancel` is served.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CancelCapability {}

/// A `session/prompt` delivered as a steer is served.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SteerCapability {}

/// One config option's current value, as its own words say it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SettingReading {
    /// The config option this reads.
    pub config_id: SessionConfigId,
    /// The option's name, as the agent gives it.
    pub name: String,
    /// The option's category, when the agent gives one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<SessionConfigOptionCategory>,
    /// The option's current value.
    pub value: SettingValue,
}

/// A config option's current value, as a row shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
#[non_exhaustive]
pub enum SettingValue {
    /// A boolean option's value.
    Toggle(bool),
    /// The selected choice's `name`.
    Label(String),
}

/// The git checkout a session's `cwd` is in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Checkout {
    /// Whether `cwd` is in a git repository.
    pub is_git: bool,
    /// The repository's name, the directory name of its main worktree; absent when the server
    /// cannot tell.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    /// The checked-out branch, absent on a detached head or when the server did not read it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// Whether the working tree has uncommitted changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dirty: Option<bool>,
    /// Which kind of worktree `cwd` is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<WorktreeKind>,
    /// Only ever beside `worktree`, and absent when the server cannot say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub main_checkout: Option<String>,
    /// How the branch stands against its base branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<Tracking>,
    /// `None` when the branch tracks nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream: Option<Tracking>,
    /// Why an archived session's `managed` worktree is still on disk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept: Option<String>,
}

impl Checkout {
    /// A checkout in `repo` of which nothing else was read.
    #[must_use]
    pub fn in_repo(repo: String) -> Self {
        Self {
            is_git: true,
            repo: Some(repo),
            branch: None,
            dirty: None,
            worktree: None,
            main_checkout: None,
            base: None,
            upstream: None,
            kept: None,
        }
    }

    /// `read` naming `repo`, or a checkout of `repo` alone when nothing was read; a checkout
    /// outside git names none.
    #[must_use]
    pub fn of(read: Option<Self>, repo: Option<String>) -> Option<Box<Self>> {
        match (read, repo) {
            (Some(read), repo) => Some(Box::new(Self {
                repo: repo.or(read.repo).filter(|_| read.is_git),
                ..read
            })),
            (None, Some(repo)) => Some(Box::new(Self::in_repo(repo))),
            (None, None) => None,
        }
    }
}

/// Absent on a [`Checkout`] for the repository's main checkout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WorktreeKind {
    /// Made by the server for the session.
    Managed,
    /// A linked worktree, made with `git worktree add`.
    Linked,
    /// A kind this version does not know, kept as received.
    #[serde(untagged)]
    Other(String),
}

/// A ref and how far the branch has moved from it; a count is `None` when git
/// could not count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Tracking {
    /// The ref compared against.
    #[serde(rename = "ref")]
    pub reference: String,
    /// Commits the branch has that `reference` lacks.
    pub ahead: Option<u64>,
    /// Commits `reference` has that the branch lacks.
    pub behind: Option<u64>,
}

/// How full a session's context window is.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionUsage {
    /// Tokens in the context window.
    pub used: u64,
    /// Never 0: an agent reporting no window gives no reading.
    pub size: u64,
    /// When the reading was taken, in Unix epoch milliseconds.
    pub measured_at: u64,
    /// What the session has cost so far; absent until the agent reports one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<SessionCost>,
}

/// ACP's `Cost`: what the session has cost so far.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SessionCost {
    /// The amount spent.
    pub amount: f64,
    /// An ISO 4217 code such as `USD`, or another unit such as `credits`.
    pub currency: String,
}

/// `_sh.uniji/session/mark_read`'s params: a person has seen the session's
/// latest turn end.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MarkReadRequest {
    /// The session to mark read.
    pub session_id: SessionId,
}

/// The answer to `_sh.uniji/session/mark_read`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MarkReadResponse {}

/// `_sh.uniji/session/set_mark`'s params: where a person keeps the session in
/// the list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SetMarkRequest {
    /// The session to mark.
    pub session_id: SessionId,
    /// The mark to set.
    pub mark: SessionMark,
}

/// The answer to `_sh.uniji/session/set_mark`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SetMarkResponse {}

/// A session left the list for good.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionDeletedNotification {
    /// The deleted session.
    pub session_id: SessionId,
}

/// What `_sh.uniji/agent/list` answers: the list `sh.uniji/agents` holds, read again, under the same
/// rules.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentList {
    /// The agents the server runs.
    pub agents: Vec<AdvertisedAgent>,
}

/// A session's context usage moved.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionUsageChangedNotification {
    /// The session.
    pub session_id: SessionId,
    /// The new reading.
    pub usage: SessionUsage,
}

/// One session's whole row, as it now stands, never a delta. The protocol specification's *Session
/// state* page, § `_sh.uniji/session/changed`, states the rules.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SessionChangedNotification {
    /// The session's whole row, as it stands now.
    pub session: SessionInfo,
}

/// What a rewind takes back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RewindMode {
    /// Rewind the conversation only.
    Conversation,
    /// Rewind the files only.
    Files,
    /// Rewind the conversation and the files.
    Both,
    /// A mode this version does not know, kept as received.
    #[serde(untagged)]
    Other(String),
}

/// What a fork carries of its source session's history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ForkHistory {
    /// The source's transcript, copied.
    Verbatim,
    /// A summary of the source, which the agent writes.
    Summary,
    /// The transcript as text, attached to the fork's first prompt.
    Context,
    /// A history this version does not know, kept as received.
    #[serde(untagged)]
    Other(String),
}

/// Create a session. Every field is optional, and `params` may be omitted entirely.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct NewSessionRequest {
    /// The directory the session runs in: an absolute path naming a directory on the server's host.
    /// Absent, the server chooses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<PathBuf>,
    /// The values the session starts with, chosen from `session/options`'
    /// preview.
    #[serde(
        default,
        rename = "configOptions",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub config_options: Vec<InitialSessionConfigOption>,
    /// ACP's system-level instructions for the session, relayed to an agent that
    /// takes them. Absent and `null` are the same.
    #[serde(
        default,
        rename = "systemPrompt",
        skip_serializing_if = "Option::is_none"
    )]
    pub system_prompt: Option<Box<SystemPrompt>>,
    /// ACP's MCP servers for the session, merged with the server's own and
    /// relayed to an agent that takes their transports.
    #[serde(
        default,
        rename = "mcpServers",
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "null_as_empty"
    )]
    #[schemars(with = "Option<Vec<McpServer>>")]
    pub mcp_servers: Vec<McpServer>,
    /// ACP's roots beyond `cwd`, absolute paths on the agent's host, relayed to
    /// an agent that takes them.
    #[serde(
        default,
        rename = "additionalDirectories",
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "null_as_empty"
    )]
    #[schemars(with = "Option<Vec<PathBuf>>")]
    pub additional_directories: Vec<PathBuf>,
    /// Uniji's members under [`key::SESSION_NEW`], as [`SessionNewMeta`].
    #[serde(
        rename = "_meta",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "session_new_meta"
    )]
    pub meta: Option<Meta>,
}

/// ACP v2 reads `null` as an empty list (`x-deserialize-default-on-null`).
fn null_as_empty<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Vec<T>, D::Error> {
    Ok(Option::<Vec<T>>::deserialize(d)?.unwrap_or_default())
}

fn session_new_meta<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Meta>, D::Error> {
    meta::object_holding::<SessionNewMeta, D>(d, key::SESSION_NEW)
}

fn session_fork_meta<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Meta>, D::Error> {
    meta::object_holding::<SessionForkMeta, D>(d, key::SESSION_FORK)
}

/// What Uniji adds to `session/new`, under [`key::SESSION_NEW`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionNewMeta {
    /// Absent means the server's default agent.
    #[serde(default, rename = "agent", skip_serializing_if = "Option::is_none")]
    pub adapter: Option<String>,
    /// Asks for the session to run in a new worktree of the repository
    /// holding `cwd`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<NewWorktree>,
    /// Whether the session pushes at all. Absent means true.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify: Option<bool>,
    /// Asks for a session nobody watches until it needs a person. Absent means false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unattended: Option<bool>,
    /// A client-minted key naming this start, so that asking again cannot
    /// make a second session: ACP's `idempotencyKey` form, keyed to a start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_key: Option<IdempotencyKey>,
    /// The session this one is started from; refused when the daemon holds no such session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
}

impl SessionNewMeta {
    /// Absent is true.
    #[must_use]
    pub fn notifies(&self) -> bool {
        self.notify.unwrap_or(true)
    }

    /// Absent is false.
    #[must_use]
    pub fn is_unattended(&self) -> bool {
        self.unattended.unwrap_or(false)
    }
}

impl NewSessionRequest {
    /// Decodes the object once; read every member off the result. Absent or
    /// undecodable is the default.
    #[must_use]
    pub fn uniji(&self) -> SessionNewMeta {
        meta::get(self.meta.as_ref(), key::SESSION_NEW).unwrap_or_default()
    }

    fn change(mut self, change: impl FnOnce(&mut SessionNewMeta)) -> Self {
        meta::update(&mut self.meta, key::SESSION_NEW, change);
        self
    }

    /// `None` leaves the default adapter.
    #[must_use]
    pub fn with_adapter(self, adapter: impl Into<Option<String>>) -> Self {
        match adapter.into() {
            Some(adapter) => self.change(|held| held.adapter = Some(adapter)),
            None => self,
        }
    }

    /// Sets `worktree`, keeping every other member.
    #[must_use]
    pub fn with_worktree(self, worktree: NewWorktree) -> Self {
        self.change(|held| held.worktree = Some(worktree))
    }

    /// Sets `notify`, keeping every other member.
    #[must_use]
    pub fn with_notify(self, notify: bool) -> Self {
        self.change(|held| held.notify = Some(notify))
    }

    /// Sets `unattended`, keeping every other member.
    #[must_use]
    pub fn with_unattended(self, unattended: bool) -> Self {
        self.change(|held| held.unattended = Some(unattended))
    }

    /// Sets `startKey`, keeping every other member.
    #[must_use]
    pub fn with_start_key(self, start_key: IdempotencyKey) -> Self {
        self.change(|held| held.start_key = Some(start_key))
    }
}

/// The most characters `session/set_title` accepts, counted once the title is trimmed.
pub const TITLE_LIMIT: usize = 200;

/// What Uniji adds to `session/set_title`, under [`key::SESSION_SET_TITLE`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SessionSetTitleMeta {
    /// A title nobody chose, such as a hook's answer: it leaves a title a person
    /// gave in place. An agent naming its own session acts for the person and
    /// does not set it. Absent means false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated: Option<bool>,
}

/// Marks `request` as a generated title, which leaves a person's in place.
#[must_use]
pub fn generated_title(mut request: SetSessionTitleRequest) -> SetSessionTitleRequest {
    meta::update(
        &mut request.meta,
        key::SESSION_SET_TITLE,
        |held: &mut SessionSetTitleMeta| held.generated = Some(true),
    );
    request
}

/// Whether `request` is a generated title.
#[must_use]
pub fn is_generated_title(request: &SetSessionTitleRequest) -> bool {
    meta::get::<SessionSetTitleMeta>(request.meta.as_ref(), key::SESSION_SET_TITLE)
        .and_then(|held| held.generated)
        .unwrap_or(false)
}

/// A new worktree of the repository holding `cwd`, on a new branch the server names, cut from the
/// `HEAD` of the checkout `cwd` is in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct NewWorktree {}

/// Decodes `session/list`'s params, absent meaning the sessions not archived. ACP's type reads
/// `_meta` leniently and `archived` openly, so Uniji's member and the filter are checked here.
///
/// # Errors
///
/// When `params`, or Uniji's member of its `_meta`, does not decode, when `archived` is none of
/// ACP's three filters, or when `params` carries a `cursor`: no server issues one, so any cursor
/// is invalid.
pub fn decode_list_sessions(params: Value) -> Result<ListSessionsRequest, serde_json::Error> {
    if params.is_null() {
        return Ok(ListSessionsRequest::default());
    }
    let request: ListSessionsRequest = serde_json::from_value(params)?;
    if request.cursor.is_some() {
        return Err(serde::de::Error::custom(
            "cursor: the server answers in one page and issued none",
        ));
    }
    if let Some(SessionArchiveFilter::Other(other)) = &request.archived {
        return Err(serde::de::Error::custom(format!(
            "archived: `{other}` is none of `exclude`, `only` or `include`"
        )));
    }
    if let Some(held) = request
        .meta
        .as_ref()
        .and_then(|meta| meta.get(key::SESSION_LIST))
    {
        serde_json::from_value::<SessionListMeta>(held.clone()).map_err(|error| {
            serde::de::Error::custom(format!("_meta[\"{}\"]: {error}", key::SESSION_LIST))
        })?;
    }
    Ok(request)
}

/// Decodes `session/fork`'s params.
///
/// # Errors
///
/// When `params` does not decode, or when it names its position twice, by a
/// `cursorId` and by Uniji's `messageId`.
pub fn decode_fork_session(params: Value) -> Result<ForkSessionRequest, serde_json::Error> {
    let request: ForkSessionRequest = serde_json::from_value(params)?;
    if request.cursor_id.is_some() && request.uniji().message_id.is_some() {
        return Err(serde::de::Error::custom(
            "cursorId: the fork names its position by `messageId` too",
        ));
    }
    Ok(request)
}

/// What Uniji adds to `session/list`, under [`key::SESSION_LIST`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SessionListMeta {
    /// Re-read the agents' whole list before answering, rather than the copy
    /// the server holds. Absent is false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reread: Option<bool>,
}

impl SessionListMeta {
    /// Absent is false.
    #[must_use]
    pub fn rereads(&self) -> bool {
        self.reread.unwrap_or(false)
    }
}

/// Uniji's members of ACP's `session/list` request, under [`key::SESSION_LIST`].
pub trait ListSessionsRequestExt {
    /// Decodes the object once; read every member off the result. Absent is
    /// the default.
    #[must_use]
    fn uniji(&self) -> SessionListMeta;

    /// Sets ACP's `archived` when `capabilities` advertise `session.archive`, as ACP has a client
    /// send it only then. Elsewhere it stays absent, and no session there is archived.
    #[must_use]
    fn archived_if_served(
        self,
        filter: SessionArchiveFilter,
        capabilities: &AgentCapabilities,
    ) -> Self;

    /// `false` leaves `reread` absent.
    #[must_use]
    fn with_reread(self, reread: bool) -> Self;

    /// Which summaries this list asks for, decoding `_meta` once for every row.
    fn admits(&self) -> impl Fn(&SessionInfo) -> bool + '_;
}

impl ListSessionsRequestExt for ListSessionsRequest {
    fn uniji(&self) -> SessionListMeta {
        meta::get(self.meta.as_ref(), key::SESSION_LIST).unwrap_or_default()
    }

    fn archived_if_served(
        mut self,
        filter: SessionArchiveFilter,
        capabilities: &AgentCapabilities,
    ) -> Self {
        if capabilities
            .session
            .as_ref()
            .is_some_and(|session| session.archive.is_some())
        {
            self.archived = Some(filter);
        }
        self
    }

    fn with_reread(mut self, reread: bool) -> Self {
        meta::update::<SessionListMeta>(&mut self.meta, key::SESSION_LIST, |held| {
            held.reread = reread.then_some(true);
        });
        self
    }

    fn admits(&self) -> impl Fn(&SessionInfo) -> bool + '_ {
        move |summary| {
            archive_admits(self.archived.as_ref(), summary)
                && self
                    .cwd
                    .as_ref()
                    .is_none_or(|cwd| summary.cwd.as_ref() == Some(&cwd.0))
        }
    }
}

/// Whether ACP's `archived` filter lists `summary`: absent is `exclude`. A value outside ACP's three,
/// which [`decode_list_sessions`] refuses, lists nothing.
fn archive_admits(filter: Option<&SessionArchiveFilter>, summary: &SessionInfo) -> bool {
    let archived = summary.uniji.archived_at.is_some();
    match filter {
        None | Some(SessionArchiveFilter::Exclude) => !archived,
        Some(SessionArchiveFilter::Only) => archived,
        Some(SessionArchiveFilter::Include) => true,
        Some(_) => false,
    }
}

/// `session/list`'s result: ACP's list of session summaries, numbered against
/// the `sessions` topic.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ListSessionsResponse {
    /// The session summaries, most recently active first: by `updatedAt`, or `createdAt` for a
    /// session with none.
    #[serde(deserialize_with = "readable_rows")]
    pub sessions: Vec<SessionInfo>,
    /// Uniji's members under [`key::SESSION_LIST`], as [`SessionListResponseMeta`], which a result
    /// cannot go without.
    #[serde(
        rename = "_meta",
        skip_serializing_if = "Option::is_none",
        deserialize_with = "numbered_list"
    )]
    #[schemars(required)]
    pub meta: Option<Meta>,
}

fn numbered_list<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Meta>, D::Error> {
    let meta = meta::object_holding::<SessionListResponseMeta, D>(d, key::SESSION_LIST)?;
    if meta
        .as_ref()
        .is_some_and(|meta| meta.contains_key(key::SESSION_LIST))
    {
        Ok(meta)
    } else {
        Err(serde::de::Error::custom(format!(
            "_meta[\"{}\"] is required",
            key::SESSION_LIST
        )))
    }
}

/// What Uniji adds to `session/list`'s result, under [`key::SESSION_LIST`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SessionListResponseMeta {
    /// The `sessions` topic's `seq` this snapshot reflects. The protocol specification's *Session
    /// state* page, § Ordering the `sessions` topic, states how a client applies it.
    pub seq: Seq,
    /// The server is still reading its agents' list, so a row left out may yet
    /// arrive.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub partial: bool,
}

impl ListSessionsResponse {
    /// A whole list, reflecting the `sessions` topic at `seq`.
    #[must_use]
    pub fn new(sessions: Vec<SessionInfo>, seq: Seq) -> Self {
        let mut meta = None;
        meta::put(
            &mut meta,
            key::SESSION_LIST,
            &SessionListResponseMeta {
                seq,
                partial: false,
            },
        );
        Self { sessions, meta }
    }

    /// `false` leaves `partial` absent.
    #[must_use]
    pub fn with_partial(mut self, partial: bool) -> Self {
        meta::update::<SessionListResponseMeta>(&mut self.meta, key::SESSION_LIST, |held| {
            held.partial = partial;
        });
        self
    }

    /// The `sessions` topic's sequence this list reflects.
    #[must_use]
    pub fn seq(&self) -> Seq {
        self.uniji().seq
    }

    /// Absent is false.
    #[must_use]
    pub fn partial(&self) -> bool {
        self.uniji().partial
    }

    fn uniji(&self) -> SessionListResponseMeta {
        meta::get(self.meta.as_ref(), key::SESSION_LIST).unwrap_or_default()
    }
}

/// A malformed row costs that row only, as does a listed one that states no status.
fn readable_rows<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<SessionInfo>, D::Error> {
    let mut rows: Vec<SessionInfo> = readable(deserializer, "session row")?;
    rows.retain(|row| {
        let stated = row.uniji.state.is_some();
        if !stated {
            tracing::warn!(session = %row.id, "dropped a listed row with no status");
        }
        stated
    });
    Ok(rows)
}

/// A malformed entry costs that entry only.
fn readable_entries<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<entry::TranscriptEntry>, D::Error> {
    readable(deserializer, "transcript entry")
}

fn readable<'de, T: DeserializeOwned, D: serde::Deserializer<'de>>(
    deserializer: D,
    what: &str,
) -> Result<Vec<T>, D::Error> {
    let items = Vec::<Value>::deserialize(deserializer)?;
    Ok(items
        .into_iter()
        .filter_map(|item| {
            serde_json::from_value(item)
                .inspect_err(|error| tracing::warn!(%error, "dropped a malformed {what}"))
                .ok()
        })
        .collect())
}

/// `_sh.uniji/session/open`'s params: read a session's transcript and live state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct OpenSessionRequest {
    /// The session to open.
    pub session_id: SessionId,
    /// Answer at most `limit` of the newest entries. Honoured only where
    /// `capabilities.session._meta["sh.uniji/page"]` is declared; elsewhere ignored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    pub limit: Option<u32>,
}

/// `_sh.uniji/session/page`'s params: read the page of a transcript before one
/// already held, newest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PageRequest {
    /// The session whose transcript is paged.
    pub session_id: SessionId,
    /// The `earlier` marker of the page already held.
    pub before: entry::EntryId,
    /// The most entries the page holds, at least 1.
    #[schemars(range(min = 1))]
    pub limit: u32,
}

/// `_sh.uniji/session/page`'s result: the entries below `before`, in order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PageResponse {
    /// The session whose transcript is paged.
    pub session_id: SessionId,
    /// The page's entries, oldest first.
    #[serde(deserialize_with = "readable_entries")]
    pub transcript: Vec<entry::TranscriptEntry>,
    /// Absent once `transcript` reaches the transcript's head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earlier: Option<entry::EntryId>,
    /// ACP's draft cursors before the prompts of `transcript` that `session/fork` or
    /// `session/rewind` takes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cursors: Vec<CursorUpdate>,
    /// Every record up to and including `seq` is already in `transcript`.
    pub seq: Seq,
}

/// `_sh.uniji/session/open`'s result: the session's transcript and the live state
/// a client arriving late cannot reconstruct.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct OpenSessionResponse {
    /// The opened session.
    pub session_id: SessionId,
    /// The session's transcript entries, oldest first; only the newest of them when the server
    /// answers the request's `limit`.
    #[serde(deserialize_with = "readable_entries")]
    pub transcript: Vec<entry::TranscriptEntry>,
    /// This session's permissions still waiting for an answer, each in the shape a live
    /// [`PermissionRequestedNotification`] has.
    pub pending_permissions: Vec<PermissionRequestedNotification>,
    /// This session's elicitations still waiting for an answer, in the shape a
    /// live [`ElicitationRequestedNotification`] has.
    pub pending_elicitations: Vec<ElicitationRequestedNotification>,
    /// The session's state as `session/list` answers it, turn state included.
    pub state: SessionState,
    /// The session topic's `seq` this snapshot reflects: every record up to it is in `transcript`.
    /// The protocol specification's *Subscriptions* page states what a client drops by it.
    pub seq: Seq,
    /// The session's configuration options as they stand now; absent when there are none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_options: Vec<SessionConfigOption>,
    /// The slash commands this session's agent offers right now.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_commands: Vec<v2::AvailableCommand>,
    /// The prompts the agent suggests a person might send next.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prompt_suggestions: Vec<PromptSuggestion>,
    /// ACP's draft cursors before the prompts of `transcript` that `session/fork` or
    /// `session/rewind` takes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cursors: Vec<CursorUpdate>,
    /// Present only when entries older than `transcript` exist: the `before`
    /// of the `_sh.uniji/session/page` that reads them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earlier: Option<entry::EntryId>,
}

/// The params of `_sh.uniji/server/stopping`. Empty, so it can gain members.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ServerStoppingNotification {}

/// `-32602`, reason `rewindUnsupported`: session `session_id` does not serve a rewind in `mode`.
#[must_use]
pub fn rewind_unsupported(session_id: &str, mode: &RewindMode) -> RpcError {
    let mode = serde_json::to_value(mode).unwrap_or_default();
    RpcError::invalid_params(format!("session {session_id} cannot rewind in mode {mode}"))
        .with_reason(crate::envelope::capability_reason::REWIND)
}

/// `_sh.uniji/session/rewind`'s params: return a session to before one of its
/// prompts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RewindRequest {
    /// The session to rewind.
    pub session_id: SessionId,
    /// The `messageId` of the `user_message` entry the session returns to
    /// before.
    pub message_id: String,
    /// What is taken back.
    pub mode: RewindMode,
}

/// `_sh.uniji/session/rewind`'s result, `{}` once the agent has rewound.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RewindResponse {}

/// `session/fork`'s params: start a new session from another one's history.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ForkSessionRequest {
    /// The source session.
    pub session_id: SessionId,
    /// ACP's draft cursor: the position the fork holds the session up to. Absent and `null` fork
    /// the whole history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_id: Option<CursorId>,
    /// Where the fork runs; absent, it runs where the source does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// The values the fork starts with, over the source's.
    #[serde(
        default,
        rename = "configOptions",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub config_options: Vec<InitialSessionConfigOption>,
    /// ACP's system-level instructions for the fork. Absent and `null` are the
    /// same, and the fork keeps the source's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Box<SystemPrompt>>,
    /// ACP's MCP servers for the fork. Absent and `null` keep the source's; a
    /// list, empty included, replaces them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<Vec<McpServer>>,
    /// ACP's roots beyond `cwd` for the fork, kept or replaced as `mcpServers` is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub additional_directories: Option<Vec<PathBuf>>,
    /// Uniji's members under [`key::SESSION_FORK`], as [`SessionForkMeta`].
    #[serde(
        rename = "_meta",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "session_fork_meta"
    )]
    pub meta: Option<Meta>,
}

/// What Uniji adds to `session/fork`, under [`key::SESSION_FORK`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionForkMeta {
    /// The `messageId` of the `user_message` entry the fork holds the session
    /// up to before. Absent forks the whole history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    /// The fork's first prompt, as `session/prompt` carries it. An empty one
    /// reads as absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<Vec<ContentBlock>>,
    /// The kind of history the client prefers. The result names the one the
    /// fork carries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<ForkHistory>,
}

/// What Uniji adds to `session/fork`'s result, under [`key::SESSION_FORK`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionForkResponseMeta {
    /// The kind of history the fork carries.
    pub history: ForkHistory,
}

/// `session/fork`'s result for a fork carrying `history`.
pub fn forked(session_id: impl Into<v2::SessionId>, history: ForkHistory) -> ForkSessionResponse {
    let mut response = ForkSessionResponse::new(session_id);
    meta::put(
        &mut response.meta,
        key::SESSION_FORK,
        &SessionForkResponseMeta { history },
    );
    response
}

/// The kind of history a fork carries, when its result names one.
#[must_use]
pub fn fork_history(response: &ForkSessionResponse) -> Option<ForkHistory> {
    meta::get::<SessionForkResponseMeta>(response.meta.as_ref(), key::SESSION_FORK)
        .map(|meta| meta.history)
}

impl ForkSessionRequest {
    /// A fork of the whole of `session_id`.
    #[must_use]
    pub fn new(session_id: impl Into<SessionId>) -> Self {
        Self {
            session_id: session_id.into(),
            cursor_id: None,
            cwd: None,
            config_options: Vec::new(),
            system_prompt: None,
            mcp_servers: None,
            additional_directories: None,
            meta: None,
        }
    }

    /// Decodes the object once; read every member off the result, since the
    /// prompt's content blocks come with it. Absent is the default.
    #[must_use]
    pub fn uniji(&self) -> SessionForkMeta {
        meta::get(self.meta.as_ref(), key::SESSION_FORK).unwrap_or_default()
    }

    /// Whether a non-empty prompt rides along, read without decoding it.
    #[must_use]
    pub fn prompted(&self) -> bool {
        meta::member(self.meta.as_ref(), key::SESSION_FORK, "prompt")
            .and_then(Value::as_array)
            .is_some_and(|prompt| !prompt.is_empty())
    }

    /// Sets `messageId`, keeping every other member.
    #[must_use]
    pub fn with_message_id(mut self, message_id: impl Into<String>) -> Self {
        let message_id = message_id.into();
        meta::update::<SessionForkMeta>(&mut self.meta, key::SESSION_FORK, |held| {
            held.message_id = Some(message_id);
        });
        self
    }

    /// Sets `prompt`, keeping every other member.
    #[must_use]
    pub fn with_prompt(mut self, prompt: Vec<ContentBlock>) -> Self {
        meta::update::<SessionForkMeta>(&mut self.meta, key::SESSION_FORK, |held| {
            held.prompt = Some(prompt);
        });
        self
    }

    /// Sets the preferred `history`, keeping every other member.
    #[must_use]
    pub fn with_history(mut self, history: ForkHistory) -> Self {
        meta::update::<SessionForkMeta>(&mut self.meta, key::SESSION_FORK, |held| {
            held.history = Some(history);
        });
        self
    }
}

/// `session/resume`'s params: restore a session's context and return it to the
/// active list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ResumeSessionRequest {
    /// The session to resume.
    pub session_id: SessionId,
    /// ACP's replay cursor: what of the transcript to replay as
    /// `session/update`s before answering. Absent replays nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_from: Option<v2::ReplayFrom>,
    /// ACP's starting values, applied before any replay and before the answer.
    #[serde(
        default,
        rename = "configOptions",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub config_options: Vec<InitialSessionConfigOption>,
    /// ACP's system-level instructions, replacing the session's own. Absent and
    /// `null` are the same, and the session keeps what it has.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Box<SystemPrompt>>,
    /// ACP's MCP servers, replacing the session's own. Absent and `null` keep
    /// what it has; a list, empty included, replaces it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<Vec<McpServer>>,
    /// ACP's roots beyond `cwd`, kept or replaced as `mcpServers` is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub additional_directories: Option<Vec<PathBuf>>,
}

/// What a session's agent takes of a client's `mcpServers` and
/// `additionalDirectories`, as ACP v2's `capabilities.session` states it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
// The three are ACP's own members, and a fourth would be a new rule to check.
#[allow(clippy::exhaustive_structs, clippy::struct_excessive_bools)]
pub struct SetupOffer {
    /// `mcp.stdio`.
    pub stdio: bool,
    /// `mcp.http`.
    pub http: bool,
    /// `additionalDirectories`.
    pub additional_directories: bool,
}

impl SetupOffer {
    /// What `session` advertises; absent advertises nothing.
    #[must_use]
    pub fn advertised(session: Option<&SessionCapabilities>) -> Self {
        let Some(session) = session else {
            return Self::default();
        };
        let mcp = session.mcp.as_ref();
        Self {
            stdio: mcp.is_some_and(|mcp| mcp.stdio.is_some()),
            http: mcp.is_some_and(|mcp| mcp.http.is_some()),
            additional_directories: session.additional_directories.is_some(),
        }
    }
}

/// A server's `name`; an unknown transport's when it carries one.
#[must_use]
pub fn mcp_server_name(server: &McpServer) -> Option<&str> {
    match server {
        McpServer::Http(server) => Some(&server.name),
        McpServer::Stdio(server) => Some(&server.name),
        McpServer::Other(server) => server.fields.get("name").and_then(Value::as_str),
        _ => None,
    }
}

fn mcp_transport(server: &McpServer) -> &str {
    match server {
        McpServer::Http(_) => "http",
        McpServer::Stdio(_) => "stdio",
        McpServer::Other(server) => &server.type_,
        _ => "acp",
    }
}

/// Why `servers` are refused by a session whose agent takes `offered` and which
/// already holds servers named `taken`, or `Ok` when every one can be relayed.
///
/// # Errors
///
/// `mcpServerUnsupported` for a transport not offered, `mcpServerNameTaken` for
/// a name in `taken` or given twice, `notAbsolute` for a relative stdio command.
pub fn check_mcp_servers(
    servers: &[McpServer],
    offered: SetupOffer,
    taken: &[&str],
) -> Result<(), RpcError> {
    let mut named: Vec<&str> = taken.to_vec();
    for server in servers {
        let name = mcp_server_name(server).unwrap_or_default();
        let transport = mcp_transport(server);
        let relayable = match server {
            McpServer::Http(_) => offered.http,
            McpServer::Stdio(_) => offered.stdio,
            _ => false,
        };
        if !relayable {
            return Err(RpcError::mcp_server_unsupported(name, transport));
        }
        if let McpServer::Stdio(stdio) = server
            && !stdio.command.0.is_absolute()
        {
            return Err(RpcError::not_absolute(stdio.command.0.display()));
        }
        if named.contains(&name) {
            return Err(RpcError::mcp_server_name_taken(name));
        }
        named.push(name);
    }
    Ok(())
}

/// Why `roots` are refused by a session whose agent takes `offered`, or `Ok`.
///
/// # Errors
///
/// `additionalDirectoriesUnsupported` when roots are named and not offered,
/// `notAbsolute` for a relative one.
pub fn check_additional_directories(
    roots: &[PathBuf],
    offered: SetupOffer,
) -> Result<(), RpcError> {
    if roots.is_empty() {
        return Ok(());
    }
    if !offered.additional_directories {
        return Err(RpcError::additional_directories_unsupported());
    }
    match roots.iter().find(|root| !root.is_absolute()) {
        Some(relative) => Err(RpcError::not_absolute(relative.display())),
        None => Ok(()),
    }
}

/// Why `prompt` is refused by a session whose agent offers `offered`, or `Ok`
/// when it can be applied. Absent always can.
///
/// # Errors
///
/// The `systemPromptUnsupported` refusal when nothing is offered, for a mode not
/// offered, and for an empty `content` or a block other than `text`.
pub fn check_system_prompt(
    prompt: Option<&SystemPrompt>,
    offered: Option<&SessionSystemPromptCapabilities>,
) -> Result<(), RpcError> {
    let Some(prompt) = prompt else {
        return Ok(());
    };
    let Some(offered) = offered else {
        return Err(RpcError::system_prompt_unsupported(
            "this session's agent takes no systemPrompt",
            None,
        ));
    };
    let overrides = offered
        .mode
        .as_ref()
        .is_some_and(|mode| mode.override_.is_some());
    match &prompt.mode {
        SystemPromptMode::Append => {}
        SystemPromptMode::Override if overrides => {}
        mode => {
            let named = serde_json::to_value(mode)
                .ok()
                .and_then(|value| value.as_str().map(str::to_owned))
                .unwrap_or_default();
            return Err(RpcError::system_prompt_unsupported(
                format!("this session's agent does not take a systemPrompt in mode {named}"),
                Some(&named),
            ));
        }
    }
    if prompt.content.is_empty() {
        return Err(RpcError::system_prompt_unsupported(
            "a systemPrompt needs at least one content block",
            None,
        ));
    }
    if !prompt
        .content
        .iter()
        .all(|block| matches!(block, ContentBlock::Text(_)))
    {
        return Err(RpcError::system_prompt_unsupported(
            "a systemPrompt holds text blocks only",
            None,
        ));
    }
    Ok(())
}

/// What a `session/resume` asks to be replayed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
// `Unsupported` already stands for every cursor this version does not know.
#[allow(clippy::exhaustive_enums)]
pub enum Replay {
    /// No `replayFrom`: nothing is replayed.
    Nothing,
    /// The whole transcript, from its first entry.
    FromStart,
    /// A cursor this build does not know, which ACP has the receiver reject
    /// rather than guess where to replay from.
    Unsupported,
}

impl ResumeSessionRequest {
    /// A resume of `session_id` naming nothing else.
    #[must_use]
    pub fn of(session_id: impl Into<SessionId>) -> Self {
        Self {
            session_id: session_id.into(),
            replay_from: None,
            config_options: Vec::new(),
            system_prompt: None,
            mcp_servers: None,
            additional_directories: None,
        }
    }

    /// What `replayFrom` asks for.
    #[must_use]
    pub fn replay(&self) -> Replay {
        match self.replay_from {
            None => Replay::Nothing,
            Some(v2::ReplayFrom::Start(_)) => Replay::FromStart,
            Some(_) => Replay::Unsupported,
        }
    }
}

/// ACP v2's `replay_complete` beside its session's id: the end of the history a
/// `session/resume` with `replayFrom` asked for. The *Session setup* page,
/// § Resuming a session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ReplayCompleteNotification {
    /// The session whose replay ended.
    pub session_id: SessionId,
}

/// A session's slash commands, as they now stand.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionCommandsChangedNotification {
    /// The session whose commands changed.
    pub session_id: SessionId,
    /// ACP's `available_commands_update`, flattened beside `sessionId`.
    #[serde(flatten)]
    pub update: v2::AvailableCommandsUpdate,
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_rewind_capability_says_whether_a_running_turn_stops() {
        let refusing = RewindCapability {
            modes: vec![RewindMode::Conversation],
            during_turn: RewindDuringTurn::Refuse,
        };
        assert_eq!(
            serde_json::to_value(&refusing).expect("encodes"),
            serde_json::json!({"modes": ["conversation"], "duringTurn": "refuse"})
        );
        let stopping: RewindCapability =
            serde_json::from_value(serde_json::json!({"modes": ["files"], "duringTurn": "stop"}))
                .expect("decodes");
        assert_eq!(stopping.during_turn, RewindDuringTurn::Stop);
    }

    use serde_json::json;

    use super::*;
    use crate::meta::key;

    fn row(meta: &serde_json::Value) -> Result<SessionInfo, serde_json::Error> {
        serde_json::from_value(json!({"sessionId": "s", "title": "t", "cwd": "/w", "_meta": meta}))
    }

    fn session_meta(status: &str) -> Value {
        json!({
            "agent": "a", "createdAt": 1, "state": status,
            "capabilities": {}, "promptCapabilities": {},
        })
    }

    #[test]
    fn unijis_members_ride_under_uniji_session() {
        let row = row(&json!({
            "zed.dev/x": 1,
            "sh.uniji/session": session_meta("_sh.uniji/asleep"),
        }))
        .expect("decodes");
        assert_eq!(row.uniji.state, Some(SessionState::Asleep));
        assert_eq!(row.uniji.adapter, "a");
        let wire = serde_json::to_value(&row).expect("encodes");
        assert_eq!(wire["_meta"][key::SESSION]["state"], "_sh.uniji/asleep");
        assert_eq!(
            wire["_meta"]["zed.dev/x"], 1,
            "a key beside sh.uniji/session is kept"
        );
        assert!(wire.get("state").is_none() && wire.get("agent").is_none());
    }

    #[test]
    fn lost_is_unijis_value() {
        let row =
            row(&json!({"sh.uniji/session": session_meta("_sh.uniji/lost")})).expect("decodes");
        assert_eq!(row.uniji.state, Some(SessionState::Lost));
    }

    #[test]
    fn a_row_without_unijis_members_does_not_decode() {
        let bare = json!({"sessionId": "s", "title": "t", "createdAt": 1, "state": "idle"});
        assert!(serde_json::from_value::<SessionInfo>(bare).is_err());
    }

    fn stating(status: Option<&str>) -> SessionInfo {
        let mut meta = session_meta("idle");
        match status {
            Some(status) => meta["state"] = json!(status),
            None => {
                meta.as_object_mut().expect("an object").remove("state");
            }
        }
        row(&json!({"sh.uniji/session": meta})).expect("decodes")
    }

    #[test]
    fn a_pushed_row_with_no_status_travels_without_the_member() {
        let wire = serde_json::to_value(stating(None)).expect("encodes");
        assert_eq!(wire["_meta"][key::SESSION].get("state"), None);
        assert_eq!(*stating(None).status(), SessionState::Idle);
    }

    #[test]
    fn a_listed_row_with_no_status_costs_that_row_only() {
        let rows = [stating(None), stating(Some("running"))];
        let mut listed =
            serde_json::to_value(ListSessionsResponse::new(Vec::new(), 1)).expect("encodes");
        listed["sessions"] = serde_json::to_value(rows).expect("encodes");
        let listed: ListSessionsResponse = serde_json::from_value(listed).expect("decodes");
        assert_eq!(listed.sessions, [stating(Some("running"))]);
    }

    // docs/protocol/session-state.md § Merging a pushed row
    #[test]
    fn a_pushed_row_merges_as_the_table_has_it() {
        const ASLEEP: &str = "_sh.uniji/asleep";
        const LOST: &str = "_sh.uniji/lost";
        let absent_or_unbound = [
            (None, None, "idle"),
            (Some("idle"), None, "idle"),
            (Some("running"), None, "running"),
            (Some("requires_action"), None, "requires_action"),
            (Some(ASLEEP), None, "idle"),
            (Some(LOST), None, "idle"),
            (Some("_later"), None, "idle"),
            (None, Some(ASLEEP), ASLEEP),
            (Some("running"), Some(LOST), LOST),
            (Some(LOST), Some(ASLEEP), ASLEEP),
            (Some("idle"), Some("_later"), "_later"),
        ];
        let either = absent_or_unbound
            .into_iter()
            .flat_map(|(held, pushed, merged)| {
                [true, false].map(|active| (held, pushed, active, merged))
            });
        let bound = [
            (Some("running"), Some("idle"), true, "running"),
            (Some("running"), Some("idle"), false, "idle"),
            (Some("idle"), Some("running"), false, "running"),
            (Some("idle"), Some("requires_action"), true, "idle"),
            (Some(ASLEEP), Some("running"), true, "running"),
            (None, Some("running"), false, "running"),
            (None, Some("running"), true, "running"),
        ];
        for (held, pushed, active, merged) in either.chain(bound) {
            let held = held.map(|held| stating(Some(held)));
            let taken = stating(pushed).pushed_over(held.as_ref(), active);
            assert_eq!(
                taken,
                stating(Some(merged)),
                "{pushed:?} over {held:?}, active: {active}"
            );
        }
    }

    // docs/protocol/session-state.md § Merging a pushed row
    #[test]
    fn a_state_update_moves_a_status_as_the_table_has_it() {
        use TurnState::{Idle, RequiresAction, Running};
        for held in [
            "idle",
            "running",
            "requires_action",
            "_sh.uniji/asleep",
            "_sh.uniji/lost",
        ] {
            let held = stating(Some(held)).status().clone();
            assert_eq!(held.moved_by(Running), SessionState::Running);
            assert_eq!(held.moved_by(RequiresAction), SessionState::RequiresAction);
            let idled = if held.is_bound() {
                SessionState::Idle
            } else {
                held.clone()
            };
            assert_eq!(held.moved_by(Idle), idled);
        }
    }
}

#[cfg(test)]
mod session_params_meta {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_plain_acp_session_new_reads_every_default() {
        let params: NewSessionRequest =
            serde_json::from_value(json!({"cwd": "/w"})).expect("decodes");
        let uniji = params.uniji();
        assert_eq!(uniji.adapter, None);
        assert_eq!(uniji.worktree, None);
        assert!(uniji.notifies());
        assert_eq!(uniji.start_key, None);
    }

    #[test]
    fn adapter_and_worktree_share_one_object() {
        let params = NewSessionRequest::default()
            .with_adapter("a".to_string())
            .with_worktree(NewWorktree {})
            .with_start_key(IdempotencyKey::new("k").expect("a key"))
            .with_notify(false);
        assert_eq!(
            serde_json::to_value(&params).expect("encodes"),
            json!({"_meta": {"sh.uniji/sessionNew": {
                "agent": "a", "worktree": {}, "startKey": "k", "notify": false,
            }}})
        );
    }

    #[test]
    fn a_plain_list_reads_the_sessions_not_archived_without_reread() {
        let params: ListSessionsRequest = serde_json::from_value(json!({})).expect("decodes");
        assert_eq!(params.archived, None);
        assert!(!params.uniji().rereads());
        let asked = ListSessionsRequest::default()
            .archived(SessionArchiveFilter::Only)
            .with_reread(true);
        assert_eq!(
            serde_json::to_value(&asked).expect("encodes"),
            json!({"archived": "only", "_meta": {"sh.uniji/sessionList": {"reread": true}}})
        );
    }

    #[test]
    fn archived_is_sent_only_to_a_server_that_serves_archive() {
        use crate::initialize::{SessionArchiveCapabilities, SessionCapabilities};
        let bare = AgentCapabilities::new();
        let archiving = AgentCapabilities::new()
            .session(SessionCapabilities::new().archive(SessionArchiveCapabilities::new()));
        let asked = |capabilities| {
            ListSessionsRequest::default()
                .archived_if_served(SessionArchiveFilter::Include, capabilities)
                .archived
        };
        assert_eq!(asked(&bare), None);
        assert_eq!(asked(&archiving), Some(SessionArchiveFilter::Include));
    }

    #[test]
    fn a_plain_fork_carries_the_whole_history() {
        let params: ForkSessionRequest =
            serde_json::from_value(json!({"sessionId": "s", "cwd": "/w"})).expect("decodes");
        assert_eq!(params.uniji(), SessionForkMeta::default());
        let cut = params.with_message_id("m");
        assert_eq!(
            serde_json::to_value(&cut).expect("encodes"),
            json!({"sessionId": "s", "cwd": "/w", "_meta": {"sh.uniji/sessionFork": {"messageId": "m"}}})
        );
    }
}

#[cfg(test)]
mod checkout_repo {
    use super::*;

    fn outside_git() -> Checkout {
        Checkout {
            is_git: false,
            ..Checkout::in_repo(String::new())
        }
    }

    #[test]
    fn a_repo_with_nothing_read_is_a_checkout_of_that_repo_alone() {
        assert_eq!(
            Checkout::of(None, Some("app".to_string())),
            Some(Box::new(Checkout::in_repo("app".to_string())))
        );
        assert_eq!(Checkout::of(None, None), None);
    }

    #[test]
    fn a_read_checkout_takes_the_repo_unless_it_is_outside_git() {
        let branch = Checkout {
            branch: Some("main".to_string()),
            repo: None,
            ..Checkout::in_repo(String::new())
        };
        let named = Checkout::of(Some(branch), Some("app".to_string())).expect("a checkout");
        assert_eq!(
            (named.repo.as_deref(), named.branch.as_deref()),
            (Some("app"), Some("main"))
        );
        let outside = Checkout::of(Some(outside_git()), Some("app".to_string()));
        assert_eq!(
            serde_json::to_value(outside).expect("encodes"),
            serde_json::json!({"isGit": false})
        );
    }
}

#[cfg(test)]
mod malformed_session_params_meta {
    use serde_json::json;

    use super::*;
    use crate::session_options::SessionOptionsRequest;

    #[test]
    fn a_fork_names_one_position() {
        let at = decode_fork_session(json!({"sessionId": "s", "cursorId": "before:m1"}))
            .expect("a cursor alone decodes");
        assert_eq!(at.cursor_id, Some(CursorId::new("before:m1")));
        let both = json!({
            "sessionId": "s", "cursorId": "before:m1",
            "_meta": {"sh.uniji/sessionFork": {"messageId": "m2"}},
        });
        assert!(decode_fork_session(both).is_err());
    }

    #[test]
    fn a_null_fork_cursor_forks_as_if_absent() {
        let params =
            decode_fork_session(json!({"sessionId": "s", "cursorId": null})).expect("decodes");
        assert_eq!(params, ForkSessionRequest::new("s"));
    }

    #[test]
    fn a_cursor_named_under_meta_is_not_a_fork_cursor() {
        let params = decode_fork_session(json!({
            "sessionId": "s",
            "_meta": {"sh.uniji/sessionFork": {"messageId": "m"}, "cursorId": "c"},
        }))
        .expect("decodes");
        assert_eq!(params.uniji().message_id.as_deref(), Some("m"));
    }

    #[test]
    fn a_fork_whose_prompt_does_not_decode_is_refused_whole() {
        let wire = json!({"sessionId": "s", "_meta": {"sh.uniji/sessionFork": {
            "messageId": "m", "prompt": [{"type": 3}],
        }}});
        assert!(serde_json::from_value::<ForkSessionRequest>(wire).is_err());
    }

    #[test]
    fn a_start_key_outside_acps_idempotency_key_form_is_refused_whole() {
        let start = |key: String| json!({"_meta": {"sh.uniji/sessionNew": {"startKey": key}}});
        for refused in [String::new(), "k".repeat(256)] {
            assert!(serde_json::from_value::<NewSessionRequest>(start(refused)).is_err());
        }
        let longest: NewSessionRequest =
            serde_json::from_value(start("é".repeat(255))).expect("255 characters decode");
        assert!(longest.uniji().start_key.is_some());
    }

    #[test]
    fn a_new_session_whose_worktree_does_not_decode_is_refused_whole() {
        let wire = json!({"_meta": {"sh.uniji/sessionNew": {"agent": "a", "worktree": "yes", "startKey": "k"}}});
        assert!(serde_json::from_value::<NewSessionRequest>(wire).is_err());
    }

    #[test]
    fn a_list_whose_reread_does_not_decode_is_refused_whole() {
        let wire = json!({"_meta": {"sh.uniji/sessionList": {"reread": "yes"}}});
        assert!(decode_list_sessions(wire).is_err());
    }

    #[test]
    fn an_archived_filter_outside_acps_three_is_refused() {
        for other in ["all", "active", "_recent"] {
            let error = decode_list_sessions(json!({"archived": other})).expect_err("refused");
            assert!(error.to_string().contains("archived"), "{error}");
        }
        assert!(decode_list_sessions(json!({"archived": 3})).is_err());
    }

    #[test]
    fn a_null_archived_filter_is_exclude() {
        let params = decode_list_sessions(json!({"archived": null})).expect("decodes");
        assert_eq!(params, ListSessionsRequest::default());
    }

    #[test]
    fn a_list_cursor_is_refused() {
        let error = decode_list_sessions(json!({"cursor": "c"})).expect_err("refused");
        assert!(error.to_string().contains("cursor"), "{error}");
    }

    #[test]
    fn a_null_list_cursor_asks_for_the_first_page() {
        let params = decode_list_sessions(json!({"cursor": null})).expect("decodes");
        assert_eq!(params, ListSessionsRequest::default());
    }

    #[test]
    fn a_null_list_decodes_as_the_plain_list() {
        let params = decode_list_sessions(Value::Null).expect("decodes");
        assert_eq!(params, ListSessionsRequest::default());
    }

    #[test]
    fn a_preview_whose_starting_values_do_not_decode_is_refused_whole() {
        let wire = json!({"_meta": {"sh.uniji/sessionOptions": {
            "agent": "a", "configOptions": "fast",
        }}});
        assert!(serde_json::from_value::<SessionOptionsRequest>(wire).is_err());
    }

    #[test]
    fn another_vendors_key_is_kept() {
        let wire = json!({"_meta": {"zed.dev/x": 1, "sh.uniji/sessionList": {"reread": true}}});
        let params = decode_list_sessions(wire.clone()).expect("decodes");
        assert!(params.uniji().rereads());
        assert_eq!(serde_json::to_value(&params).expect("encodes"), wire);
    }
}

#[cfg(test)]
mod requests_and_results {
    use super::*;
    use serde_json::json;

    fn system_prompt(value: &Value) -> Option<SystemPrompt> {
        serde_json::from_value::<NewSessionRequest>(json!({"systemPrompt": value}))
            .expect("decodes")
            .system_prompt
            .map(|prompt| *prompt)
    }

    fn offering(value: &Value) -> SessionSystemPromptCapabilities {
        serde_json::from_value(value.clone()).expect("decodes")
    }

    #[test]
    fn a_null_system_prompt_reads_as_absent_on_each_method() {
        assert_eq!(system_prompt(&Value::Null), None);
        let fork: ForkSessionRequest =
            serde_json::from_value(json!({"sessionId": "s", "systemPrompt": null}))
                .expect("decodes");
        assert_eq!(fork.system_prompt, None);
        let resume: ResumeSessionRequest =
            serde_json::from_value(json!({"sessionId": "s", "systemPrompt": null}))
                .expect("decodes");
        assert_eq!(resume.system_prompt, None);
    }

    #[test]
    fn a_system_prompt_is_checked_against_what_the_agent_offers() {
        let append = system_prompt(
            &json!({"mode": "append", "content": [{"type": "text", "text": "be brief"}]}),
        );
        let replace = system_prompt(
            &json!({"mode": "override", "content": [{"type": "text", "text": "be brief"}]}),
        );
        let unknown = system_prompt(
            &json!({"mode": "_x", "content": [{"type": "text", "text": "be brief"}]}),
        );
        let empty = system_prompt(&json!({"mode": "append", "content": []}));
        let image = system_prompt(
            &json!({"mode": "append", "content": [{"type": "image", "data": "", "mimeType": "image/png"}]}),
        );
        let appends = offering(&json!({}));
        let overrides = offering(&json!({"mode": {"override": {}}}));
        let reason =
            |result: Result<(), RpcError>| result.expect_err("refused").reason().map(str::to_owned);

        assert!(check_system_prompt(None, None).is_ok());
        assert!(check_system_prompt(append.as_ref(), Some(&appends)).is_ok());
        assert!(check_system_prompt(replace.as_ref(), Some(&overrides)).is_ok());
        for (prompt, offered) in [
            (&append, None),
            (&replace, Some(&appends)),
            (&unknown, Some(&overrides)),
            (&empty, Some(&overrides)),
            (&image, Some(&overrides)),
        ] {
            assert_eq!(
                reason(check_system_prompt(prompt.as_ref(), offered)).as_deref(),
                Some("systemPromptUnsupported")
            );
        }
    }

    fn servers(value: &Value) -> Vec<McpServer> {
        serde_json::from_value::<NewSessionRequest>(json!({"mcpServers": value}))
            .expect("decodes")
            .mcp_servers
    }

    #[test]
    fn a_client_server_is_checked_against_what_the_agent_takes_and_holds() {
        let http = json!({"type": "http", "name": "docs", "url": "https://x", "headers": []});
        let stdio =
            json!({"type": "stdio", "name": "fs", "command": "/bin/fs", "args": [], "env": []});
        let relative =
            json!({"type": "stdio", "name": "fs", "command": "fs", "args": [], "env": []});
        let sse = json!({"type": "sse", "name": "old", "url": "https://x", "headers": []});
        let both = SetupOffer {
            stdio: true,
            http: true,
            additional_directories: false,
        };
        let stdio_only = SetupOffer {
            stdio: true,
            ..SetupOffer::default()
        };
        let reason =
            |result: Result<(), RpcError>| result.expect_err("refused").reason().map(str::to_owned);

        assert!(check_mcp_servers(&servers(&json!([http, stdio])), both, &["uniji"]).is_ok());
        for (list, offered, taken, refused) in [
            (json!([http]), stdio_only, &[][..], "mcpServerUnsupported"),
            (json!([sse]), both, &[][..], "mcpServerUnsupported"),
            (json!([http]), both, &["docs"][..], "mcpServerNameTaken"),
            (json!([stdio, stdio]), both, &[][..], "mcpServerNameTaken"),
            (json!([relative]), both, &[][..], "notAbsolute"),
        ] {
            assert_eq!(
                reason(check_mcp_servers(&servers(&list), offered, taken)).as_deref(),
                Some(refused),
                "{list}"
            );
        }
    }

    #[test]
    fn roots_are_checked_against_what_the_agent_takes() {
        let takes = SetupOffer {
            additional_directories: true,
            ..SetupOffer::default()
        };
        let roots = [PathBuf::from("/a")];
        assert!(check_additional_directories(&[], SetupOffer::default()).is_ok());
        assert!(check_additional_directories(&roots, takes).is_ok());
        assert_eq!(
            check_additional_directories(&roots, SetupOffer::default())
                .expect_err("refused")
                .reason(),
            Some("additionalDirectoriesUnsupported")
        );
        assert_eq!(
            check_additional_directories(&[PathBuf::from("a")], takes)
                .expect_err("refused")
                .reason(),
            Some("notAbsolute")
        );
    }

    #[test]
    fn a_null_list_on_session_new_reads_as_empty() {
        let params: NewSessionRequest =
            serde_json::from_value(json!({"mcpServers": null, "additionalDirectories": null}))
                .expect("decodes");
        assert_eq!(params.mcp_servers, Vec::new());
        assert_eq!(params.additional_directories, Vec::<PathBuf>::new());
    }

    #[test]
    fn a_resume_tells_an_absent_list_from_an_empty_one() {
        let absent: ResumeSessionRequest =
            serde_json::from_value(json!({"sessionId": "s", "mcpServers": null})).expect("decodes");
        let empty: ResumeSessionRequest = serde_json::from_value(
            json!({"sessionId": "s", "mcpServers": [], "additionalDirectories": []}),
        )
        .expect("decodes");
        assert_eq!(absent.mcp_servers, None);
        assert_eq!(absent.additional_directories, None);
        assert_eq!(empty.mcp_servers, Some(Vec::new()));
        assert_eq!(empty.additional_directories, Some(Vec::new()));
    }

    #[test]
    fn a_replay_cursor_reads_as_start_absent_or_unsupported() {
        let resume =
            |params| serde_json::from_value::<ResumeSessionRequest>(params).expect("decodes");
        assert_eq!(
            resume(json!({"sessionId": "s", "replayFrom": {"type": "start"}})).replay(),
            Replay::FromStart
        );
        assert_eq!(resume(json!({"sessionId": "s"})).replay(), Replay::Nothing);
        assert_eq!(
            resume(json!({"sessionId": "s", "replayFrom": {"type": "later"}})).replay(),
            Replay::Unsupported
        );
    }

    #[test]
    fn a_list_result_carries_seq_under_meta() {
        let listed =
            serde_json::to_value(ListSessionsResponse::new(Vec::new(), 7)).expect("encodes");
        assert_eq!(
            listed,
            json!({"sessions": [], "_meta": {"sh.uniji/sessionList": {"seq": 7}}})
        );
        let partial = ListSessionsResponse::new(Vec::new(), 7).with_partial(true);
        assert_eq!(
            serde_json::to_value(&partial).expect("encodes")["_meta"]["sh.uniji/sessionList"],
            json!({"seq": 7, "partial": true})
        );
    }

    #[test]
    fn a_list_result_without_its_seq_is_refused() {
        for wire in [
            json!({"sessions": []}),
            json!({"sessions": [], "_meta": {"zed.dev/x": 1}}),
            json!({"sessions": [], "_meta": {"sh.uniji/sessionList": {"partial": true}}}),
        ] {
            assert!(serde_json::from_value::<ListSessionsResponse>(wire).is_err());
        }
    }

    #[test]
    fn a_list_result_without_partial_is_whole_and_keeps_other_keys() {
        let wire = json!({
            "sessions": [],
            "_meta": {"sh.uniji/sessionList": {"seq": 7}, "zed.dev/x": 1},
        });
        let listed: ListSessionsResponse = serde_json::from_value(wire.clone()).expect("decodes");
        assert_eq!((listed.seq(), listed.partial()), (7, false));
        assert_eq!(serde_json::to_value(&listed).expect("encodes"), wire);
    }

    #[test]
    fn a_generated_title_is_marked_under_its_own_key() {
        let plain = SetSessionTitleRequest::new("s".to_string(), "t".to_string());
        assert!(!is_generated_title(&plain));
        let generated = generated_title(plain);
        assert_eq!(
            serde_json::to_value(&generated).expect("serializes"),
            json!({"sessionId": "s", "title": "t",
                   "_meta": {"sh.uniji/sessionSetTitle": {"generated": true}}})
        );
        assert!(is_generated_title(&generated));
    }

    #[test]
    fn notify_is_absent_unless_a_client_said_so() {
        assert_eq!(
            serde_json::to_value(NewSessionRequest::default()).expect("serializes"),
            json!({})
        );
        let silent = NewSessionRequest::default().with_notify(false);
        assert_eq!(
            serde_json::to_value(&silent).expect("serializes"),
            json!({"_meta": {"sh.uniji/sessionNew": {"notify": false}}})
        );
    }

    #[test]
    fn a_set_mark_without_a_mark_does_not_decode() {
        assert!(serde_json::from_value::<SetMarkRequest>(json!({"sessionId": "s"})).is_err());
    }

    /// A client predating named adapters calls `new_session` with no params
    /// at all. It must still decode, and mean "the default adapter, wherever
    /// the server runs" — the same contract the old unit-shaped `new_session`
    /// variant carried.
    #[test]
    fn new_session_params_decode_from_nothing() {
        let params: NewSessionRequest =
            serde_json::from_value(json!({})).expect("an empty object is a legal new_session");
        assert_eq!(params.uniji(), SessionNewMeta::default());
        assert_eq!(params.cwd, None);
    }

    #[test]
    fn a_new_worktree_is_asked_for_with_an_empty_object() {
        let params = NewSessionRequest::default().with_worktree(NewWorktree {});
        let wire = serde_json::to_value(&params).expect("serializes");
        assert_eq!(
            wire,
            json!({"_meta": {"sh.uniji/sessionNew": {"worktree": {}}}})
        );
        assert_eq!(
            serde_json::from_value::<NewSessionRequest>(wire).expect("decodes"),
            params
        );
        assert_eq!(
            serde_json::to_value(NewSessionRequest::default()).expect("serializes"),
            json!({})
        );
    }

    #[test]
    fn new_session_params_decode_a_chosen_directory() {
        let params: NewSessionRequest =
            serde_json::from_value(json!({"cwd": "/srv/work"})).expect("decodes");
        assert_eq!(
            params.cwd.as_deref(),
            Some(std::path::Path::new("/srv/work"))
        );
    }

    #[test]
    fn session_setup_members_are_camel_case() {
        let created =
            serde_json::to_value(NewSessionResponse::new("s".to_string())).expect("serializes");
        assert_eq!(created, json!({"sessionId": "s"}));

        let opened = serde_json::to_value(OpenSessionResponse {
            session_id: "s".to_string(),
            transcript: Vec::new(),
            pending_permissions: Vec::new(),
            pending_elicitations: Vec::new(),
            state: SessionState::Idle,
            seq: 0,
            config_options: Vec::new(),
            available_commands: Vec::new(),
            prompt_suggestions: Vec::new(),
            cursors: Vec::new(),
            earlier: None,
        })
        .expect("serializes");
        assert_eq!(opened["sessionId"], "s");
        assert!(opened.get("pendingPermissions").is_some());

        for params in [
            serde_json::to_value(OpenSessionRequest {
                session_id: "s".to_string(),
                limit: None,
            }),
            serde_json::to_value(CloseSessionRequest::new("s".to_string())),
            serde_json::to_value(ResumeSessionRequest {
                system_prompt: None,
                mcp_servers: None,
                additional_directories: None,
                session_id: "s".to_string(),
                replay_from: None,
                config_options: Vec::new(),
            }),
            serde_json::to_value(DeleteSessionRequest::new("s".to_string())),
            serde_json::to_value(SessionDeletedNotification {
                session_id: "s".to_string(),
            }),
        ] {
            assert_eq!(params.expect("serializes"), json!({"sessionId": "s"}));
        }
        assert_eq!(
            serde_json::to_value(SetSessionTitleRequest::new(
                "s".to_string(),
                "t".to_string()
            ))
            .expect("serializes"),
            json!({"sessionId": "s", "title": "t"})
        );
    }

    #[test]
    fn acp_params_decode_and_are_ignored() {
        let new: NewSessionRequest =
            serde_json::from_value(json!({"cwd": "/x", "mcpServers": []})).expect("decodes");
        assert_eq!(new.cwd, Some(PathBuf::from("/x")));
        let resume: ResumeSessionRequest =
            serde_json::from_value(json!({"sessionId": "s", "cwd": "/x", "mcpServers": []}))
                .expect("decodes");
        assert_eq!(resume.session_id, "s");
    }

    fn a_summary() -> SessionInfo {
        serde_json::from_value(serde_json::json!({
            "sessionId": "stub:1:s", "title": "Session 1",
            "_meta": {"sh.uniji/session": {
                "agent": "default", "createdAt": 0, "state": "idle",
                "capabilities": {}, "promptCapabilities": {},
            }},
        }))
        .expect("a row decodes")
    }

    fn archived_summary() -> SessionInfo {
        SessionInfo {
            uniji: SessionInfoMeta {
                archived_at: Some(1),
                ..a_summary().uniji
            },
            ..a_summary()
        }
    }

    #[test]
    fn an_absent_filter_admits_only_rows_not_archived() {
        let plain = ListSessionsRequest::default();
        assert!(plain.admits()(&a_summary()));
        assert!(!plain.admits()(&archived_summary()));
    }

    #[test]
    fn exclude_admits_only_rows_not_archived() {
        let active = ListSessionsRequest::default().archived(SessionArchiveFilter::Exclude);
        assert!(active.admits()(&a_summary()));
        assert!(!active.admits()(&archived_summary()));
    }

    #[test]
    fn include_admits_every_row() {
        let all = ListSessionsRequest::default().archived(SessionArchiveFilter::Include);
        assert!(all.admits()(&a_summary()));
        assert!(all.admits()(&archived_summary()));
    }

    #[test]
    fn a_cwd_admits_only_rows_working_there() {
        let at = |cwd: Option<&str>| SessionInfo {
            cwd: cwd.map(PathBuf::from),
            ..a_summary()
        };
        let here: ListSessionsRequest =
            serde_json::from_value(json!({"cwd": "/work/app"})).expect("decodes");
        assert!(here.admits()(&at(Some("/work/app"))));
        assert!(!here.admits()(&at(Some("/work/other"))));
        assert!(!here.admits()(&at(None)));
        assert!(ListSessionsRequest::default().admits()(&at(None)));
    }

    // docs/protocol/session-setup.md § Listing sessions
    #[test]
    fn a_cwd_matches_by_component_and_resolves_nothing() {
        let matching = |asked: &str, row: &str| {
            ListSessionsRequest::new()
                .cwd(PathBuf::from(asked))
                .admits()(&SessionInfo {
                cwd: Some(PathBuf::from(row)),
                ..a_summary()
            })
        };
        for same in ["/work/app", "/work/app/", "/work//app", "/work/./app"] {
            assert!(matching(same, "/work/app"), "{same}");
            assert!(matching("/work/app", same), "{same}");
        }
        for other in ["/work", "/work/app/src", "/work/App", "/work/lib/../app"] {
            assert!(!matching("/work/app", other), "{other}");
            assert!(!matching(other, "/work/app"), "{other}");
        }
    }

    #[test]
    fn a_cwd_narrows_together_with_the_filter() {
        let open_here = ListSessionsRequest::new()
            .cwd(PathBuf::from("/work/app"))
            .archived(SessionArchiveFilter::Exclude);
        let here = |summary: SessionInfo| SessionInfo {
            cwd: Some(PathBuf::from("/work/app")),
            ..summary
        };
        assert!(open_here.admits()(&here(a_summary())));
        assert!(!open_here.admits()(&here(archived_summary())));
    }

    #[test]
    fn only_admits_only_archived_rows() {
        let closed = ListSessionsRequest::default().archived(SessionArchiveFilter::Only);
        assert!(!closed.admits()(&a_summary()));
        assert!(closed.admits()(&archived_summary()));
        let filter: ListSessionsRequest =
            serde_json::from_value(json!({"archived": "only"})).expect("decodes");
        assert_eq!(filter, closed);
    }

    #[test]
    fn archived_at_is_emitted_as_null_and_read_absent_as_null() {
        let value = serde_json::to_value(a_summary()).expect("serializes");
        let session = &value["_meta"]["sh.uniji/session"];
        assert!(session.get("archivedAt").is_some_and(Value::is_null));
        let mut object = value.clone();
        object["_meta"]["sh.uniji/session"]
            .as_object_mut()
            .expect("an object")
            .remove("archivedAt");
        let decoded: SessionInfo = serde_json::from_value(object).expect("decodes");
        assert_eq!(decoded.uniji.archived_at, None);
    }

    #[test]
    fn usage_is_emitted_as_null_and_read_absent_as_null() {
        let value = serde_json::to_value(a_summary()).expect("serializes");
        let session = &value["_meta"]["sh.uniji/session"];
        assert!(session.get("usage").is_some_and(Value::is_null));
        let mut object = value.clone();
        object["_meta"]["sh.uniji/session"]
            .as_object_mut()
            .expect("an object")
            .remove("usage");
        let decoded: SessionInfo = serde_json::from_value(object).expect("decodes");
        assert_eq!(decoded.uniji.usage, None);
    }

    fn compact_command() -> v2::AvailableCommand {
        v2::AvailableCommand::Command(
            v2::Command::new("compact", "Summarise the conversation").input(
                v2::AvailableCommandInput::Text(v2::TextCommandInput::new("focus on")),
            ),
        )
    }

    #[test]
    fn an_open_carries_prompt_suggestions_only_when_present() {
        let bare = json!({
            "sessionId": "s", "transcript": [], "pendingPermissions": [],
            "pendingElicitations": [], "state": "idle", "seq": 0,
        });
        let opened: OpenSessionResponse = serde_json::from_value(bare).expect("decodes");
        assert_eq!(opened.prompt_suggestions, Vec::<PromptSuggestion>::new());
        assert!(
            serde_json::to_value(&opened)
                .expect("encodes")
                .get("promptSuggestions")
                .is_none()
        );
    }

    #[test]
    fn setup_results_carry_available_commands_only_when_present() {
        let created = |commands: Vec<v2::AvailableCommand>| {
            NewSessionResponse::new("s".to_string()).available_commands(commands)
        };
        let opened = |commands: Vec<v2::AvailableCommand>| OpenSessionResponse {
            session_id: "s".to_string(),
            transcript: Vec::new(),
            pending_permissions: Vec::new(),
            pending_elicitations: Vec::new(),
            state: SessionState::Idle,
            seq: 0,
            config_options: Vec::new(),
            available_commands: commands,
            prompt_suggestions: Vec::new(),
            cursors: Vec::new(),
            earlier: None,
        };
        let resumed = |commands: Vec<v2::AvailableCommand>| {
            ResumeSessionResponse::new().available_commands(commands)
        };

        let full = [
            serde_json::to_value(created(vec![compact_command()])).expect("serializes"),
            serde_json::to_value(opened(vec![compact_command()])).expect("serializes"),
            serde_json::to_value(resumed(vec![compact_command()])).expect("serializes"),
        ];
        for value in &full {
            assert_eq!(value["availableCommands"][0]["name"], "compact");
        }
        assert_eq!(
            serde_json::from_value::<NewSessionResponse>(full[0].clone())
                .expect("decodes")
                .available_commands,
            vec![compact_command()]
        );

        let empty = [
            serde_json::to_value(created(Vec::new())).expect("serializes"),
            serde_json::to_value(opened(Vec::new())).expect("serializes"),
            serde_json::to_value(resumed(Vec::new())).expect("serializes"),
        ];
        for value in &empty {
            assert!(value.get("availableCommands").is_none());
        }
        assert_eq!(
            serde_json::from_value::<NewSessionResponse>(empty[0].clone()).expect("decodes"),
            created(Vec::new())
        );
        assert_eq!(
            serde_json::from_value::<OpenSessionResponse>(empty[1].clone()).expect("decodes"),
            opened(Vec::new())
        );
        assert_eq!(
            serde_json::from_value::<ResumeSessionResponse>(empty[2].clone()).expect("decodes"),
            resumed(Vec::new())
        );
    }
}
