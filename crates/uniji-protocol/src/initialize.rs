//! `initialize`, the first request on every connection, and the capabilities
//! it exchanges. The protocol specification's *Initialization* page states the
//! rules.
//!
//! The frames are ACP's `InitializeRequest` and `InitializeResponse`: what
//! Uniji adds sits in their `_meta` under [`key::INITIALIZE`], and Uniji's
//! capabilities in `capabilities._meta`.

use std::fmt;

pub use agent_client_protocol_schema::ProtocolVersion;
#[cfg(test)]
use agent_client_protocol_schema::v2::PromptCapabilities;
pub use agent_client_protocol_schema::v2::{
    AgentCapabilities, ClientCapabilities, InitializeRequest, InitializeResponse,
    SessionArchiveCapabilities, SessionCapabilities, SessionDeleteCapabilities,
    SessionForkCapabilities, SessionOptionsCapabilities, SessionTitleCapabilities,
};
use agent_client_protocol_schema::v2::{ClientSessionCapabilities, PromptSuggestionsCapabilities};
pub use agent_client_protocol_schema::v2::{Icon, Implementation};
#[cfg(test)]
use agent_client_protocol_schema::v2::{
    PromptEmbeddedContextCapabilities, PromptImageCapabilities,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::backend::AdvertisedBackend;
use crate::envelope::RpcError;
use crate::meta::{self, key};
pub use crate::version::UnijiVersion;

/// The Uniji protocol version this build speaks; while it is 0.1, a break moves only the patch.
#[must_use]
pub const fn protocol_version() -> UnijiVersion {
    UnijiVersion::new(0, 1, 2)
}

/// The ACP protocol version a server answers.
pub const ACP_PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V2;

/// An open `_meta` map.
pub type Meta = Map<String, Value>;

/// What a caller adds to `initialize`, under [`key::INITIALIZE`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct InitializeRequestMeta {
    /// The Uniji protocol version the caller speaks; absent means none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<UnijiVersion>,
}

/// Uniji's members of ACP's `initialize` request, under [`key::INITIALIZE`].
pub trait InitializeRequestExt {
    /// A Uniji peer's `initialize`, declaring the transcript.
    #[must_use]
    fn uniji_client(info: Implementation) -> Self;

    /// This `initialize`, also declaring ACP's `elicitation.url`.
    #[must_use]
    fn showing_urls(self) -> Self;

    /// The caller's members; an absent or undecodable object reads as an ACP client's.
    #[must_use]
    fn uniji(&self) -> InitializeRequestMeta;

    /// Whether the caller's members are present and decode: false for an ACP client.
    #[must_use]
    fn declares_uniji(&self) -> bool;

    /// The declared Uniji version, or this build's.
    #[must_use]
    fn version_or_ours(&self) -> UnijiVersion {
        self.uniji().version.unwrap_or_else(protocol_version)
    }
}

impl InitializeRequestExt for InitializeRequest {
    fn uniji_client(info: Implementation) -> Self {
        let capabilities = ClientCapabilities::new()
            .session(
                ClientSessionCapabilities::new()
                    .prompt_suggestions(PromptSuggestionsCapabilities::new()),
            )
            .elicitation(
                agent_client_protocol_schema::v2::ElicitationCapabilities::new()
                    .form(agent_client_protocol_schema::v2::ElicitationFormCapabilities::new()),
            );
        let mut held = None;
        meta::put(
            &mut held,
            key::INITIALIZE,
            &InitializeRequestMeta {
                version: Some(protocol_version()),
            },
        );
        Self::new(ACP_PROTOCOL_VERSION, info)
            .capabilities(capabilities)
            .meta(held)
    }

    fn showing_urls(mut self) -> Self {
        let elicitation = self.capabilities.elicitation.take().unwrap_or_default();
        self.capabilities.elicitation = Some(
            elicitation.url(agent_client_protocol_schema::v2::ElicitationUrlCapabilities::new()),
        );
        self
    }

    fn uniji(&self) -> InitializeRequestMeta {
        meta::get(self.meta.as_ref(), key::INITIALIZE).unwrap_or_default()
    }

    fn declares_uniji(&self) -> bool {
        meta::get::<InitializeRequestMeta>(self.meta.as_ref(), key::INITIALIZE).is_some()
    }
}

/// The `initialize` request in `params`, its ACP version read before anything else.
///
/// # Errors
///
/// `INVALID_PARAMS` when `protocolVersion` is missing or malformed, or when a request at
/// [`ACP_PROTOCOL_VERSION`] does not decode, and `UNSUPPORTED_ACP_VERSION` below it.
pub fn read_request(params: Value) -> Result<InitializeRequest, RpcError> {
    let requested = requested_version(&params)?;
    if requested < ACP_PROTOCOL_VERSION {
        return Err(RpcError::unsupported_acp_version(
            requested,
            &[ACP_PROTOCOL_VERSION],
        ));
    }
    let params = if requested > ACP_PROTOCOL_VERSION {
        without_unreadable_info(params)
    } else {
        params
    };
    serde_json::from_value(params).map_err(|error| RpcError::invalid_params(error.to_string()))
}

fn requested_version(params: &Value) -> Result<ProtocolVersion, RpcError> {
    let sent = params
        .get("protocolVersion")
        .ok_or_else(|| RpcError::invalid_params("missing field `protocolVersion`"))?;
    ProtocolVersion::deserialize(sent)
        .map_err(|error| RpcError::invalid_params(format!("`protocolVersion`: {error}")))
}

/// `info` is the one required member, so the one an unread version could fail on.
fn without_unreadable_info(mut params: Value) -> Value {
    if Implementation::deserialize(&params["info"]).is_err() {
        params["info"] = json!({"name": "unknown", "version": "unknown"});
    }
    params
}

/// What a server adds to `initialize`'s result, under [`key::INITIALIZE`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct InitializeResponseMeta {
    /// The agreed Uniji version, or the server's own when the caller sent none.
    pub version: UnijiVersion,
}

/// Uniji's members of ACP's `initialize` response, under [`key::INITIALIZE`].
pub trait InitializeResponseExt {
    /// A response at [`ACP_PROTOCOL_VERSION`] carrying `uniji`.
    #[must_use]
    fn uniji_server(
        info: Implementation,
        capabilities: AgentCapabilities,
        uniji: &InitializeResponseMeta,
    ) -> Self;

    /// The server's members; `None` when absent or undecodable.
    #[must_use]
    fn uniji(&self) -> Option<InitializeResponseMeta>;
}

impl InitializeResponseExt for InitializeResponse {
    fn uniji_server(
        info: Implementation,
        capabilities: AgentCapabilities,
        uniji: &InitializeResponseMeta,
    ) -> Self {
        let mut held = None;
        meta::put(&mut held, key::INITIALIZE, uniji);
        Self::new(ACP_PROTOCOL_VERSION, info)
            .capabilities(capabilities)
            .meta(held)
    }

    fn uniji(&self) -> Option<InitializeResponseMeta> {
        meta::get(self.meta.as_ref(), key::INITIALIZE)
    }
}

/// A caller declared a Uniji protocol version this build cannot speak.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionMismatch {
    /// The caller's version.
    pub caller: UnijiVersion,
    /// This build's.
    pub server: UnijiVersion,
}

impl fmt::Display for VersionMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "incompatible protocol version: caller speaks {}, this server speaks {}",
            self.caller, self.server
        )
    }
}

impl std::error::Error for VersionMismatch {}

impl From<VersionMismatch> for RpcError {
    fn from(mismatch: VersionMismatch) -> Self {
        Self::unsupported_protocol_version(mismatch.to_string())
    }
}

/// The version both sides speak, by [`UnijiVersion::common`].
///
/// # Errors
///
/// Versions that cannot speak to each other, never silently accepted.
pub fn negotiate(
    caller: UnijiVersion,
    server: UnijiVersion,
) -> Result<UnijiVersion, VersionMismatch> {
    caller
        .common(server)
        .ok_or(VersionMismatch { caller, server })
}

/// One agent a server runs, as advertised under [`key::AGENTS`]; the first available is the default.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AdvertisedAgent {
    /// What a session is asked for by.
    pub name: String,
    /// The command line that starts it.
    pub command: String,
    /// Absent reads `true`.
    #[serde(default = "available_by_default", skip_serializing_if = "is_true")]
    pub available: bool,
    /// What the person can do to make an unavailable agent run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remedy: Option<String>,
    /// What a reader is shown; `name` stays what a session is asked for by.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// The agent's own pictures, ACP's `Icon`s, each `src` a `uniji://media/` uri a client fetches.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub icons: Vec<Icon>,
    /// The id of the backend it runs on, one of those under [`key::BACKENDS`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
}

impl AdvertisedAgent {
    /// An agent that can run.
    pub fn new(name: impl Into<String>, command: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            command: command.into(),
            available: true,
            remedy: None,
            label: None,
            icons: Vec::new(),
            backend: None,
        }
    }

    /// An agent advertised so a client can say why it cannot run.
    pub fn unavailable(
        name: impl Into<String>,
        command: impl Into<String>,
        remedy: Option<String>,
    ) -> Self {
        Self {
            available: false,
            remedy,
            ..Self::new(name, command)
        }
    }
}

fn available_by_default() -> bool {
    true
}

// serde's `skip_serializing_if` passes a reference.
#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_true(value: &bool) -> bool {
    *value
}

/// What a server advertises about subscriptions, under [`key::SUBSCRIPTIONS`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SubscriptionsCapability {
    /// The topic shapes served, as prefixes a client matches on: `session:`, `sessions`,
    /// `accounts`, `auth`.
    pub topics: Vec<String>,
}

/// `_sh.uniji/file/upload`'s limit, under [`key::UPLOAD`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct UploadCapability {
    /// In bytes before base64.
    pub max_size: u64,
}

/// The server this one reaches its agents through, under [`key::UPSTREAM`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpstreamCapability {
    /// The protocol the upstream speaks.
    pub name: String,
    /// The upstream server's own version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// The machine the upstream runs on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
}

/// `_sh.uniji/file/fetch`'s limit, under [`key::FETCH`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct FetchCapability {
    /// The largest file a whole fetch returns, in bytes before base64.
    pub max_size: u64,
    /// Present when a fetch reads a file in a browsable root by its path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paths: Option<FetchPathsCapability>,
}

impl FetchCapability {
    /// Fetches of the links the server issued, and of no path.
    #[must_use]
    pub fn links(max_size: u64) -> Self {
        Self {
            max_size,
            paths: None,
        }
    }

    /// The same, and of a path in a browsable root.
    #[must_use]
    pub fn with_paths(mut self) -> Self {
        self.paths = Some(FetchPathsCapability {});
        self
    }
}

/// Reads by path, under `sh.uniji/fetch`'s `paths`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FetchPathsCapability {}

/// Account reporting, under [`key::ACCOUNTS`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AccountsCapability {
    /// Absent on a server reporting the logins its own sessions run under.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<AccountsRole>,
}

impl AccountsCapability {
    /// A server that serves accounts and no sessions.
    #[must_use]
    pub fn usage() -> Self {
        Self {
            role: Some(AccountsRole::Usage),
        }
    }
}

/// What a server that serves push bounds, under [`key::PUSH`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PushCapability {
    /// The version of what serves push for the server, when that is not the server itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// The most bindings the server holds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bindings: Option<u64>,
    /// The longest `pushUrl` it takes, in bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_push_url: Option<u64>,
    /// The longest `sendToken` it takes, in bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_send_token: Option<u64>,
}

/// Whose accounts a server reports, under `sh.uniji/accounts`'s `role`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum AccountsRole {
    /// Serves accounts and no sessions; an account from a server that runs sessions wins over its
    /// for the same provider.
    Usage,
    /// A role this build does not know.
    #[serde(untagged)]
    Other(String),
}

/// What a server serves of `session/options`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SessionOptionsSupport {
    /// ACP's `capabilities.session.options`: `session/options` is served and
    /// `session/new` takes `configOptions`.
    pub preview: bool,
    /// [`key::SESSION_OPTIONS`]: a preview takes an adapter and starting values.
    pub starting_values: bool,
}

/// A mark `_sh.uniji/session/set_mark` takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum MarkKind {
    /// `pinned`.
    Pinned,
    /// `set_aside`.
    SetAside,
}

/// The marks a server holds, under [`key::MARK`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MarkCapability {
    /// Each a mark `_sh.uniji/session/set_mark` takes; one this build does not know is ignored.
    pub marks: Vec<String>,
}

/// The `_meta` of ACP's client and agent capabilities, where Uniji's sit.
pub trait CapabilitiesExt {
    /// The capabilities' `_meta`.
    fn capabilities_meta(&self) -> Option<&Meta>;

    /// The capabilities' `_meta`, to write.
    fn capabilities_meta_mut(&mut self) -> &mut Option<Meta>;

    /// One of Uniji's capabilities; absent or undecodable reads as `None`.
    #[must_use]
    fn capability<T: serde::de::DeserializeOwned>(&self, key: &str) -> Option<T> {
        meta::get(self.capabilities_meta(), key)
    }

    /// Whether one of Uniji's capabilities is declared, as an object.
    #[must_use]
    fn declared(&self, key: &str) -> bool {
        self.capability::<Value>(key)
            .is_some_and(|value| value.is_object())
    }

    /// Declares one of Uniji's capabilities.
    fn declare(&mut self, key: &str, value: Value) {
        self.capabilities_meta_mut()
            .get_or_insert_with(Map::new)
            .insert(key.to_string(), value);
    }
}

impl CapabilitiesExt for AgentCapabilities {
    fn capabilities_meta(&self) -> Option<&Meta> {
        self.meta.as_ref()
    }

    fn capabilities_meta_mut(&mut self) -> &mut Option<Meta> {
        &mut self.meta
    }
}

impl CapabilitiesExt for ClientCapabilities {
    fn capabilities_meta(&self) -> Option<&Meta> {
        self.meta.as_ref()
    }

    fn capabilities_meta_mut(&mut self) -> &mut Option<Meta> {
        &mut self.meta
    }
}

/// What a Uniji server reads of a caller's capabilities.
pub trait ClientCapabilitiesExt: CapabilitiesExt {
    /// Whether the caller offers prompt suggestions, as ACP's draft client capability says.
    #[must_use]
    fn declares_prompt_suggestions(&self) -> bool;

    /// Whether the caller applies a rewind, as ACP's draft client capability says: only such a
    /// caller is sent `session_rewound`, or a cursor carrying `capabilities.rewind`.
    #[must_use]
    fn declares_rewind(&self) -> bool;

    /// Whether the caller shows form elicitations, ACP's `elicitation.form`: only such a caller
    /// is sent `elicitation/create`.
    #[must_use]
    fn declares_forms(&self) -> bool;

    /// Whether the caller shows URL elicitations, ACP's `elicitation.url`: only such a caller is
    /// sent a URL `elicitation/create`.
    #[must_use]
    fn declares_urls(&self) -> bool;
}

impl ClientCapabilitiesExt for ClientCapabilities {
    fn declares_prompt_suggestions(&self) -> bool {
        self.session
            .as_ref()
            .is_some_and(|session| session.prompt_suggestions.is_some())
    }

    fn declares_rewind(&self) -> bool {
        self.session
            .as_ref()
            .is_some_and(|session| session.rewind.is_some())
    }

    fn declares_forms(&self) -> bool {
        self.elicitation
            .as_ref()
            .is_some_and(|elicitation| elicitation.form.is_some())
    }

    fn declares_urls(&self) -> bool {
        self.elicitation
            .as_ref()
            .is_some_and(|elicitation| elicitation.url.is_some())
    }
}

/// Uniji's capabilities in a server's `capabilities._meta`, and ACP's session
/// capabilities beside them.
pub trait AgentCapabilitiesExt: CapabilitiesExt {
    /// Adds `other`'s capabilities: ACP's members replace, and Uniji's are
    /// declared one by one so neither set's `_meta` hides the other's.
    fn extend(&mut self, other: AgentCapabilities);

    /// The adapters under [`key::AGENTS`]; absent or undecodable reads as none.
    #[must_use]
    fn adapters(&self) -> Vec<AdvertisedAgent>;

    /// The backends under [`key::BACKENDS`]; absent or undecodable reads as none.
    #[must_use]
    fn backends(&self) -> Vec<AdvertisedBackend>;

    /// The server host's home, under [`key::HOME`].
    #[must_use]
    fn home(&self) -> Option<String>;

    /// Where a `session/new` naming no `cwd` runs, under [`key::DEFAULT_CWD`].
    #[must_use]
    fn default_cwd(&self) -> Option<String>;

    /// What `_sh.uniji/subscribe` serves; `None` means broadcast only.
    #[must_use]
    fn subscriptions(&self) -> Option<SubscriptionsCapability>;

    /// Whether and how much the server stores.
    #[must_use]
    fn upload(&self) -> Option<UploadCapability>;

    /// What the server's upstream said it is.
    #[must_use]
    fn upstream(&self) -> Option<UpstreamCapability>;

    /// Whether and how much the server returns.
    #[must_use]
    fn fetch(&self) -> Option<FetchCapability>;

    /// Whether the server reports accounts.
    #[must_use]
    fn accounts(&self) -> Option<AccountsCapability>;

    /// What the server serves of `session/options`.
    #[must_use]
    fn session_options(&self) -> SessionOptionsSupport;

    /// Whether the server serves `_sh.uniji/directory/list`.
    #[must_use]
    fn directories(&self) -> bool;

    /// Whether the server serves `_sh.uniji/agent/list`.
    #[must_use]
    fn adapter_list(&self) -> bool;

    /// Whether the server serves `_sh.uniji/push/register` and `_sh.uniji/client/presence`, and
    /// what it bounds.
    #[must_use]
    fn push(&self) -> Option<PushCapability>;

    /// ACP's session capabilities; absent or undecodable reads as none.
    #[must_use]
    fn session_capabilities(&self) -> SessionCapabilities;
}

impl AgentCapabilitiesExt for AgentCapabilities {
    fn extend(&mut self, other: AgentCapabilities) {
        if other.session.is_some() {
            self.session = other.session;
        }
        if other.auth.is_some() {
            self.auth = other.auth;
        }
        for (key, value) in other.meta.into_iter().flatten() {
            self.declare(&key, value);
        }
    }

    fn adapters(&self) -> Vec<AdvertisedAgent> {
        self.capability(key::AGENTS).unwrap_or_default()
    }

    fn backends(&self) -> Vec<AdvertisedBackend> {
        self.capability(key::BACKENDS).unwrap_or_default()
    }

    fn home(&self) -> Option<String> {
        self.capability(key::HOME)
    }

    fn default_cwd(&self) -> Option<String> {
        self.capability(key::DEFAULT_CWD)
    }

    fn subscriptions(&self) -> Option<SubscriptionsCapability> {
        self.capability(key::SUBSCRIPTIONS)
    }

    fn upload(&self) -> Option<UploadCapability> {
        self.capability(key::UPLOAD)
    }

    fn upstream(&self) -> Option<UpstreamCapability> {
        self.capability(key::UPSTREAM)
    }

    fn fetch(&self) -> Option<FetchCapability> {
        self.capability(key::FETCH)
    }

    fn accounts(&self) -> Option<AccountsCapability> {
        self.capability(key::ACCOUNTS)
    }

    fn session_options(&self) -> SessionOptionsSupport {
        let session = self.session_capabilities();
        SessionOptionsSupport {
            preview: session.options.is_some(),
            starting_values: session.declares(key::SESSION_OPTIONS),
        }
    }

    fn directories(&self) -> bool {
        self.declared(key::DIRECTORIES)
    }

    fn adapter_list(&self) -> bool {
        self.declared(key::AGENT_LIST)
    }

    fn push(&self) -> Option<PushCapability> {
        self.capability(key::PUSH)
    }

    fn session_capabilities(&self) -> SessionCapabilities {
        self.session.clone().unwrap_or_default()
    }
}

/// Uniji's members of ACP's session capabilities, in their `_meta`: [`key::WORKTREE`],
/// [`key::START_KEY`], [`key::PAGE`], [`key::MARK`], [`key::ATTENTION`],
/// [`key::PENDING_ARCHIVE`] and [`key::SESSION_OPTIONS`].
pub trait SessionCapabilitiesExt {
    /// Declares one of Uniji's parameterless session capabilities.
    #[must_use]
    fn with(self, name: &str) -> Self;

    /// Declares the marks `_sh.uniji/session/set_mark` takes.
    #[must_use]
    fn with_marks(self, marks: &[MarkKind]) -> Self;

    /// Whether one of Uniji's session capabilities is declared.
    #[must_use]
    fn declares(&self, name: &str) -> bool;

    /// `session/new` takes a worktree.
    #[must_use]
    fn worktree(&self) -> bool;

    /// `session/new` reclaims a start.
    #[must_use]
    fn start_key(&self) -> bool;

    /// `_sh.uniji/session/open` takes a `limit` and `_sh.uniji/session/page` is served.
    #[must_use]
    fn page(&self) -> bool;

    /// `session/archive` takes `force`, and the server runs the guards of
    /// `PreArchive`.
    #[must_use]
    fn archive_force(&self) -> bool;

    /// `session/set_title` with no `title` generates one.
    #[must_use]
    fn generate_title(&self) -> bool;

    /// `_sh.uniji/session/set_parent` is served.
    #[must_use]
    fn set_parent(&self) -> bool;

    /// `_sh.uniji/session/dismiss_attention` is served.
    #[must_use]
    fn attention(&self) -> bool;

    /// A row carries `pendingArchive`, and `_sh.uniji/session/disarm_archive` is served.
    #[must_use]
    fn pending_archive(&self) -> bool;

    /// The known marks `_sh.uniji/session/set_mark` takes.
    #[must_use]
    fn marks(&self) -> Vec<MarkKind>;
}

impl SessionCapabilitiesExt for SessionCapabilities {
    fn with(mut self, name: &str) -> Self {
        meta::put(&mut self.meta, name, &Map::new());
        self
    }

    fn with_marks(mut self, marks: &[MarkKind]) -> Self {
        let marks = marks
            .iter()
            .filter_map(|mark| serde_json::to_value(mark).ok()?.as_str().map(str::to_owned))
            .collect();
        meta::put(&mut self.meta, key::MARK, &MarkCapability { marks });
        self
    }

    fn declares(&self, name: &str) -> bool {
        meta::get::<Value>(self.meta.as_ref(), name).is_some_and(|value| value.is_object())
    }

    fn worktree(&self) -> bool {
        self.declares(key::WORKTREE)
    }

    fn start_key(&self) -> bool {
        self.declares(key::START_KEY)
    }

    fn page(&self) -> bool {
        self.declares(key::PAGE)
    }

    fn archive_force(&self) -> bool {
        self.declares(key::ARCHIVE_FORCE)
    }

    fn generate_title(&self) -> bool {
        self.declares(key::GENERATE_TITLE)
    }

    fn set_parent(&self) -> bool {
        self.declares(key::PARENT)
    }

    fn attention(&self) -> bool {
        self.declares(key::ATTENTION)
    }

    fn pending_archive(&self) -> bool {
        self.declares(key::PENDING_ARCHIVE)
    }

    fn marks(&self) -> Vec<MarkKind> {
        meta::get::<MarkCapability>(self.meta.as_ref(), key::MARK)
            .unwrap_or_default()
            .marks
            .into_iter()
            .filter_map(|mark| serde_json::from_value(Value::String(mark)).ok())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_client_protocol_schema::v2;

    fn caps(value: Value) -> AgentCapabilities {
        serde_json::from_value(value).unwrap_or_default()
    }

    fn client(value: Value) -> ClientCapabilities {
        serde_json::from_value(value).unwrap_or_default()
    }

    fn every_capability() -> AgentCapabilities {
        let session = SessionCapabilities::new()
            .prompt(PromptCapabilities::new().image(PromptImageCapabilities::new()))
            .delete(SessionDeleteCapabilities::new())
            .archive(SessionArchiveCapabilities::new())
            .title(SessionTitleCapabilities::new())
            .options(SessionOptionsCapabilities::new())
            .with(key::WORKTREE)
            .with(key::START_KEY)
            .with(key::PAGE)
            .with(key::ARCHIVE_FORCE)
            .with(key::ATTENTION)
            .with(key::PENDING_ARCHIVE)
            .with(key::GENERATE_TITLE)
            .with_marks(&[MarkKind::Pinned, MarkKind::SetAside]);
        let mut capabilities = AgentCapabilities::new().session(session);
        for (name, value) in [
            (
                key::AGENTS,
                json!([{"name": "agent-a", "command": "agent-a-acp"}]),
            ),
            (key::AGENT_LIST, json!({})),
            (key::HOME, json!("/home/someone")),
            (key::DEFAULT_CWD, json!("/home/someone/work")),
            (key::PUSH, json!({})),
            (key::UPLOAD, json!({"maxSize": 1})),
        ] {
            capabilities.declare(name, value);
        }
        capabilities
    }

    fn result(capabilities: AgentCapabilities) -> InitializeResponse {
        InitializeResponse::uniji_server(
            Implementation::new("example-server", "0.4.0"),
            capabilities,
            &InitializeResponseMeta {
                version: protocol_version(),
            },
        )
    }

    #[test]
    fn new_declares_prompt_suggestions_as_acp_has_them() {
        let params = InitializeRequest::uniji_client(Implementation::new("t", "0"));
        assert!(params.capabilities.declares_prompt_suggestions());
        assert_eq!(
            serde_json::to_value(&params.capabilities).unwrap_or_default()["session"],
            json!({"promptSuggestions": {}})
        );
        assert!(!client(json!({"session": {}})).declares_prompt_suggestions());
        assert!(
            !client(json!({"session": {"promptSuggestions": null}})).declares_prompt_suggestions()
        );
    }

    #[test]
    fn only_a_client_declaring_session_rewind_hears_one() {
        assert!(client(json!({"session": {"rewind": {}}})).declares_rewind());
        for silent in [
            json!({"session": {"rewind": null}}),
            json!({"session": {}}),
            json!({}),
        ] {
            assert!(!client(silent.clone()).declares_rewind(), "{silent}");
        }
    }

    const fn v(major: u16, minor: u16, patch: u16) -> UnijiVersion {
        UnijiVersion::new(major, minor, patch)
    }

    #[test]
    fn under_0x_negotiates_a_peer_on_the_same_minor() {
        assert_eq!(negotiate(v(0, 1, 2), v(0, 1, 0)).ok(), Some(v(0, 1, 0)));
    }

    #[test]
    fn under_0x_refuses_another_minor_as_it_refuses_another_major() {
        for (caller, server) in [(v(0, 2, 0), v(0, 1, 0)), (v(1, 0, 0), v(0, 1, 0))] {
            let Err(mismatch) = negotiate(caller, server) else {
                panic!("{caller} and {server} are not negotiable");
            };
            assert_eq!((mismatch.caller, mismatch.server), (caller, server));
            assert_eq!(
                RpcError::from(mismatch).code,
                crate::error_code::UNSUPPORTED_PROTOCOL_VERSION
            );
        }
    }

    #[test]
    fn the_protocol_version_is_the_0_1_2_draft() {
        assert_eq!(protocol_version(), v(0, 1, 2));
        assert!(protocol_version().is_draft());
    }

    fn declaring(uniji: &Value) -> InitializeRequest {
        serde_json::from_value(json!({
            "protocolVersion": 2,
            "info": {"name": "zed", "version": "0.200.0"},
            "_meta": {"sh.uniji/initialize": uniji},
        }))
        .unwrap_or_else(|error| panic!("not a handshake failure: {error}"))
    }

    #[test]
    fn the_declared_version_is_what_negotiates() {
        assert_eq!(
            negotiate(
                declaring(&json!({"version": "0.1.0"})).version_or_ours(),
                v(0, 1, 0)
            )
            .ok(),
            Some(v(0, 1, 0))
        );
        assert!(
            negotiate(
                declaring(&json!({"version": "0.2.0"})).version_or_ours(),
                v(0, 1, 0)
            )
            .is_err()
        );
        let none = declaring(&json!({}));
        assert!(none.declares_uniji());
        assert_eq!(none.uniji().version, None);
        assert_eq!(none.version_or_ours(), protocol_version());
    }

    #[test]
    fn a_version_that_is_not_major_minor_patch_reads_the_uniji_members_as_absent() {
        for version in [
            json!(1),
            json!("1.0"),
            json!("0.1.0-rc1"),
            json!("0.1.65536"),
        ] {
            let read = declaring(&json!({ "version": version }));
            assert!(!read.declares_uniji(), "{version}");
            assert_eq!(read.uniji(), InitializeRequestMeta::default());
        }
    }

    #[test]
    fn an_acp_initialize_request_decodes_with_no_uniji_members() {
        let acp =
            v2::InitializeRequest::new(ProtocolVersion::V2, Implementation::new("zed", "0.200.0"));
        let params: InitializeRequest =
            serde_json::from_value(serde_json::to_value(acp).unwrap_or_default())
                .unwrap_or_else(|error| panic!("an ACP client's initialize decodes: {error}"));
        assert_eq!(params.version_or_ours(), protocol_version());
    }

    fn refused(params: Value) -> RpcError {
        match read_request(params) {
            Err(refusal) => refusal,
            Ok(read) => panic!("read {read:?}"),
        }
    }

    #[test]
    fn a_version_below_the_one_served_is_refused_as_acp_has_it() {
        for requested in [0, 1] {
            let refusal = refused(json!({"protocolVersion": requested}));
            assert_eq!(refusal.code, crate::error_code::UNSUPPORTED_ACP_VERSION);
            let data: v2::UnsupportedProtocolVersionErrorData =
                serde_json::from_value(refusal.data.unwrap_or_default())
                    .unwrap_or_else(|error| panic!("ACP decodes the data: {error}"));
            assert_eq!(
                data,
                v2::UnsupportedProtocolVersionErrorData::new(
                    ProtocolVersion::from(requested),
                    vec![ProtocolVersion::V2],
                )
            );
        }
    }

    #[test]
    fn a_malformed_version_is_reported_before_another_parameter() {
        for params in [
            Value::Null,
            json!([2, {"name": "zed", "version": "0"}]),
            json!({}),
            json!({"protocolVersion": null}),
            json!({"protocolVersion": "2"}),
            json!({"protocolVersion": 2.5}),
            json!({"protocolVersion": -1}),
            json!({"protocolVersion": 65536}),
        ] {
            let refusal = refused(params.clone());
            assert_eq!(refusal.code, crate::error_code::INVALID_PARAMS, "{params}");
            assert!(
                refusal.message.contains("protocolVersion"),
                "{params}: {}",
                refusal.message
            );
        }
    }

    #[test]
    fn the_version_served_needs_its_info() {
        let refusal = refused(json!({"protocolVersion": 2}));
        assert_eq!(refusal.code, crate::error_code::INVALID_PARAMS);
    }

    #[test]
    fn a_version_above_keeps_what_version_2_reads_and_ignores_the_rest() {
        for info in [json!(null), json!(4), json!({"title": "next"})] {
            let read = read_request(json!({
                "protocolVersion": 65535,
                "info": info,
                "capabilities": [],
                "_meta": {"sh.uniji/initialize": {"version": "0.1.0"}},
            }))
            .unwrap_or_else(|refusal| panic!("{info}: {refusal}"));
            assert_eq!(read.capabilities, ClientCapabilities::default());
            assert!(read.declares_uniji());
        }
        let read = read_request(json!({
            "protocolVersion": 3,
            "info": {"name": "next", "version": "9"},
        }))
        .unwrap_or_else(|refusal| panic!("{refusal}"));
        assert_eq!(read.info, Implementation::new("next", "9"));
    }

    #[test]
    fn undecodable_capabilities_and_meta_read_as_none() {
        let params: InitializeRequest = serde_json::from_value(json!({
            "protocolVersion": 2,
            "info": {"name": "zed", "version": "0.200.0"},
            "capabilities": null,
            "_meta": 3,
        }))
        .unwrap_or_else(|error| panic!("not a handshake failure: {error}"));
        assert_eq!(params.capabilities, ClientCapabilities::default());
        assert_eq!(params.meta, None);
    }

    #[test]
    fn a_uniji_initialize_carries_its_members_under_meta() {
        let params = serde_json::to_value(InitializeRequest::uniji_client(Implementation::new(
            "example-client",
            "0.4.0",
        )))
        .unwrap_or_default();
        assert_eq!(
            params,
            json!({
                "protocolVersion": 2,
                "info": {"name": "example-client", "version": "0.4.0"},
                "capabilities": {
                    "elicitation": {"form": {}},
                    "session": {"promptSuggestions": {}},
                },
                "_meta": {"sh.uniji/initialize": {
                    "version": protocol_version(),
                }},
            })
        );
    }

    #[test]
    fn the_params_are_exactly_acps_initialize_request() {
        let ours = serde_json::to_value(InitializeRequest::uniji_client(Implementation::new(
            "example-client",
            "0.4.0",
        )))
        .unwrap_or_default();
        let acp: v2::InitializeRequest = serde_json::from_value(ours.clone())
            .unwrap_or_else(|error| panic!("ACP decodes the params: {error}"));
        assert_eq!(serde_json::to_value(acp).unwrap_or_default(), ours);
    }

    #[test]
    fn the_result_is_exactly_acps_initialize_response() {
        let ours = serde_json::to_value(result(every_capability())).unwrap_or_default();
        let acp: v2::InitializeResponse = serde_json::from_value(ours.clone())
            .unwrap_or_else(|error| panic!("ACP decodes the result: {error}"));
        assert_eq!(serde_json::to_value(acp).unwrap_or_default(), ours);
    }

    #[test]
    fn the_result_reads_back_its_uniji_members() {
        let read = result(AgentCapabilities::new()).uniji();
        assert_eq!(
            read,
            Some(InitializeResponseMeta {
                version: protocol_version(),
            })
        );
    }

    #[test]
    fn an_undecodable_uniji_initialize_reads_as_an_acp_client() {
        let params: InitializeRequest = serde_json::from_value(json!({
            "protocolVersion": 2,
            "info": {"name": "zed", "version": "0.200.0"},
            "_meta": {"sh.uniji/initialize": "x"},
        }))
        .unwrap_or_else(|error| panic!("not a handshake failure: {error}"));
        assert_eq!(params.version_or_ours(), protocol_version());
        assert!(!params.declares_uniji());
    }

    #[test]
    fn an_empty_uniji_initialize_declares_a_uniji_client() {
        let declared: InitializeRequest = serde_json::from_value(json!({
            "protocolVersion": 2,
            "info": {"name": "uniji", "version": "0.4.0"},
            "_meta": {"sh.uniji/initialize": {}},
        }))
        .unwrap_or_else(|error| panic!("not a handshake failure: {error}"));
        assert!(declared.declares_uniji());
        let bare: InitializeRequest = serde_json::from_value(json!({
            "protocolVersion": 2,
            "info": {"name": "an-acp-client", "version": "0.1.0"},
        }))
        .unwrap_or_else(|error| panic!("not a handshake failure: {error}"));
        assert!(!bare.declares_uniji());
    }

    #[test]
    fn a_root_unknown_is_ignored_and_a_meta_unknown_survives() {
        let read = caps(json!({"review": {}, "_meta": {"zed.dev/x": 1}}));
        assert_eq!(
            serde_json::to_value(&read).unwrap_or_default(),
            json!({"_meta": {"zed.dev/x": 1}})
        );
        let params: InitializeRequest = serde_json::from_value(json!({
            "protocolVersion": 2,
            "info": {"name": "zed", "version": "0.200.0"},
            "capabilities": {"_meta": {"zed.dev/readouts": {"retained": true}}},
        }))
        .unwrap_or_else(|error| panic!("an unknown capability is not a failure: {error}"));
        assert_eq!(
            params.capabilities.capability::<Value>("zed.dev/readouts"),
            Some(json!({"retained": true}))
        );
    }

    #[test]
    fn declare_replaces_a_meta_that_is_not_an_object() {
        let mut capabilities = caps(json!({"_meta": 5, "session": {}}));
        capabilities.declare(key::PUSH, json!({}));
        assert!(capabilities.push().is_some());
        assert!(capabilities.session.is_some());
    }

    #[test]
    fn an_undecodable_acp_member_leaves_the_rest_readable() {
        let read = caps(json!({"session": 5, "_meta": {"sh.uniji/push": {}}}));
        assert_eq!(read.session, None);
        assert!(read.push().is_some());
    }

    #[test]
    fn extend_replaces_session_and_keeps_both_metas() {
        let mut capabilities =
            caps(json!({"session": {"archive": {}}, "_meta": {"sh.uniji/push": {}}}));
        capabilities.extend(caps(json!({
            "session": {"delete": {}},
            "_meta": {"sh.uniji/directories": {}},
        })));
        assert!(capabilities.push().is_some() && capabilities.directories());
        assert!(capabilities.session_capabilities().delete.is_some());
        assert_eq!(capabilities.session_capabilities().archive, None);

        let mut kept = caps(json!({"session": {"archive": {}}}));
        kept.extend(AgentCapabilities::new());
        assert!(kept.session_capabilities().archive.is_some());
    }

    #[test]
    fn advertised_adapters_round_trip_through_capabilities() {
        let declared = vec![
            AdvertisedAgent {
                label: Some("Agent A".to_string()),
                icons: vec![Icon::new("uniji://media/a")],
                ..AdvertisedAgent::new("agent-a", "npx -y agent-a@1.2.3")
            },
            AdvertisedAgent::unavailable("agent-b", "agent-b-acp", Some("Install b".into())),
        ];
        let mut capabilities = AgentCapabilities::new();
        capabilities.declare(
            key::AGENTS,
            serde_json::to_value(&declared).unwrap_or_default(),
        );
        assert_eq!(capabilities.adapters(), declared);
    }

    #[test]
    fn a_runnable_unlabelled_adapter_carries_no_optional_member() {
        let bare = json!([{"name": "agent-a", "command": "agent-a-acp"}]);
        let read: Vec<AdvertisedAgent> = serde_json::from_value(bare.clone()).unwrap_or_default();
        assert_eq!(read, [AdvertisedAgent::new("agent-a", "agent-a-acp")]);
        assert_eq!(serde_json::to_value(&read).unwrap_or_default(), bare);
    }

    #[test]
    fn undecodable_capabilities_read_as_absent() {
        let wrong = caps(json!({"_meta": {
            "sh.uniji/agents": "nonsense",
            "sh.uniji/backends": [{"id": "relay"}],
            "sh.uniji/upload": true,
            "sh.uniji/fetch": true,
            "sh.uniji/upstream": true,
            "sh.uniji/defaultCwd": true,
            "sh.uniji/directories": true,
            "sh.uniji/push": true,
        }}));
        assert_eq!(wrong.adapters(), []);
        assert_eq!(wrong.backends(), []);
        assert_eq!(wrong.upload(), None);
        assert_eq!(wrong.fetch(), None);
        assert_eq!(wrong.upstream(), None);
        assert_eq!(wrong.default_cwd(), None);
        assert!(!wrong.directories());
        assert_eq!(wrong.push(), None);
        assert_eq!(wrong.session_capabilities(), SessionCapabilities::default());
    }

    #[test]
    fn each_capability_reads_from_capabilities_meta() {
        let held = caps(json!({"_meta": {
            "sh.uniji/home": "/h",
            "sh.uniji/defaultCwd": "/srv/work",
            "sh.uniji/subscriptions": {"topics": ["session:"]},
            "sh.uniji/upload": {"maxSize": 33_554_432},
            "sh.uniji/fetch": {"maxSize": 33_554_432, "paths": {}},
            "sh.uniji/upstream": {"name": "relay", "version": "0.11.2"},
            "sh.uniji/accounts": {"role": "forecast"},
            "sh.uniji/directories": {},
            "sh.uniji/agentList": {},
            "sh.uniji/push": {"maxBindings": 4},
        }}));
        assert_eq!(held.home().as_deref(), Some("/h"));
        assert_eq!(held.default_cwd().as_deref(), Some("/srv/work"));
        assert_eq!(
            held.subscriptions().map(|s| s.topics),
            Some(vec!["session:".to_string()])
        );
        assert_eq!(
            held.upload(),
            Some(UploadCapability {
                max_size: 33_554_432
            })
        );
        assert_eq!(
            held.fetch(),
            Some(FetchCapability::links(33_554_432).with_paths())
        );
        assert_eq!(
            held.upstream(),
            Some(UpstreamCapability {
                name: "relay".into(),
                version: Some("0.11.2".into()),
                hostname: None,
            })
        );
        assert_eq!(
            held.accounts().and_then(|accounts| accounts.role),
            Some(AccountsRole::Other("forecast".into()))
        );
        assert!(held.directories());
        assert!(held.adapter_list());
        assert_eq!(
            held.push(),
            Some(PushCapability {
                max_bindings: Some(4),
                ..PushCapability::default()
            })
        );
    }

    #[test]
    fn upstream_round_trips_with_absent_members_omitted() {
        let reached = UpstreamCapability {
            name: "relay".into(),
            version: Some("0.11.2".into()),
            hostname: None,
        };
        assert_eq!(
            serde_json::to_value(&reached).unwrap_or_default(),
            json!({"name": "relay", "version": "0.11.2"})
        );
    }

    #[test]
    fn a_usage_server_names_its_role() {
        assert_eq!(
            serde_json::to_value(AccountsCapability::usage()).unwrap_or_default(),
            json!({"role": "usage"})
        );
        assert_eq!(
            serde_json::to_value(AccountsCapability::default()).unwrap_or_default(),
            json!({})
        );
    }

    #[test]
    fn session_extras_sit_in_sessions_meta() {
        let root = caps(json!({"session": {"worktree": {}, "page": {}, "pin": {}}}));
        let read = root.session_capabilities();
        assert!(!read.worktree() && !read.page() && read.marks().is_empty());

        let held = caps(json!({"session": {"delete": {}, "_meta": {
            "sh.uniji/worktree": {},
            "sh.uniji/startKey": {},
            "sh.uniji/page": {},
        }}}));
        let read = held.session_capabilities();
        assert!(read.worktree() && read.start_key() && read.page());
        assert_eq!(read.delete, Some(SessionDeleteCapabilities::new()));
    }

    #[test]
    fn an_undecodable_session_member_reads_as_absent() {
        let held = caps(json!({"session": {"delete": "x", "archive": {}}}));
        let read = held.session_capabilities();
        assert_eq!(read.delete, None);
        assert!(read.archive.is_some());
    }

    #[test]
    fn session_capabilities_round_trip() {
        let declared = SessionCapabilities::new()
            .prompt(
                PromptCapabilities::new()
                    .image(PromptImageCapabilities::new())
                    .embedded_context(PromptEmbeddedContextCapabilities::new()),
            )
            .delete(SessionDeleteCapabilities::new())
            .archive(SessionArchiveCapabilities::new())
            .title(SessionTitleCapabilities::new())
            .options(SessionOptionsCapabilities::new())
            .with(key::WORKTREE)
            .with(key::START_KEY)
            .with(key::PAGE)
            .with(key::ATTENTION)
            .with(key::PENDING_ARCHIVE)
            .with_marks(&[MarkKind::Pinned, MarkKind::SetAside]);
        let value = serde_json::to_value(&declared).unwrap_or_default();
        assert_eq!(
            value,
            json!({
                "prompt": {"image": {}, "embeddedContext": {}},
                "delete": {},
                "archive": {},
                "title": {},
                "options": {},
                "_meta": {
                    "sh.uniji/worktree": {},
                    "sh.uniji/startKey": {},
                    "sh.uniji/page": {},
                    "sh.uniji/attention": {},
                    "sh.uniji/pendingArchive": {},
                    "sh.uniji/mark": {"marks": ["pinned", "set_aside"]},
                },
            })
        );
        assert_eq!(
            caps(json!({"session": value})).session_capabilities(),
            declared
        );
    }

    #[test]
    fn a_baseline_prompt_is_an_empty_object() {
        let declared = SessionCapabilities::new().prompt(PromptCapabilities::default());
        assert_eq!(
            serde_json::to_value(&declared).unwrap_or_default(),
            json!({"prompt": {}})
        );
    }

    #[test]
    fn a_pin_only_server_declares_one_mark() {
        let declared = SessionCapabilities::default().with_marks(&[MarkKind::Pinned]);
        assert_eq!(
            serde_json::to_value(&declared).unwrap_or_default(),
            json!({"_meta": {"sh.uniji/mark": {"marks": ["pinned"]}}})
        );
        assert_eq!(declared.marks(), [MarkKind::Pinned]);
    }

    #[test]
    fn marks_read_the_known_and_drop_the_unknown() {
        let held = caps(json!({"session": {"_meta": {
            "sh.uniji/mark": {"marks": ["pinned", "starred"]},
        }}}));
        assert_eq!(held.session_capabilities().marks(), [MarkKind::Pinned]);

        let wrong = caps(json!({"session": {"_meta": {"sh.uniji/mark": {"marks": 7}}}}));
        assert_eq!(wrong.session_capabilities().marks(), []);
    }
}
