//! The JSON-RPC 2.0 envelope every message of the Uniji protocol travels in. `method` is a string
//! and `params` a value, so a method this build does not know can still be answered `-32601`.

use std::fmt;

use agent_client_protocol_schema::{ProtocolVersion, v2};
use schemars::JsonSchema;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};

/// The `data.reason` of a refusal for a capability the session lacks.
pub(crate) mod capability_reason {
    pub(crate) const EXPLAIN: &str = "explainUnsupported";
    pub(crate) const FORK: &str = "forkUnsupported";
    pub(crate) const REWIND: &str = "rewindUnsupported";
}

/// The only JSON-RPC version the protocol speaks.
pub const JSONRPC_VERSION: &str = "2.0";

/// JSON-RPC's error codes, ACP's, then Uniji's own in `-31999..=-31000`, of which `-31005`,
/// `-31006` and `-31007` are reserved for a surface outside this crate.
pub mod error_code {
    /// The line is not valid JSON.
    pub const PARSE_ERROR: i64 = -32700;
    /// The JSON is not a valid JSON-RPC request, or `initialize` does not allow
    /// the request yet or again.
    pub const INVALID_REQUEST: i64 = -32600;
    /// No such method.
    pub const METHOD_NOT_FOUND: i64 = -32601;
    /// The method exists, and its params do not fit it.
    pub const INVALID_PARAMS: i64 = -32602;
    /// The server failed while serving a valid request.
    pub const INTERNAL_ERROR: i64 = -32603;
    /// ACP's code: a queued prompt discarded before it reached the agent.
    pub const REQUEST_CANCELLED: i64 = -32800;

    /// Only ever an agent's own refusal, relayed; a server never sends it for itself.
    pub const AUTH_REQUIRED: i64 = -32000;
    /// ACP's code: the named resource, such as a file or a session, does not
    /// exist. `data.sessionId` is there for a session and for nothing else.
    pub const RESOURCE_NOT_FOUND: i64 = -32002;
    /// ACP's code, unstable: the agent, or a service it depends on, is at capacity, and a
    /// later attempt can succeed. Only ever an agent's own, relayed.
    pub const OVERLOADED: i64 = -32004;
    /// ACP's code: the server supports no ACP version at or below the one
    /// `initialize` requested.
    pub const UNSUPPORTED_ACP_VERSION: i64 = -32022;

    /// The caller declared a Uniji protocol major this server cannot speak.
    pub const UNSUPPORTED_PROTOCOL_VERSION: i64 = -31001;
    /// The agent side could not serve the method.
    pub const AGENT_UNAVAILABLE: i64 = -31004;
    /// The permission `_sh.uniji/permission/respond` names is not pending: never raised, already
    /// answered, or resolved as cancelled.
    pub const UNKNOWN_PERMISSION: i64 = -31008;
    /// The method exists, and this connection is not granted it.
    pub const METHOD_NOT_GRANTED: i64 = -31009;
    /// The named session has no turn running.
    pub const NO_TURN_RUNNING: i64 = -31010;
    /// `_sh.uniji/directory/list` will not list that path. The protocol specification's *Errors* page
    /// says why one code and one message cover every reason.
    pub const PATH_NOT_BROWSABLE: i64 = -31011;
    /// The elicitation `_sh.uniji/elicitation/respond` names is not pending: never raised, already
    /// answered, or resolved as cancelled.
    pub const UNKNOWN_ELICITATION: i64 = -31013;
    /// The session is at work, and the method needs it between turns.
    pub const TURN_RUNNING: i64 = -31020;
}

/// A JSON-RPC request id: a string or a signed 64-bit integer, as ACP has it. The protocol
/// specification's *Transports* page states the rules.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
#[non_exhaustive]
pub enum RequestId {
    /// A numeric id.
    Number(i64),
    /// A string id.
    Text(String),
}

impl From<i64> for RequestId {
    fn from(value: i64) -> Self {
        Self::Number(value)
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Number(id) => write!(f, "{id}"),
            Self::Text(id) => write!(f, "{id}"),
        }
    }
}

/// What a `noDefault` refusal found no default for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum NoDefault {
    /// No agent is named, and none is the default.
    Agent,
    /// No working directory is given, and none is the default.
    Cwd,
}

/// What a `tooLarge` refusal's limit applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum TooLargeOf {
    /// A file read with `_sh.uniji/file/fetch`.
    Fetch,
    /// The file a preview is drawn from.
    Preview,
    /// A file sent with `_sh.uniji/file/upload`.
    Upload,
    /// The content of one prompt.
    Prompt,
    /// The `pushUrl` of a `_sh.uniji/push/register`.
    PushUrl,
    /// The `sendToken` of a `_sh.uniji/push/register`.
    SendToken,
}

/// The members of a `tooLarge` refusal, all in bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TooLarge {
    /// What was over the limit.
    pub what: TooLargeOf,
    /// The limit, in bytes.
    pub limit: u64,
    /// The size that was refused, in bytes, when it is known.
    pub size: Option<u64>,
    /// The name of what was refused, when it has one.
    pub name: Option<String>,
}

/// A JSON-RPC error object. `code` is an integer by specification — not an
/// enum — so an unrecognised peer code survives a round trip.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema, thiserror::Error)]
#[error("{message} (code {code})")]
pub struct RpcError {
    /// The error code: JSON-RPC's, ACP's or one of Uniji's own.
    pub code: i64,
    /// A short human-readable description of the error.
    pub message: String,
    /// Structured detail about the error, such as a `reason` member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl RpcError {
    /// An error with `code` and `message` and no `data`.
    pub fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }

    #[must_use]
    /// Sets `data`, replacing what it held.
    pub fn with_data(mut self, data: Value) -> Self {
        self.data = Some(data);
        self
    }

    pub(crate) fn with_reason(mut self, reason: &str) -> Self {
        self.data = Some(serde_json::json!({ "reason": reason }));
        self
    }

    /// One member beside what `data` holds already; [`Self::with_data`] replaces it.
    #[must_use]
    pub fn with_member(mut self, key: &str, value: impl Serialize) -> Self {
        let value = serde_json::to_value(value).unwrap_or_default();
        if let Some(Value::Object(data)) = &mut self.data {
            data.insert(key.to_string(), value);
        } else {
            self.data = Some(serde_json::json!({ key: value }));
        }
        self
    }

    fn with_optional(self, key: &str, value: Option<impl Serialize>) -> Self {
        match value {
            Some(value) => self.with_member(key, value),
            None => self,
        }
    }

    /// `data.reason`, which with `code` is all a peer may act on.
    #[must_use]
    pub fn reason(&self) -> Option<&str> {
        self.data.as_ref()?.get("reason")?.as_str()
    }

    /// `-31004`, reason `unreachable`: the agent behind the server cannot be reached.
    pub fn unreachable(message: impl Into<String>) -> Self {
        Self::new(error_code::AGENT_UNAVAILABLE, message).with_reason("unreachable")
    }

    /// `-31004`, reason `unanswered`: the agent was sent the request and no answer came, so it
    /// may have done what was asked.
    pub fn unanswered(message: impl Into<String>) -> Self {
        Self::new(error_code::AGENT_UNAVAILABLE, message).with_reason("unanswered")
    }

    /// `-31004`, reason `agentFailed`: the agent behind the server answered with a failure.
    pub fn agent_failed(message: impl Into<String>, detail: Option<&str>) -> Self {
        Self::new(error_code::AGENT_UNAVAILABLE, message)
            .with_reason("agentFailed")
            .with_optional("detail", detail)
    }

    /// `-31004`, reason `cannotRun`: the agent `name` is installed wrongly or cannot start.
    pub fn cannot_run(name: &str, message: impl Into<String>, detail: Option<&str>) -> Self {
        Self::new(error_code::AGENT_UNAVAILABLE, message)
            .with_reason("cannotRun")
            .with_member("name", name)
            .with_optional("detail", detail)
    }

    /// `-31004`, reason `hooksNotLoaded`: the agent `name` would run none of the hooks declared
    /// on tool calls.
    pub fn hooks_not_loaded(name: &str, message: impl Into<String>, detail: Option<&str>) -> Self {
        Self::new(error_code::AGENT_UNAVAILABLE, message)
            .with_reason("hooksNotLoaded")
            .with_member("name", name)
            .with_optional("detail", detail)
    }

    /// `-31004`, reason `signedOut`: the agent `name` needs a sign-in to `resource` that the
    /// server does not hold, or, without one, a sign-in made where the agent runs.
    pub fn signed_out(
        name: &str,
        resource: Option<&str>,
        message: impl Into<String>,
        detail: Option<&str>,
    ) -> Self {
        Self::new(error_code::AGENT_UNAVAILABLE, message)
            .with_reason("signedOut")
            .with_member("name", name)
            .with_optional("resource", resource)
            .with_optional("detail", detail)
    }

    /// `-31004`, reason `notConfigured`: the server's configuration declares no agent `name`.
    pub fn not_configured(name: &str, message: impl Into<String>) -> Self {
        Self::new(error_code::AGENT_UNAVAILABLE, message)
            .with_reason("notConfigured")
            .with_member("name", name)
    }

    /// `-31004`, reason `noProvider`: nothing can run the agent asked for.
    pub fn no_provider(message: impl Into<String>) -> Self {
        Self::new(error_code::AGENT_UNAVAILABLE, message).with_reason("noProvider")
    }

    /// `-32602`, reason `unknownAgent`: the server offers no agent by that name.
    pub fn unknown_agent(
        name: &str,
        message: impl Into<String>,
        available: Option<&[String]>,
    ) -> Self {
        Self::invalid_params(message)
            .with_reason("unknownAgent")
            .with_member("name", name)
            .with_optional("available", available)
    }

    /// `-32602`, reason `noDefault`: the request left out something that has no default.
    pub fn no_default(what: NoDefault, message: impl Into<String>) -> Self {
        Self::invalid_params(message)
            .with_reason("noDefault")
            .with_member("what", what)
    }

    /// `-32602`, reason `cwdUnavailable`: the directory is relative, missing, unreadable or not a
    /// directory.
    pub fn cwd_unavailable(
        cwd: impl fmt::Display,
        message: impl Into<String>,
        detail: Option<&str>,
    ) -> Self {
        Self::invalid_params(message)
            .with_reason("cwdUnavailable")
            .with_member("cwd", cwd.to_string())
            .with_optional("detail", detail)
    }

    /// `-32602`, reason `notARepository`: the directory is in no git repository to make a worktree
    /// of.
    pub fn not_a_repository(cwd: impl fmt::Display, message: impl Into<String>) -> Self {
        Self::invalid_params(message)
            .with_reason("notARepository")
            .with_member("cwd", cwd.to_string())
    }

    /// `-32602`, reason `noCommits`: the repository has no commit to cut a worktree from.
    pub fn no_commits(cwd: impl fmt::Display, message: impl Into<String>) -> Self {
        Self::invalid_params(message)
            .with_reason("noCommits")
            .with_member("cwd", cwd.to_string())
    }

    /// `-32602`, reason `worktreeFailed`: the server makes worktrees, and could not make one from
    /// this directory.
    pub fn worktree_failed(
        cwd: impl fmt::Display,
        message: impl Into<String>,
        detail: Option<&str>,
    ) -> Self {
        Self::invalid_params(message)
            .with_reason("worktreeFailed")
            .with_member("cwd", cwd.to_string())
            .with_optional("detail", detail)
    }

    /// `-32602`, reason `noWorktrees`: the server makes no worktrees.
    pub fn no_worktrees(message: impl Into<String>, detail: Option<&str>) -> Self {
        Self::invalid_params(message)
            .with_reason("noWorktrees")
            .with_optional("detail", detail)
    }

    /// `-32602`, reason `tooLarge`: a file, a prompt or a push register's member is over its limit.
    pub fn too_large(over: &TooLarge, message: impl Into<String>) -> Self {
        Self::invalid_params(message)
            .with_reason("tooLarge")
            .with_member("what", over.what)
            .with_member("limit", over.limit)
            .with_optional("size", over.size)
            .with_optional("name", over.name.as_deref())
    }

    /// `-32602`, reason `noPreview`: no preview can be drawn from the file.
    pub fn no_preview(message: impl Into<String>) -> Self {
        Self::invalid_params(message).with_reason("noPreview")
    }

    /// `-32602`, reason `unsupportedContent`: the session's agent does not take this content.
    pub fn unsupported_content(
        message: impl Into<String>,
        kind: Option<&str>,
        mime: Option<&str>,
        name: Option<&str>,
    ) -> Self {
        Self::invalid_params(message)
            .with_reason("unsupportedContent")
            .with_optional("kind", kind)
            .with_optional("mime", mime)
            .with_optional("name", name)
    }

    /// `-32602`: nothing is created, resumed or forked when the agent cannot apply it.
    pub fn system_prompt_unsupported(message: impl Into<String>, mode: Option<&str>) -> Self {
        Self::invalid_params(message)
            .with_reason("systemPromptUnsupported")
            .with_optional("mode", mode)
    }

    /// `-32602`: a bound agent keeps the instructions it was bound with.
    pub fn system_prompt_bound(message: impl Into<String>) -> Self {
        Self::invalid_params(message).with_reason("systemPromptBound")
    }

    /// `-32602`: nothing is created, resumed or forked with a server the agent cannot run.
    pub fn mcp_server_unsupported(name: &str, transport: &str) -> Self {
        Self::invalid_params(format!(
            "this session's agent takes no {transport} MCP server, as {name} is"
        ))
        .with_reason("mcpServerUnsupported")
        .with_member("name", name)
        .with_member("transport", transport)
    }

    /// `-32602`: a client's MCP server is named as one the session already has.
    pub fn mcp_server_name_taken(name: &str) -> Self {
        Self::invalid_params(format!(
            "the session already has an MCP server named {name}"
        ))
        .with_reason("mcpServerNameTaken")
        .with_member("name", name)
    }

    /// `-32602`: nothing is created, resumed or forked with roots the agent cannot take.
    pub fn additional_directories_unsupported() -> Self {
        Self::invalid_params("this session's agent takes no additionalDirectories")
            .with_reason("additionalDirectoriesUnsupported")
    }

    /// `-32602`: a bound agent keeps the servers and roots it was bound with; `member`
    /// is `mcpServers` or `additionalDirectories`.
    pub fn session_setup_bound(member: &str) -> Self {
        Self::invalid_params(format!(
            "the session's agent is bound with other {member}; close the session to bind it with these"
        ))
        .with_reason("setupBound")
        .with_member("member", member)
    }

    /// `-32602`, reason `notAbsolute`: the `path` sent is relative.
    pub fn not_absolute(path: impl fmt::Display) -> Self {
        let path = path.to_string();
        Self::invalid_params(format!("path must be absolute: {path}"))
            .with_reason("notAbsolute")
            .with_member("path", path)
    }

    /// `-32602`, reason `uploadGone`: the upload named `name` is no longer held.
    pub fn upload_gone(name: &str) -> Self {
        Self::invalid_params(format!("{name} is no longer held; upload it again"))
            .with_reason("uploadGone")
            .with_member("name", name)
    }

    /// `-32602`, reason `noForkPoint`: the session cannot be cut at the point asked for.
    pub fn no_fork_point(message: impl Into<String>, detail: Option<&str>) -> Self {
        Self::invalid_params(message)
            .with_reason("noForkPoint")
            .with_optional("detail", detail)
    }

    /// `-32602`, reason `answerRequired`: the answer leaves out the required `key`.
    pub fn answer_required(key: &str, message: impl Into<String>) -> Self {
        Self::invalid_params(message)
            .with_reason("answerRequired")
            .with_member("key", key)
    }

    /// `-32602`, reason `answerRefused`: the answer does not fit what was asked.
    pub fn answer_refused(message: impl Into<String>, detail: Option<&str>) -> Self {
        Self::invalid_params(message)
            .with_reason("answerRefused")
            .with_optional("detail", detail)
    }

    /// `-32602`, reason `optionRefused`: the agent refused the value of a config option.
    pub fn option_refused(message: impl Into<String>, detail: Option<&str>) -> Self {
        Self::invalid_params(message)
            .with_reason("optionRefused")
            .with_optional("detail", detail)
    }

    /// `-32602`, reason `optionRefused` with `confirm`: the agent takes the value only once a
    /// person confirms it, by a set carrying `confirm` back.
    pub fn option_unconfirmed(
        message: impl Into<String>,
        detail: Option<&str>,
        confirm: &str,
    ) -> Self {
        Self::option_refused(message, detail).with_member("confirm", confirm)
    }

    /// `-32602`, reason `archiveHeld`: a guard of `PreArchive` refused, and `detail`
    /// is what it said, or what each said when several objected. `hook` names the first that did.
    pub fn archive_held(detail: &str, hook: Option<&str>) -> Self {
        Self::invalid_params(format!("the archive is held: {detail}"))
            .with_reason("archiveHeld")
            .with_member("detail", detail)
            .with_optional("hook", hook)
    }

    /// `-32602`, reason `promptDenied`: a guard of `UserPromptSubmit` refused the prompt, and
    /// `detail` is what it said.
    pub fn prompt_denied(detail: &str) -> Self {
        Self::invalid_params(format!("a hook refused the prompt: {detail}"))
            .with_reason("promptDenied")
            .with_member("detail", detail)
    }

    /// `-32602`, reason `titleEmpty`: the title is empty after trimming.
    pub fn title_empty() -> Self {
        Self::invalid_params("a session title cannot be empty").with_reason("titleEmpty")
    }

    /// `-32602`, reason `titleTooLong`: the title is over `limit` characters.
    pub fn title_too_long(limit: usize) -> Self {
        Self::invalid_params(format!("a session title is at most {limit} characters"))
            .with_reason("titleTooLong")
            .with_member("limit", limit)
    }

    /// `-32602`, reason `titleRefused`: no title was generated, and `detail` says why. `hook`
    /// names the `SessionTitle` hook that failed or refused, absent for the server's own way.
    pub fn title_refused(detail: &str, hook: Option<&str>) -> Self {
        let who = hook.map_or_else(String::new, |hook| format!("the hook `{hook}`: "));
        Self::invalid_params(format!("the session was not titled: {who}{detail}"))
            .with_reason("titleRefused")
            .with_member("detail", detail)
            .with_optional("hook", hook)
    }

    /// `-32602`, reason `titleSuperseded`: the session took `title` while this one was
    /// generated, which gives way to it.
    pub fn title_superseded(title: &str) -> Self {
        Self::invalid_params("the session was titled while this title was generated")
            .with_reason("titleSuperseded")
            .with_member("title", title)
    }

    /// `-32602`, reason `sessionAsleep`: no agent is bound to the session, which this needs.
    pub fn session_asleep(message: impl Into<String>) -> Self {
        Self::invalid_params(message).with_reason("sessionAsleep")
    }

    /// `-32602`, reason `nothingToName`: the session has no message to generate a title from.
    pub fn nothing_to_name() -> Self {
        Self::invalid_params("the session has nothing in it to name").with_reason("nothingToName")
    }

    /// `-32602`, reason `sessionReadOnly`: the session can be read and not changed.
    pub fn session_read_only(message: impl Into<String>, detail: Option<&str>) -> Self {
        Self::invalid_params(message)
            .with_reason("sessionReadOnly")
            .with_optional("detail", detail)
    }

    /// The `data.reason` of [`Self::session_archived`].
    pub const SESSION_ARCHIVED: &str = "sessionArchived";

    /// `-32602`, reason `sessionArchived`: an archived session takes no such request.
    pub fn session_archived(message: impl Into<String>) -> Self {
        Self::invalid_params(message).with_reason(Self::SESSION_ARCHIVED)
    }

    /// `-32602`, reason `notDetachable`: the session is not a side chat its server can detach.
    pub fn not_detachable(message: impl Into<String>) -> Self {
        Self::invalid_params(message).with_reason("notDetachable")
    }

    /// `-32602`, reason `tooManyBindings`: the server holds `limit` push bindings already.
    pub fn too_many_bindings(limit: u64) -> Self {
        Self::invalid_params(format!("this server already holds {limit} push bindings"))
            .with_reason("tooManyBindings")
            .with_member("limit", limit)
    }

    /// `-32602`, reason `accessRevoked`: the access the connection was admitted with has been
    /// taken back since.
    pub fn access_revoked(message: impl Into<String>) -> Self {
        Self::invalid_params(message).with_reason("accessRevoked")
    }

    /// `-32700`: the message is not JSON.
    pub fn parse_error(message: impl Into<String>) -> Self {
        Self::new(error_code::PARSE_ERROR, message)
    }

    /// `-32600`: the message is not a request, a response or a notification, or comes out of turn.
    pub fn invalid_request(message: impl Into<String>) -> Self {
        Self::new(error_code::INVALID_REQUEST, message)
    }

    /// `-32601`: no method by that name exists.
    pub fn method_not_found(method: &str) -> Self {
        Self::new(
            error_code::METHOD_NOT_FOUND,
            format!("unknown method {method:?}"),
        )
    }

    /// `-32602`: the params do not decode, or name something the server refuses.
    pub fn invalid_params(message: impl Into<String>) -> Self {
        Self::new(error_code::INVALID_PARAMS, message)
    }

    /// `-32603`: the server failed while serving a request it accepted.
    pub fn internal_error(message: impl Into<String>) -> Self {
        Self::new(error_code::INTERNAL_ERROR, message)
    }

    /// `-32800`, ACP's: the request was withdrawn before it was served.
    pub fn request_cancelled(message: impl Into<String>) -> Self {
        Self::new(error_code::REQUEST_CANCELLED, message)
    }

    /// `-32600`, reason `initializeRequired`: `method` arrived before `initialize`.
    pub fn initialize_required(method: &str) -> Self {
        Self::invalid_request(format!(
            "{method:?} arrived before `initialize`; handshake first"
        ))
        .with_reason("initializeRequired")
    }

    /// `-32022`: no ACP version in `supported` is at or below `requested`.
    pub fn unsupported_acp_version(
        requested: ProtocolVersion,
        supported: &[ProtocolVersion],
    ) -> Self {
        Self::new(
            error_code::UNSUPPORTED_ACP_VERSION,
            format!("no ACP version at or below {requested} is served"),
        )
        .with_member("requested", requested)
        .with_member("supported", supported)
    }

    /// `-31001`: the caller's Uniji protocol major is one the server does not speak.
    pub fn unsupported_protocol_version(message: impl Into<String>) -> Self {
        Self::new(error_code::UNSUPPORTED_PROTOCOL_VERSION, message)
    }

    /// `-32600`, reason `alreadyInitialized`: an `initialize` after the connection's first other
    /// request.
    pub fn already_initialized() -> Self {
        Self::invalid_request("the handshake already completed on this connection")
            .with_reason("alreadyInitialized")
    }

    /// `-32002` with `data.sessionId`: the named session does not exist.
    pub fn unknown_session(session_id: &str) -> Self {
        Self::new(
            error_code::RESOURCE_NOT_FOUND,
            format!("unknown session {session_id}"),
        )
        .with_member("sessionId", session_id)
    }

    /// `-32002` with `data.sessionId`: the named session is not active on the connection.
    pub fn inactive_session(session_id: &str) -> Self {
        Self::new(
            error_code::RESOURCE_NOT_FOUND,
            format!("session {session_id} is not active on this connection; resume it first"),
        )
        .with_member("sessionId", session_id)
    }

    /// `-32002` without `data.sessionId`: `uri` resolves to nothing.
    pub fn resource_not_found(uri: &str) -> Self {
        Self::new(
            error_code::RESOURCE_NOT_FOUND,
            format!("{uri} is not on the host"),
        )
    }

    /// `-31004`, with no reason: the agent side could not serve the method.
    pub fn agent_unavailable(message: impl Into<String>) -> Self {
        Self::new(error_code::AGENT_UNAVAILABLE, message)
    }

    /// `-31010`: no turn is running on the named session.
    pub fn no_turn_running(session_id: &str) -> Self {
        Self::new(
            error_code::NO_TURN_RUNNING,
            format!("session {session_id} has no turn running"),
        )
    }

    /// `-31020`: the named session is at work.
    pub fn turn_running(session_id: &str) -> Self {
        Self::new(
            error_code::TURN_RUNNING,
            format!("session {session_id} has a turn running"),
        )
    }

    /// `-32602`, reason `steeringUnsupported`: the session, as it is bound now, has a turn running
    /// that takes no message.
    pub fn steering_unsupported(session_id: &str) -> Self {
        Self::invalid_params(format!(
            "session {session_id} cannot be steered: its agent does not support it"
        ))
        .with_reason("steeringUnsupported")
    }

    /// `-32602`, reason `forkUnsupported`: the session cannot fork that way, saying `why`.
    pub fn fork_unsupported(session_id: &str, why: &str) -> Self {
        Self::invalid_params(format!("session {session_id} cannot fork: {why}"))
            .with_reason(capability_reason::FORK)
    }

    /// Whether this is [`Self::fork_unsupported`]'s refusal.
    #[must_use]
    pub fn is_fork_unsupported(&self) -> bool {
        self.code == error_code::INVALID_PARAMS && self.reason() == Some(capability_reason::FORK)
    }

    /// Whether this is [`crate::session::rewind_unsupported`]'s refusal.
    #[must_use]
    pub fn is_rewind_unsupported(&self) -> bool {
        self.code == error_code::INVALID_PARAMS && self.reason() == Some(capability_reason::REWIND)
    }

    /// `-31011`: the path will not be listed. Echoes it as sent, and says nothing else.
    pub fn path_not_browsable(path: impl fmt::Display) -> Self {
        Self::new(
            error_code::PATH_NOT_BROWSABLE,
            format!("not a browsable directory: {path}"),
        )
    }

    /// `-31008`: the permission is not pending. `outcome` is what it resolved with, while the
    /// server still holds it.
    pub fn unknown_permission(
        permission_id: &str,
        outcome: Option<&v2::RequestPermissionOutcome>,
    ) -> Self {
        Self::new(
            error_code::UNKNOWN_PERMISSION,
            format!("permission {permission_id} is not pending — unknown, or already answered"),
        )
        .with_optional("outcome", outcome)
    }

    /// `-31013`: the elicitation is not pending. `response` is what it resolved
    /// with, while the server still holds it.
    pub fn unknown_elicitation(
        elicitation_id: &str,
        response: Option<&v2::CreateElicitationResponse>,
    ) -> Self {
        Self::new(
            error_code::UNKNOWN_ELICITATION,
            format!("elicitation {elicitation_id} is not pending — unknown, or already answered"),
        )
        .with_optional("response", response)
    }

    /// The message with its `data` after it, where an agent puts the reason
    /// behind a generic message such as "Internal error".
    #[must_use]
    pub fn detailed(&self) -> String {
        match &self.data {
            Some(Value::String(data)) => format!("{}: {data}", self.message),
            Some(data) => format!("{}: {data}", self.message),
            None => self.message.clone(),
        }
    }
}

/// Exactly one of `result` / `error` accompanies a response.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ResponsePayload {
    /// The method's result.
    Result(Value),
    /// The method's refusal.
    Error(RpcError),
}

/// One line on the wire is one `Envelope`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Envelope {
    /// A call that expects a response with the same `id`.
    Request {
        /// Echoed by the response.
        id: RequestId,
        /// The method's name.
        method: String,
        /// Absent when the sender left `params` out.
        params: Option<Value>,
    },
    /// The answer to one request.
    Response {
        /// `None` serializes as `"id": null`, for a message whose id could not be read. Only ever
        /// paired with an error payload.
        id: Option<RequestId>,
        /// The result or the error.
        payload: ResponsePayload,
    },
    /// A message that is never answered, so it carries no `id`. Either side sends one.
    Notification {
        /// The method's name.
        method: String,
        /// Absent when the sender left `params` out.
        params: Option<Value>,
    },
}

impl Envelope {
    /// A request with `params`.
    pub fn request(id: impl Into<RequestId>, method: impl Into<String>, params: Value) -> Self {
        Self::Request {
            id: id.into(),
            method: method.into(),
            params: Some(params),
        }
    }

    /// A response carrying `result`.
    pub fn result(id: RequestId, result: Value) -> Self {
        Self::Response {
            id: Some(id),
            payload: ResponsePayload::Result(result),
        }
    }

    /// A response carrying `error`.
    pub fn error(id: RequestId, error: RpcError) -> Self {
        Self::Response {
            id: Some(id),
            payload: ResponsePayload::Error(error),
        }
    }

    /// An error for a message too malformed to recover an id from — the only
    /// case the specification allows a null `id`.
    pub fn error_without_id(error: RpcError) -> Self {
        Self::Response {
            id: None,
            payload: ResponsePayload::Error(error),
        }
    }

    /// A notification with `params`.
    pub fn notification(method: impl Into<String>, params: Value) -> Self {
        Self::Notification {
            method: method.into(),
            params: Some(params),
        }
    }

    /// Params as a value, defaulting to `null` when the caller omitted them —
    /// so a param-less method and an explicit `"params": null` decode alike.
    #[must_use]
    pub fn params_or_null(params: Option<&Value>) -> Value {
        params.cloned().unwrap_or(Value::Null)
    }
}

impl Serialize for Envelope {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = Map::new();
        map.insert("jsonrpc".to_string(), Value::from(JSONRPC_VERSION));

        let params = match self {
            Self::Request { id, method, params } => {
                map.insert(
                    "id".to_string(),
                    serde_json::to_value(id).map_err(serde::ser::Error::custom)?,
                );
                map.insert("method".to_string(), Value::from(method.as_str()));
                params.clone()
            }
            Self::Notification { method, params } => {
                map.insert("method".to_string(), Value::from(method.as_str()));
                params.clone()
            }
            Self::Response { id, payload } => {
                if id.is_none() && matches!(payload, ResponsePayload::Result(_)) {
                    return Err(serde::ser::Error::custom(RESULT_WITHOUT_ID));
                }
                // Always written, null included: a response without an `id`
                // key is not a response at all.
                map.insert(
                    "id".to_string(),
                    serde_json::to_value(id).map_err(serde::ser::Error::custom)?,
                );
                match payload {
                    ResponsePayload::Result(result) => {
                        map.insert("result".to_string(), result.clone());
                    }
                    ResponsePayload::Error(error) => {
                        map.insert(
                            "error".to_string(),
                            serde_json::to_value(error).map_err(serde::ser::Error::custom)?,
                        );
                    }
                }
                None
            }
        };
        if let Some(params) = params {
            map.insert("params".to_string(), params);
        }

        map.serialize(serializer)
    }
}

const RESULT_WITHOUT_ID: &str =
    "a response carrying `result` needs an `id`; only an error may have none";

impl<'de> Deserialize<'de> for Envelope {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut map = Map::deserialize(deserializer)?;

        match map.remove("jsonrpc") {
            Some(Value::String(version)) if version == JSONRPC_VERSION => {}
            Some(other) => {
                return Err(D::Error::custom(format!(
                    "unsupported jsonrpc version {other}, expected {JSONRPC_VERSION:?}"
                )));
            }
            None => return Err(D::Error::missing_field("jsonrpc")),
        }

        // `contains_key`, not the removed value: a response whose result is
        // legitimately `null` must not read as "no result at all".
        let has_result = map.contains_key("result");
        let has_error = map.contains_key("error");

        let id = match map.remove("id") {
            None => None,
            Some(Value::Null) if !map.contains_key("method") => None,
            Some(raw) => Some(serde_json::from_value::<RequestId>(raw).map_err(D::Error::custom)?),
        };
        let method = match map.remove("method") {
            None => None,
            Some(Value::String(method)) => Some(method),
            Some(other) => {
                return Err(D::Error::custom(format!(
                    "method must be a string, got {other}"
                )));
            }
        };
        let params = map.remove("params");

        if has_result || has_error {
            if has_result && has_error {
                return Err(D::Error::custom(
                    "response carries both `result` and `error`; exactly one is allowed",
                ));
            }
            let payload = if has_result {
                if id.is_none() {
                    return Err(D::Error::custom(RESULT_WITHOUT_ID));
                }
                ResponsePayload::Result(map.remove("result").unwrap_or(Value::Null))
            } else {
                let raw = map.remove("error").unwrap_or(Value::Null);
                ResponsePayload::Error(
                    serde_json::from_value::<RpcError>(raw).map_err(D::Error::custom)?,
                )
            };
            return Ok(Self::Response { id, payload });
        }

        let Some(method) = method else {
            return Err(D::Error::custom(
                "envelope is neither a request, a response, nor a notification",
            ));
        };
        Ok(match id {
            Some(id) => Self::Request { id, method, params },
            None => Self::Notification { method, params },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn renamed_constructors_keep_their_code_and_message() {
        let early = RpcError::initialize_required("session/list");
        assert_eq!(early.code, -32600);
        assert_eq!(early.data, Some(json!({"reason": "initializeRequired"})));
        assert_eq!(
            early.message,
            "\"session/list\" arrived before `initialize`; handshake first"
        );
        let twice = RpcError::already_initialized();
        assert_eq!(twice.code, -32600);
        assert_eq!(twice.data, Some(json!({"reason": "alreadyInitialized"})));
        assert_eq!(
            twice.message,
            "the handshake already completed on this connection"
        );
    }

    #[test]
    fn request_cancelled_is_acps_code() {
        assert_eq!(RpcError::request_cancelled("x").code, -32800);
        assert_eq!(error_code::REQUEST_CANCELLED, -32800);
    }

    #[test]
    fn an_envelope_that_does_not_decode_carries_no_reason() {
        let undecodable = RpcError::invalid_request("not an envelope");
        assert_eq!(undecodable.code, -32600);
        assert_eq!(undecodable.data, None);
    }

    #[test]
    fn only_an_unknown_session_carries_a_session_id() {
        let file = RpcError::resource_not_found("uniji://media/m1");
        assert_eq!(file.code, -32002);
        assert!(file.message.contains("uniji://media/m1"));
        assert_eq!(file.data, None);

        let session = RpcError::unknown_session("s9");
        assert_eq!(session.code, -32002);
        assert_eq!(session.data, Some(json!({"sessionId": "s9"})));
    }

    fn roundtrip(envelope: &Envelope) -> Value {
        let line = serde_json::to_string(envelope).expect("serializes");
        let parsed: Envelope = serde_json::from_str(&line).expect("deserializes");
        assert_eq!(&parsed, envelope);
        serde_json::from_str(&line).expect("is json")
    }

    #[test]
    fn request_roundtrips() {
        let wire = roundtrip(&Envelope::request(
            1_i64,
            "prompt",
            json!({"session_id": "abc", "text": "hello"}),
        ));
        assert_eq!(
            wire,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "prompt",
                "params": {"session_id": "abc", "text": "hello"},
            })
        );
    }

    #[test]
    fn response_roundtrips() {
        let wire = roundtrip(&Envelope::result(
            RequestId::Number(7),
            json!({"session_id": "abc"}),
        ));
        assert_eq!(
            wire,
            json!({"jsonrpc": "2.0", "id": 7, "result": {"session_id": "abc"}})
        );
    }

    #[test]
    fn error_response_roundtrips() {
        let wire = roundtrip(&Envelope::error(
            RequestId::Number(7),
            RpcError::unknown_session("abc"),
        ));
        assert_eq!(
            wire,
            json!({
                "jsonrpc": "2.0",
                "id": 7,
                "error": {
                    "code": -32002,
                    "message": "unknown session abc",
                    "data": {"sessionId": "abc"},
                },
            })
        );
    }

    #[test]
    fn notification_roundtrips_and_carries_no_id() {
        let wire = roundtrip(&Envelope::notification(
            "turn_end",
            json!({"session_id": "abc", "stop_reason": "end_turn"}),
        ));
        assert_eq!(
            wire,
            json!({
                "jsonrpc": "2.0",
                "method": "turn_end",
                "params": {"session_id": "abc", "stop_reason": "end_turn"},
            })
        );
        assert!(
            wire.get("id").is_none(),
            "a notification must not carry an id"
        );
    }

    #[test]
    fn rejects_a_foreign_jsonrpc_version() {
        let err = serde_json::from_str::<Envelope>(r#"{"jsonrpc":"1.0","id":1,"method":"hello"}"#)
            .expect_err("1.0 is not this protocol");
        assert!(err.to_string().contains("unsupported jsonrpc version"));
    }

    #[test]
    fn rejects_an_envelope_that_is_none_of_the_three_shapes() {
        let err = serde_json::from_str::<Envelope>(r#"{"jsonrpc":"2.0","id":1}"#)
            .expect_err("id alone is not a shape");
        assert!(err.to_string().contains("neither a request"));
    }

    #[test]
    fn rejects_a_response_carrying_both_result_and_error() {
        let err = serde_json::from_str::<Envelope>(
            r#"{"jsonrpc":"2.0","id":1,"result":{},"error":{"code":-1,"message":"x"}}"#,
        )
        .expect_err("exactly one is allowed");
        assert!(err.to_string().contains("exactly one"));
    }

    #[test]
    fn a_null_result_is_a_result_not_a_missing_one() {
        let parsed: Envelope = serde_json::from_str(r#"{"jsonrpc":"2.0","id":1,"result":null}"#)
            .expect("null is a legal result");
        assert_eq!(
            parsed,
            Envelope::Response {
                id: Some(RequestId::Number(1)),
                payload: ResponsePayload::Result(Value::Null),
            }
        );
    }

    #[test]
    fn a_parse_error_response_carries_an_explicit_null_id() {
        let wire = roundtrip(&Envelope::error_without_id(RpcError::parse_error(
            "bad json",
        )));
        assert_eq!(
            wire,
            json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": {"code": error_code::PARSE_ERROR, "message": "bad json"},
            })
        );
    }

    #[test]
    fn a_request_with_a_null_id_does_not_decode() {
        for line in [
            r#"{"jsonrpc":"2.0","id":null,"method":"session/list"}"#,
            r#"{"jsonrpc":"2.0","id":null,"method":"session/list","params":{}}"#,
            r#"{"jsonrpc":"2.0","id":null,"method":"session/list","result":{}}"#,
            r#"{"jsonrpc":"2.0","id":null,"method":"session/list","error":{"code":1,"message":"x"}}"#,
        ] {
            assert!(serde_json::from_str::<Envelope>(line).is_err(), "{line}");
        }
    }

    #[test]
    fn a_result_without_an_id_does_not_encode() {
        let envelope = Envelope::Response {
            id: None,
            payload: ResponsePayload::Result(serde_json::json!({})),
        };
        assert!(serde_json::to_string(&envelope).is_err());
    }

    #[test]
    fn a_result_without_an_id_does_not_decode() {
        for line in [
            r#"{"jsonrpc":"2.0","id":null,"result":{}}"#,
            r#"{"jsonrpc":"2.0","result":{}}"#,
            r#"{"jsonrpc":"2.0","id":null,"result":null}"#,
        ] {
            assert!(serde_json::from_str::<Envelope>(line).is_err(), "{line}");
        }
    }

    #[test]
    fn a_response_with_a_null_id_carries_no_id() {
        let parsed: Envelope = serde_json::from_str(
            r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"x"}}"#,
        )
        .expect("decodes");
        assert!(matches!(parsed, Envelope::Response { id: None, .. }));
    }
}
