//! Which server a client's request goes to, and which starts are not sent there.

use serde_json::Value;

use uniji_protocol::envelope::RpcError;
use uniji_protocol::meta::key;
use uniji_protocol::method;

use super::{CORE_INDEX, Hub, names};
use crate::merge::BackendId;

/// Why a session may not start on a relayed server, `None` when it may: given the agent as the
/// client names it, or the server's id when it names none, and the server.
pub type RefuseStart = Box<dyn Fn(&str, &BackendId) -> Option<RpcError> + Send + Sync>;

/// Methods that go to the server whose list holds the session their `sessionId` names.
const BY_SESSION: &[&str] = &[
    method::OPEN_SESSION,
    method::PAGE,
    method::PROMPT,
    method::FILE_UPLOAD,
    method::SET_TITLE,
    method::TOOL_CALL_CANCEL,
    method::TERMINAL_CANCEL,
    method::REWIND,
    method::FORK,
    method::CLOSE,
    method::RESUME,
    method::DELETE,
    method::ARCHIVE,
    method::UNARCHIVE,
    method::MARK_READ,
    method::SET_MARK,
    method::DISMISS_ATTENTION,
    method::DISARM_ARCHIVE,
    method::SET_CONFIG_OPTION,
    method::FILE_FETCH,
    method::SESSION_OPTIONS,
];

impl Hub {
    /// The server holding the request's session or question, else the core.
    pub(super) fn route(&self, method: &str, params: Option<&Value>) -> usize {
        let named = |field: &str| {
            params
                .and_then(|params| params.get(field))
                .and_then(Value::as_str)
        };
        let held = if BY_SESSION.contains(&method) {
            named("sessionId").and_then(|session| self.routes.get(session))
        } else if method == method::PERMISSION_RESPOND {
            named("permissionId").and_then(|asked| self.questions.get(asked))
        } else if method == method::ELICITATION_RESPOND {
            named("elicitationId").and_then(|asked| self.questions.get(asked))
        } else {
            None
        };
        held.copied().unwrap_or(CORE_INDEX)
    }

    /// The relayed server whose agent a request naming no session asks for by its prefixed name,
    /// which is cut back to the server's own. A session started or previewed on no agent asks for
    /// the default, which may be a relayed server's; a listing or a fetch naming none is the
    /// core's.
    pub(super) fn route_by_agent(&self, method: &str, params: &mut Option<Value>) -> Option<usize> {
        let names_a_session = params
            .as_ref()
            .and_then(|params| params.get("sessionId"))
            .is_some_and(|session| !session.is_null());
        let (member, unnamed) = match method {
            method::NEW_SESSION => (Some(key::SESSION_NEW), self.default_server),
            method::SESSION_OPTIONS if !names_a_session => {
                (Some(key::SESSION_OPTIONS), self.default_server)
            }
            method::LIST_DIRECTORY => (None, CORE_INDEX),
            method::FILE_FETCH if !names_a_session => (None, CORE_INDEX),
            _ => return None,
        };
        let holder = match member {
            Some(member) => params
                .as_mut()
                .and_then(|params| params.get_mut("_meta"))
                .and_then(|meta| meta.get_mut(member)),
            None => params.as_mut(),
        };
        let agent = holder
            .and_then(|holder| holder.get_mut("agent"))
            .filter(|agent| !agent.is_null());
        let Some(agent) = agent else {
            return (unnamed != CORE_INDEX).then_some(unnamed);
        };
        let relayed = self
            .reached()
            .skip(1)
            .map(|server| (server, &self.servers[server].id));
        let (server, bare) = names::split(relayed, agent.as_str()?)?;
        *agent = Value::String(bare);
        Some(server)
    }

    pub(super) fn refused_start(&self, server: usize, params: Option<&Value>) -> Option<RpcError> {
        let relayed = self.relayed_id(server)?;
        let bare = params
            .and_then(|params| params.get("_meta")?.get(key::SESSION_NEW)?.get("agent"))
            .and_then(Value::as_str);
        let agent = bare.map_or_else(
            || relayed.to_string(),
            |bare| names::prefixed(&relayed, bare),
        );
        (self.refuse_start)(&agent, &relayed)
    }
}
