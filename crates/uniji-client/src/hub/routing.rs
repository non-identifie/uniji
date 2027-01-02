//! Which server a client's request goes to, and which starts are not sent there.

use serde_json::Value;

use uniji_protocol::active;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::meta::key;
use uniji_protocol::method::{self, Route};

use super::{CORE_INDEX, Hub, names};
use crate::merge::BackendId;

/// Why a session may not start on a relayed server, `None` when it may: given the agent as the
/// client names it, or the server's id when it names none, and the server.
pub type RefuseStart = Box<dyn Fn(&str, &BackendId) -> Option<RpcError> + Send + Sync>;

/// The session a request is routed by.
pub(super) fn session_of<'a>(method: &str, params: Option<&'a Value>) -> Option<&'a str> {
    match method::route(method)? {
        Route::Session | Route::SessionOrAgent(_) => active::named(params?),
        _ => None,
    }
}

fn session_new(params: &Value) -> Option<&Value> {
    params.get("_meta")?.get(key::SESSION_NEW)
}

impl Hub {
    /// The server holding the request's session or question, else the core.
    pub(super) fn route(&self, method: &str, params: Option<&Value>) -> usize {
        let held = match method::route(method) {
            Some(Route::Question(id)) => params
                .and_then(|params| params.get(id)?.as_str())
                .and_then(|asked| self.questions.get(asked)),
            _ => session_of(method, params).and_then(|session| self.routes.get(session)),
        };
        held.copied().unwrap_or(CORE_INDEX)
    }

    /// The relayed server whose agent a request routed by agent asks for by its prefixed name,
    /// which is cut back to the server's own. One naming no agent may ask for the default, which
    /// may be a relayed server's.
    pub(super) fn route_by_agent(&self, method: &str, params: &mut Option<Value>) -> Option<usize> {
        let names_a_session = params
            .as_ref()
            .and_then(|params| params.get("sessionId"))
            .is_some_and(|session| !session.is_null());
        let by = match method::route(method)? {
            Route::Agent(by) => by,
            Route::SessionOrAgent(by) if !names_a_session => by,
            _ => return None,
        };
        let unnamed = if by.or_default {
            self.default_server
        } else {
            CORE_INDEX
        };
        let holder = match by.under {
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

    /// The parent a start on a relayed server names.
    pub(super) fn relayed_parent<'a>(
        &self,
        method: &str,
        params: Option<&'a Value>,
    ) -> Option<&'a str> {
        if method != method::NEW_SESSION {
            return None;
        }
        let parent = session_new(params?)?.get("parent")?.as_str()?;
        self.route_by_agent(method, &mut params.cloned())?;
        Some(parent)
    }

    /// Takes out of a start the parent the relayed `server` does not run: it would refuse the
    /// start (`docs/protocol/session-setup.md`).
    pub(super) fn drop_foreign_parent(&self, server: usize, params: Option<&mut Value>) {
        if server == CORE_INDEX {
            return;
        }
        let Some(new) = params
            .and_then(|params| params.get_mut("_meta")?.get_mut(key::SESSION_NEW))
            .and_then(Value::as_object_mut)
        else {
            return;
        };
        let is_foreign = new
            .get("parent")
            .and_then(Value::as_str)
            .is_some_and(|parent| self.routes.get(parent) != Some(&server));
        if is_foreign {
            new.remove("parent");
        }
    }

    pub(super) fn refused_start(&self, server: usize, params: Option<&Value>) -> Option<RpcError> {
        let relayed = self.relayed_id(server)?;
        let bare = params
            .and_then(|params| session_new(params)?.get("agent"))
            .and_then(Value::as_str);
        let agent = bare.map_or_else(
            || relayed.to_string(),
            |bare| names::prefixed(&relayed, bare),
        );
        (self.refuse_start)(&agent, &relayed)
    }
}
