//! The method names a client calls, each answered with a result.

use crate::meta::key;

/// Opens a connection and exchanges both sides' capabilities.
pub const INITIALIZE: &str = "initialize";
/// ACP's `session/list`: the sessions a server holds, in one page.
pub const LIST_SESSIONS: &str = "session/list";
/// ACP's `session/new`: create a session and bind its agent.
pub const NEW_SESSION: &str = "session/new";
/// Only on a server that advertises `capabilities.session.options`.
pub const SESSION_OPTIONS: &str = "session/options";
/// A session's transcript and what waits on it.
pub const OPEN_SESSION: &str = "_sh.uniji/session/open";
/// Only on a server that advertises `capabilities.session._meta["sh.uniji/page"]`.
pub const PAGE: &str = "_sh.uniji/session/page";
/// ACP's `session/prompt`: send a prompt, answered with the message's id once it is inserted.
pub const PROMPT: &str = "session/prompt";
/// Store a file a client sends and answer the `resource_link` that names it.
/// Only on a server that advertises `sh.uniji/upload`.
pub const FILE_UPLOAD: &str = "_sh.uniji/file/upload";
/// Return the bytes a `resource_link` names, or a text file, an image or a PDF in a
/// browsable root. Only on a server that advertises `sh.uniji/fetch`.
pub const FILE_FETCH: &str = "_sh.uniji/file/fetch";
/// Answer a pending permission request. The first valid answer wins.
pub const PERMISSION_RESPOND: &str = "_sh.uniji/permission/respond";
/// Answer a pending elicitation.
pub const ELICITATION_RESPOND: &str = "_sh.uniji/elicitation/respond";
/// ACP's draft `session/set_title`: set a session's title, over any its agent volunteers.
pub const SET_TITLE: &str = "session/set_title";
/// Stop one tool call that advertises `capabilities.cancel`.
pub const TOOL_CALL_CANCEL: &str = "tool_call/cancel";
/// Stop one terminal that advertises `capabilities.cancel`.
pub const TERMINAL_CANCEL: &str = "terminal/cancel";
/// Gated per session by [`crate::session::SessionInfoCapabilities::rewind`].
pub const REWIND: &str = "_sh.uniji/session/rewind";
/// ACP's draft `session/rewind`: return a session to a cursor the server announced with
/// `capabilities.rewind`.
pub const SESSION_REWIND: &str = "session/rewind";
/// Gated per session by [`crate::session::SessionInfoCapabilities::fork`]. The source
/// session is never changed.
pub const FORK: &str = "session/fork";
/// ACP's `session/close`: stop the agent behind a session, which stays listed as it was.
pub const CLOSE: &str = "session/close";
/// ACP's `session/resume`: make a session active on the connection. An archived one is refused
/// and stays archived. It binds no agent unless it carries `configOptions`; otherwise the next
/// prompt does.
pub const RESUME: &str = "session/resume";
/// ACP's `session/delete`: remove a session and its transcript for good.
pub const DELETE: &str = "session/delete";
/// ACP's `session/archive`: free a session as a close does, then file it away.
pub const ARCHIVE: &str = "session/archive";
/// ACP's `session/unarchive`: return an archived session to the active list, binding no agent.
pub const UNARCHIVE: &str = "session/unarchive";
/// Clear a session's `unreadSince` on every client.
pub const MARK_READ: &str = "_sh.uniji/session/mark_read";
/// Pin, set aside or unmark a session on every client. Served only where
/// `capabilities.session._meta["sh.uniji/mark"]` lists a mark.
pub const SET_MARK: &str = "_sh.uniji/session/set_mark";
/// Move a session under another one, or to the top level, on every client. Only on a server that
/// advertises `capabilities.session._meta["sh.uniji/parent"]`.
pub const SET_PARENT: &str = "_sh.uniji/session/set_parent";
/// End a side chat's tie to its parent, which leaves it a session of its own. Only for a session
/// whose [`crate::session::SessionInfoMeta::side_chat`] says it is detachable.
pub const DETACH: &str = "_sh.uniji/session/detach";
/// Put aside what an agent asked of a person, on every client. Only on a server that advertises
/// `capabilities.session._meta["sh.uniji/attention"]`.
pub const DISMISS_ATTENTION: &str = "_sh.uniji/session/dismiss_attention";
/// Keep a session that is armed to archive when its turn ends. Only on a server that advertises
/// `capabilities.session._meta["sh.uniji/pendingArchive"]`.
pub const DISARM_ARCHIVE: &str = "_sh.uniji/session/disarm_archive";
/// What a session's worktree changed. Only on a server that advertises
/// `capabilities.session._meta["sh.uniji/diff"]`.
pub const DIFF: &str = "_sh.uniji/session/diff";
/// What a session's transcript names or holds. Only on a server that advertises
/// `capabilities.session._meta["sh.uniji/references"]`.
pub const REFERENCES: &str = "_sh.uniji/session/references";
/// Have a model explain a shell command an agent ran or asks to run. Gated per session by
/// [`crate::session::SessionInfoCapabilities::explain`].
pub const EXPLAIN: &str = "_sh.uniji/session/explain";
/// Bind a push endpoint for the events a client asks for.
pub const PUSH_REGISTER: &str = "_sh.uniji/push/register";
/// ACP's `session/set_config_option`: set one of the agent's own options, whatever the session is
/// doing.
pub const SET_CONFIG_OPTION: &str = "session/set_config_option";
/// Add a stream to those a connection receives. A connection that never calls it receives every
/// event but the `accounts` and `auth` topics'.
pub const SUBSCRIBE: &str = "_sh.uniji/subscribe";
/// List one directory inside a browsable root.
pub const LIST_DIRECTORY: &str = "_sh.uniji/directory/list";
/// The agents `initialize` advertised, read again: a server's set can
/// change while a connection stays open.
pub const LIST_AGENTS: &str = "_sh.uniji/agent/list";
/// The accounts the server knows. Served where `sh.uniji/accounts` is declared.
pub const LIST_ACCOUNTS: &str = "_sh.uniji/account/list";
/// Whether an agent is signed in, and how it can be. Served, as the two below are, where
/// `sh.uniji/auth` is declared.
pub const AUTH_STATUS: &str = "_sh.uniji/auth/status";
/// Sign an agent in, asking the calling connection alone what the agent needs.
pub const AUTH_LOGIN: &str = "_sh.uniji/auth/login";
/// Sign an agent out.
pub const AUTH_LOGOUT: &str = "_sh.uniji/auth/logout";

/// Every method above.
pub const ALL: &[&str] = &[
    INITIALIZE,
    LIST_SESSIONS,
    NEW_SESSION,
    SESSION_OPTIONS,
    OPEN_SESSION,
    PAGE,
    PROMPT,
    FILE_UPLOAD,
    FILE_FETCH,
    PERMISSION_RESPOND,
    ELICITATION_RESPOND,
    SET_TITLE,
    TOOL_CALL_CANCEL,
    TERMINAL_CANCEL,
    REWIND,
    SESSION_REWIND,
    FORK,
    CLOSE,
    RESUME,
    DELETE,
    ARCHIVE,
    UNARCHIVE,
    MARK_READ,
    SET_MARK,
    SET_PARENT,
    DETACH,
    DISMISS_ATTENTION,
    DISARM_ARCHIVE,
    DIFF,
    REFERENCES,
    EXPLAIN,
    PUSH_REGISTER,
    SET_CONFIG_OPTION,
    SUBSCRIBE,
    LIST_DIRECTORY,
    LIST_AGENTS,
    LIST_ACCOUNTS,
    AUTH_STATUS,
    AUTH_LOGIN,
    AUTH_LOGOUT,
];

/// What a hub relaying other servers routes a request by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Route {
    /// The server holding the session `sessionId` names, else the hub's own core.
    Session,
    /// The server of the agent it names.
    Agent(ByAgent),
    /// The session when `sessionId` names one, else the agent.
    SessionOrAgent(ByAgent),
    /// The server that asked the question this params member names, else the core.
    Question(&'static str),
    /// Every server.
    Every,
    /// The hub's own core.
    Core,
}

/// Where a request names its agent, and where one naming none goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ByAgent {
    /// The `_meta` member holding `agent`; `None` for `agent` in the params.
    pub under: Option<&'static str>,
    /// Whether naming none reaches the default agent's server rather than the core.
    pub or_default: bool,
}

/// The route of a method in [`ALL`]; `None` for any other.
#[must_use]
pub fn route(method: &str) -> Option<Route> {
    Some(match method {
        OPEN_SESSION | PAGE | PROMPT | FILE_UPLOAD | SET_TITLE | TOOL_CALL_CANCEL
        | TERMINAL_CANCEL | REWIND | SESSION_REWIND | FORK | CLOSE | RESUME | DELETE | ARCHIVE
        | UNARCHIVE | MARK_READ | SET_MARK | SET_PARENT | DETACH | DISMISS_ATTENTION
        | DISARM_ARCHIVE | DIFF | REFERENCES | EXPLAIN | SET_CONFIG_OPTION => Route::Session,
        NEW_SESSION => Route::Agent(ByAgent {
            under: Some(key::SESSION_NEW),
            or_default: true,
        }),
        LIST_DIRECTORY => Route::Agent(ByAgent {
            under: None,
            or_default: false,
        }),
        SESSION_OPTIONS => Route::SessionOrAgent(ByAgent {
            under: Some(key::SESSION_OPTIONS),
            or_default: true,
        }),
        FILE_FETCH => Route::SessionOrAgent(ByAgent {
            under: None,
            or_default: false,
        }),
        PERMISSION_RESPOND => Route::Question("permissionId"),
        ELICITATION_RESPOND => Route::Question("elicitationId"),
        INITIALIZE | LIST_SESSIONS | LIST_AGENTS | LIST_ACCOUNTS | SUBSCRIBE => Route::Every,
        PUSH_REGISTER | AUTH_STATUS | AUTH_LOGIN | AUTH_LOGOUT => Route::Core,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use crate::{method, notification};

    #[test]
    fn session_setup_methods_take_acp_names() {
        assert_eq!(method::NEW_SESSION, "session/new");
        assert_eq!(method::LIST_SESSIONS, "session/list");
        assert_eq!(method::OPEN_SESSION, "_sh.uniji/session/open");
        assert_eq!(method::SET_TITLE, "session/set_title");
        assert_eq!(method::CLOSE, "session/close");
        assert_eq!(method::RESUME, "session/resume");
        assert_eq!(method::DELETE, "session/delete");
        assert_eq!(notification::SESSION_DELETED, "_sh.uniji/session/deleted");
    }

    #[test]
    fn every_method_states_a_route() {
        for name in method::ALL {
            assert!(method::route(name).is_some(), "{name} states no route");
        }
    }

    #[test]
    fn all_lists_every_method_once() {
        let declared = include_str!("method.rs")
            .lines()
            .filter(|line| line.starts_with("pub const ") && line.contains(": &str"))
            .count();
        let listed: std::collections::BTreeSet<_> = method::ALL.iter().collect();
        assert_eq!(listed.len(), declared);
        assert_eq!(method::ALL.len(), declared);
    }
}
