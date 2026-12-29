//! The session a command runs inside, read from what the daemon set on the
//! agent's process and what the agent sets on its own.

use anyhow::Result;
use uniji_protocol::session::SessionInfo;

use crate::exit::{ExitKind, Failure};

/// Reads one environment variable; [`std::env::var`] in the binary, a fixed
/// set in a test.
pub type Env<'a> = &'a (dyn Fn(&str) -> Option<String> + Sync);

pub(crate) const ADAPTER: &str = "UNIJI_ADAPTER";
const GENERATION: &str = "UNIJI_GENERATION";
/// One adapter process hosts many sessions, so only the agent knows which one
/// is its own.
const AGENT_SESSION: [&str; 2] = ["CLAUDE_CODE_SESSION_ID", "CODEX_THREAD_ID"];

struct Caller {
    adapter: String,
    agent_session_id: String,
}

impl Caller {
    fn from_env(env: Env<'_>) -> Option<Self> {
        let adapter = env(ADAPTER)?;
        env(GENERATION)?;
        let agent_session_id = AGENT_SESSION.iter().find_map(|name| env(name))?;
        Some(Self {
            adapter,
            agent_session_id,
        })
    }

    fn find<'r>(&self, rows: &'r [SessionInfo]) -> Option<&'r SessionInfo> {
        rows.iter().find(|row| {
            row.uniji.adapter == self.adapter
                && row.uniji.agent_session_id.as_deref() == Some(self.agent_session_id.as_str())
        })
    }
}

/// Whether this runs in an agent's process, whichever session that is: not every agent says its
/// own session id.
pub(crate) fn is_agents_process(env: Env<'_>) -> bool {
    env(ADAPTER).is_some() && env(GENERATION).is_some()
}

/// The row of the session this command runs inside.
pub(crate) fn calling<'r>(rows: &'r [SessionInfo], env: Env<'_>) -> Result<&'r SessionInfo> {
    let caller = Caller::from_env(env).ok_or_else(|| {
        Failure::error(
            ExitKind::Usage,
            "no session id given, and this does not run inside a Uniji session: pass <ID>",
        )
    })?;
    caller.find(rows).ok_or_else(|| {
        Failure::error(
            ExitKind::NotFound,
            format!(
                "this runs inside {} session {}, which the daemon does not list: pass <ID>",
                caller.adapter, caller.agent_session_id
            ),
        )
    })
}

/// The row of the session this command runs inside, when it runs inside one
/// the daemon lists.
pub(crate) fn calling_if_any<'r>(rows: &'r [SessionInfo], env: Env<'_>) -> Option<&'r SessionInfo> {
    Caller::from_env(env)?.find(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(adapter: &str, agent_session_id: &str) -> SessionInfo {
        serde_json::from_value(serde_json::json!({
            "sessionId": format!("{adapter}:1:{agent_session_id}"),
            "title": "t",
            "cwd": null,
            "_meta": {"sh.uniji/session": {
                "capabilities": {}, "promptCapabilities": {},
                "agent": adapter, "createdAt": 1, "state": "idle",
                "lastError": null,
                "agentSessionId": agent_session_id,
            }},
        }))
        .expect("a row")
    }

    fn env(
        pairs: &'static [(&'static str, &'static str)],
    ) -> impl Fn(&str) -> Option<String> + Sync {
        |name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_string())
        }
    }

    #[test]
    fn the_agents_own_id_on_its_adapter_finds_the_row() {
        let rows = [row("claude", "a1"), row("codex", "a1"), row("claude", "b2")];
        let inside = env(&[
            ("UNIJI_ADAPTER", "codex"),
            ("UNIJI_GENERATION", "4"),
            ("CODEX_THREAD_ID", "a1"),
        ]);
        let found = calling(&rows, &inside).expect("found");
        assert_eq!(found.id, "codex:1:a1");
    }

    #[test]
    fn outside_a_session_an_omitted_id_is_a_usage_error() {
        let rows = [row("claude", "a1")];
        let outside = env(&[("CLAUDE_CODE_SESSION_ID", "a1")]);
        let error = calling(&rows, &outside).expect_err("refused");
        assert_eq!(crate::exit::code_of(&error), 2);
        assert!(format!("{error:#}").contains("pass <ID>"), "{error:#}");
    }

    #[test]
    fn a_session_the_daemon_does_not_list_is_not_found() {
        let inside = env(&[
            ("UNIJI_ADAPTER", "claude"),
            ("UNIJI_GENERATION", "1"),
            ("CLAUDE_CODE_SESSION_ID", "gone"),
        ]);
        let error = calling(&[row("claude", "a1")], &inside).expect_err("refused");
        assert_eq!(crate::exit::code_of(&error), 10);
        assert!(calling_if_any(&[row("claude", "a1")], &inside).is_none());
    }
}
