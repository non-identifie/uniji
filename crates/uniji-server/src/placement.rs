//! Which moves of a session under another one a server refuses. The protocol's *Session setup*
//! page, § Moving a session, states the rules.

use std::collections::HashSet;

use uniji_protocol::RpcError;
use uniji_protocol::session::{SessionId, SessionInfo, SetParentRequest};

/// Where a session the server holds stands in the list's tree.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Placed {
    /// The session it sits under.
    pub parent: Option<SessionId>,
    /// An agent's own sub-agent, live or ended.
    pub subagent: bool,
    /// Out of the list until it is resumed.
    pub archived: bool,
}

impl From<&SessionInfo> for Placed {
    fn from(row: &SessionInfo) -> Self {
        Self {
            parent: row.uniji.parent.clone(),
            subagent: row.uniji.subagent,
            archived: row.archived == Some(true) || row.uniji.archived_at.is_some(),
        }
    }
}

/// Refuses a move the tree cannot take. `held` answers for each session the server holds, archived
/// ones included, since a chain of parents may run through one.
///
/// # Errors
///
/// `RESOURCE_NOT_FOUND` for a moved session `held` does not know, else `INVALID_PARAMS`.
pub fn check_move(
    asked: &SetParentRequest,
    held: impl Fn(&str) -> Option<Placed>,
) -> Result<(), RpcError> {
    let moved = &asked.session_id;
    let place = held(moved).ok_or_else(|| RpcError::unknown_session(moved))?;
    if place.subagent {
        return Err(RpcError::invalid_params(format!(
            "session {moved} is a sub-agent, which stays under its parent"
        )));
    }
    if place.archived {
        return Err(archived(moved));
    }
    let Some(parent) = &asked.parent else {
        return Ok(());
    };
    let target = held(parent)
        .ok_or_else(|| RpcError::invalid_params(format!("no session {parent} to move under")))?;
    if target.subagent {
        return Err(RpcError::invalid_params(format!(
            "session {parent} is a sub-agent, which takes no session under it"
        )));
    }
    if target.archived {
        return Err(archived(parent));
    }
    if sits_under(parent, moved, held) {
        return Err(RpcError::invalid_params(format!(
            "session {parent} is session {moved} or sits under it"
        )));
    }
    Ok(())
}

fn archived(session: &str) -> RpcError {
    RpcError::session_archived(format!("session {session} is archived; resume it first"))
}

/// Whether `session` is `above` or anywhere under it.
fn sits_under(session: &str, above: &str, held: impl Fn(&str) -> Option<Placed>) -> bool {
    let mut seen = HashSet::new();
    let mut at = Some(session.to_string());
    while let Some(id) = at {
        if id == above {
            return true;
        }
        at = held(&id).and_then(|place| place.parent);
        // A relayed server's rows may already hold a loop.
        if !seen.insert(id) {
            return false;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use uniji_protocol::error_code;

    use super::*;

    /// `root` > `child` > `grandchild`, `agent` a sub-agent of `root`, `filed` archived between
    /// `root` and `below`, `a` and `b` under each other.
    fn held(id: &str) -> Option<Placed> {
        let under = |parent: &str| Placed {
            parent: Some(parent.to_string()),
            ..Placed::default()
        };
        Some(match id {
            "root" | "other" => Placed::default(),
            "child" => under("root"),
            "grandchild" => under("child"),
            "agent" => Placed {
                subagent: true,
                ..under("root")
            },
            "filed" => Placed {
                archived: true,
                ..under("root")
            },
            "below" => under("filed"),
            "orphan" => under("deleted"),
            "a" => under("b"),
            "b" => under("a"),
            _ => return None,
        })
    }

    fn moving(session: &str, parent: Option<&str>) -> Result<(), RpcError> {
        check_move(
            &SetParentRequest {
                session_id: session.to_string(),
                parent: parent.map(str::to_string),
            },
            held,
        )
    }

    #[test]
    fn a_session_moves_under_another_or_to_the_top() {
        for (session, parent) in [
            ("grandchild", Some("root")),
            ("root", Some("other")),
            ("child", None),
            ("other", Some("orphan")),
            ("orphan", Some("other")),
            ("other", Some("a")),
        ] {
            assert_eq!(moving(session, parent), Ok(()), "{session} to {parent:?}");
        }
    }

    #[test]
    fn a_move_the_tree_cannot_take_is_refused() {
        for (session, parent, why) in [
            ("root", Some("root"), "or sits under it"),
            ("root", Some("child"), "or sits under it"),
            ("root", Some("grandchild"), "or sits under it"),
            ("root", Some("below"), "or sits under it"),
            ("other", Some("agent"), "takes no session under it"),
            ("agent", Some("other"), "stays under its parent"),
            ("agent", None, "stays under its parent"),
            ("root", Some("nobody"), "no session nobody"),
        ] {
            let refused = moving(session, parent).expect_err("refused");
            assert_eq!(refused.code, error_code::INVALID_PARAMS);
            assert!(refused.message.contains(why), "{}", refused.message);
        }
    }

    #[test]
    fn an_archived_session_neither_moves_nor_takes_one() {
        for (session, parent) in [("filed", None), ("other", Some("filed"))] {
            assert_eq!(
                moving(session, parent),
                Err(RpcError::session_archived(
                    "session filed is archived; resume it first"
                ))
            );
        }
    }

    #[test]
    fn a_row_is_archived_in_either_field() {
        let row = |archived: Option<bool>, archived_at: Option<u64>| {
            let mut row = serde_json::json!({
                "sessionId": "s", "title": "t", "cwd": null,
                "_meta": {"sh.uniji/session": {
                    "agent": "claude", "createdAt": 1, "archivedAt": archived_at,
                    "capabilities": {}, "promptCapabilities": {},
                }},
            });
            if let Some(archived) = archived {
                row["archived"] = archived.into();
            }
            let row = serde_json::from_value::<SessionInfo>(row).expect("a row");
            Placed::from(&row).archived
        };
        assert!(row(Some(true), None));
        assert!(row(None, Some(2)));
        assert!(!row(None, None));
    }

    #[test]
    fn a_session_the_server_does_not_hold_is_unknown() {
        assert_eq!(
            moving("nobody", None),
            Err(RpcError::unknown_session("nobody"))
        );
    }
}
