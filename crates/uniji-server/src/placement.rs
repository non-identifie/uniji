//! Which moves of a session under another one a server refuses, and which detaches of a side chat.
//! The protocol's *Session setup* page, § Moving a session and § Detaching a side chat, states the
//! rules.

use std::collections::HashSet;

use uniji_protocol::RpcError;
use uniji_protocol::session::{SessionId, SessionInfo, SetParentRequest, SideChat};

/// Where a session the server holds stands in the list's tree.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Placed {
    /// The session it sits under.
    pub parent: Option<SessionId>,
    /// An agent's own sub-agent, live or ended.
    pub subagent: bool,
    /// Out of the list until it is unarchived.
    pub archived: bool,
    /// A side chat tied to its parent.
    pub side_chat: Option<SideChat>,
}

impl From<&SessionInfo> for Placed {
    fn from(row: &SessionInfo) -> Self {
        Self {
            parent: row.uniji.parent.clone(),
            subagent: row.uniji.subagent,
            archived: row.archived == Some(true) || row.uniji.archived_at.is_some(),
            side_chat: row.uniji.side_chat,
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
    if place.side_chat.is_some() {
        return Err(RpcError::invalid_params(format!(
            "session {moved} is a side chat, which stays under its parent until it is detached"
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

/// Refuses to detach a session that `place`, where the server holds it, does not let go.
///
/// # Errors
///
/// `RESOURCE_NOT_FOUND` for a session the server does not hold, else `INVALID_PARAMS`.
pub fn check_detach(session: &str, place: Option<&Placed>) -> Result<(), RpcError> {
    let place = place.ok_or_else(|| RpcError::unknown_session(session))?;
    match place.side_chat {
        None => Err(RpcError::not_detachable(format!(
            "session {session} is not a side chat tied to its parent"
        ))),
        Some(SideChat { detachable: false }) => Err(RpcError::not_detachable(format!(
            "side chat {session} cannot be detached from its parent"
        ))),
        Some(SideChat { detachable: true }) if place.archived => Err(archived(session)),
        Some(SideChat { detachable: true }) => Ok(()),
    }
}

/// The refusal of a request an archived session does not take, its `session/resume` included.
#[must_use]
pub fn archived(session: &str) -> RpcError {
    RpcError::session_archived(format!("session {session} is archived; unarchive it first"))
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

    /// `root` > `child` > `grandchild`, `agent` a sub-agent of `root`, `aside` a side chat tied to
    /// `root`, `filed` archived between `root` and `below`, `a` and `b` under each other.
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
            "aside" => Placed {
                side_chat: Some(SideChat { detachable: true }),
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
            ("other", Some("aside")),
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
            ("aside", Some("other"), "until it is detached"),
            ("aside", None, "until it is detached"),
            ("root", Some("nobody"), "no session nobody"),
        ] {
            let refused = moving(session, parent).expect_err("refused");
            assert_eq!(refused.code, error_code::INVALID_PARAMS);
            assert!(refused.message.contains(why), "{}", refused.message);
        }
    }

    #[test]
    fn only_a_listed_side_chat_its_server_lets_go_is_detached() {
        let tied = |detachable| Placed {
            side_chat: Some(SideChat { detachable }),
            ..Placed::default()
        };
        let filed = Placed {
            archived: true,
            ..tied(true)
        };
        let reason = |place: &Placed| {
            check_detach("s", Some(place)).map_err(|error| error.reason().map(str::to_string))
        };

        assert_eq!(reason(&tied(true)), Ok(()));
        for refused in [Placed::default(), tied(false)] {
            assert_eq!(reason(&refused), Err(Some("notDetachable".to_string())));
        }
        assert_eq!(reason(&filed), Err(Some("sessionArchived".to_string())));
        assert_eq!(
            check_detach("nobody", None),
            Err(RpcError::unknown_session("nobody"))
        );
    }

    #[test]
    fn an_archived_session_neither_moves_nor_takes_one() {
        for (session, parent) in [("filed", None), ("other", Some("filed"))] {
            assert_eq!(
                moving(session, parent),
                Err(RpcError::session_archived(
                    "session filed is archived; unarchive it first"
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
