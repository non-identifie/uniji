//! What the session tools answer from the session list.

use std::collections::BTreeMap;
use std::path::Path;

use uniji_protocol::session::{SessionInfo, SessionState};

/// The most sessions one `list_sessions` answer holds, so an agent can read it whole.
pub(super) const LISTED: usize = 100;

pub(super) fn listing(
    mut sessions: Vec<SessionInfo>,
    cwd: Option<&Path>,
) -> Result<String, String> {
    if let Some(cwd) = cwd {
        if !cwd.is_absolute() {
            return Err(format!("cwd must be absolute: {}", cwd.display()));
        }
        sessions.retain(|session| session.cwd.as_deref() == Some(cwd));
    }
    uniji_server::most_recent_first(&mut sessions);
    sessions.sort_by_key(|session| *session.status() == SessionState::Asleep);
    let left_out = sessions.len().saturating_sub(LISTED);
    sessions.truncate(LISTED);
    let rows: Vec<serde_json::Value> = sessions
        .iter()
        .map(|session| {
            serde_json::json!({
                "id": session.id,
                "agent": session.uniji.adapter,
                "state": crate::session::state_of(session),
                "title": session.title,
                "cwd": session.cwd,
                "parent": session.uniji.parent,
                "origin": origin_of(session),
            })
        })
        .collect();
    serde_json::to_string(&serde_json::json!({"sessions": rows, "left_out": left_out}))
        .map_err(|error| error.to_string())
}

/// Without what a side chat was asked about, whose text has no bound where the listing does.
fn origin_of(session: &SessionInfo) -> Option<serde_json::Value> {
    let origin = session.uniji.origin.as_ref()?;
    Some(serde_json::json!({"sessionId": origin.session_id, "kind": origin.kind}))
}

/// The details of the session `id` names, or of `caller` without one.
pub(super) fn details(
    sessions: &[SessionInfo],
    id: Option<&str>,
    caller: Option<&str>,
) -> Result<String, String> {
    let id = id
        .or(caller)
        .ok_or("this call names no session of its own: give an id from list_sessions")?;
    let session = sessions
        .iter()
        .find(|session| session.id == id)
        .ok_or_else(|| format!("no session {id}: list_sessions shows the ids there are"))?;
    let uniji = &session.uniji;
    let settings: Option<BTreeMap<_, _>> = uniji.settings.as_ref().map(|settings| {
        settings
            .iter()
            .map(|setting| (setting.config_id.to_string(), &setting.value))
            .collect()
    });
    serde_json::to_string(&serde_json::json!({
        "id": session.id,
        "agent": uniji.adapter,
        "title": session.title,
        "state": crate::session::state_of(session),
        "last_error": uniji.last_error,
        "needs_user": uniji.needs_user,
        "archived": crate::session::is_archived(session),
        "cwd": session.cwd,
        "settings": settings,
        "usage": uniji.usage,
        "checkout": uniji.checkout,
        "parent": uniji.parent,
        "origin": uniji.origin,
        "background": uniji.background,
        "background_paused": uniji.background_paused,
    }))
    .map_err(|error| error.to_string())
}

/// What a started session reads as. A failed listing only loses its directory: the session
/// already exists, so an error here would invite a retry that starts a second one.
pub(super) fn started_in(id: &str, listed: Result<Vec<SessionInfo>, String>) -> String {
    let cwd = listed
        .unwrap_or_default()
        .into_iter()
        .find(|session| session.id == id)
        .and_then(|session| session.cwd);
    match cwd {
        Some(cwd) => format!("Started session {id} in {}.", cwd.display()),
        None => format!("Started session {id}."),
    }
}

#[cfg(test)]
mod tests {
    use uniji_protocol::session::{SessionOrigin, SideChatRequest};

    use super::*;

    fn ids(answer: &serde_json::Value) -> Vec<&str> {
        answer["sessions"]
            .as_array()
            .expect("rows")
            .iter()
            .map(|row| row["id"].as_str().expect("an id"))
            .collect()
    }

    fn info(id: &str, state: &str, updated_minute: usize) -> SessionInfo {
        serde_json::from_value(serde_json::json!({
            "sessionId": id, "title": "t", "cwd": "/src/uniji",
            "updatedAt": format!("2026-12-24T{:02}:{:02}:00Z", updated_minute / 60, updated_minute % 60),
            "_meta": {"sh.uniji/session": {
                "agent": "claude-acp", "createdAt": 0, "state": state,
                "capabilities": {}, "promptCapabilities": {},
            }},
        }))
        .expect("a row")
    }

    fn asleep(count: usize) -> Vec<SessionInfo> {
        (0..count)
            .map(|minute| info(&format!("asleep-{minute}"), "_sh.uniji/asleep", minute))
            .collect()
    }

    fn answer(sessions: Vec<SessionInfo>, cwd: Option<&str>) -> serde_json::Value {
        serde_json::from_str(&listing(sessions, cwd.map(Path::new)).expect("lists"))
            .expect("a JSON object")
    }

    #[test]
    fn a_long_list_answers_awake_sessions_then_the_most_recent_and_counts_the_rest() {
        let mut sessions = asleep(120);
        sessions.push(info("old-idle", "idle", 0));
        sessions.push(info("old-running", "running", 1));

        let answer = answer(sessions, None);

        let ids = ids(&answer);
        assert_eq!(ids.len(), LISTED);
        assert_eq!(
            ids[..4],
            ["old-running", "old-idle", "asleep-119", "asleep-118"]
        );
        assert_eq!(ids[LISTED - 1], "asleep-22");
        assert_eq!(answer["left_out"], 22);
    }

    #[test]
    fn a_list_at_the_cap_leaves_none_out() {
        let answer = answer(asleep(LISTED), None);
        assert_eq!(ids(&answer).len(), LISTED);
        assert_eq!(answer["left_out"], 0);
    }

    #[test]
    fn a_full_list_answer_stays_under_50_000_characters() {
        let sessions = asleep(LISTED + 1)
            .into_iter()
            .enumerate()
            .map(|(at, mut session)| {
                session.id = format!("claude-acp:{at}:bebcf8e7-25e6-4c43-b72b-492e9fbb4147");
                session.title = "t".repeat(80);
                session.cwd = Some(format!("/{}", "d".repeat(119)).into());
                session.uniji.parent = Some(session.id.clone());
                let asked = SideChatRequest {
                    message_id: Some("bebcf8e7-25e6-4c43-b72b-492e9fbb4147".to_string()),
                    selection: Some("s".repeat(10_000)),
                };
                session.uniji.origin = Some(Box::new(SessionOrigin::side_chat(
                    session.id.clone(),
                    asked,
                )));
                session
            })
            .collect();

        let answer = listing(sessions, None).expect("lists");

        let read: serde_json::Value = serde_json::from_str(&answer).expect("a JSON object");
        assert_eq!(ids(&read).len(), LISTED);
        assert!(
            answer.chars().count() < 50_000,
            "{} characters",
            answer.chars().count()
        );
    }

    #[test]
    fn a_cwd_answers_its_sessions_alone_one_past_the_cap_included() {
        let mut sessions = asleep(120);
        sessions[0].cwd = Some("/src/loop".into());

        let every = answer(sessions.clone(), None);
        assert!(!ids(&every).contains(&"asleep-0"));

        for cwd in ["/src/loop", "/src/loop/"] {
            let narrowed = answer(sessions.clone(), Some(cwd));
            assert_eq!(ids(&narrowed), ["asleep-0"]);
            assert_eq!(narrowed["left_out"], 0);
        }
    }

    #[test]
    fn a_relative_cwd_is_refused() {
        let refused = listing(asleep(1), Some(Path::new("src/uniji"))).expect_err("refused");
        assert!(refused.contains("absolute"), "{refused}");
    }

    fn details_of(session: SessionInfo) -> serde_json::Value {
        let id = session.id.clone();
        serde_json::from_str(&details(&[session], Some(&id), None).expect("answers"))
            .expect("a JSON object")
    }

    #[test]
    fn details_answer_what_the_row_holds() {
        let session: SessionInfo = serde_json::from_value(serde_json::json!({
            "sessionId": "s", "title": "Review the parser", "cwd": "/src/uniji",
            "_meta": {"sh.uniji/session": {
                "agent": "claude-acp", "createdAt": 0, "state": "idle",
                "capabilities": {}, "promptCapabilities": {},
                "lastError": "out of quota", "needsUser": "Ready to merge",
                "settings": [
                    {"configId": "model", "name": "Model", "category": "model", "value": "Opus"},
                    {"configId": "ultracode", "name": "Ultracode", "value": false},
                ],
                "usage": {"used": 10, "size": 200, "measuredAt": 5},
                "checkout": {"isGit": true, "repo": "uniji", "branch": "main"},
                "parent": "p", "origin": {"sessionId": "o", "kind": "started"},
                "background": 2, "backgroundPaused": 1,
            }},
        }))
        .expect("a row");

        assert_eq!(
            details_of(session),
            serde_json::json!({
                "id": "s", "agent": "claude-acp", "title": "Review the parser", "state": "idle",
                "last_error": "out of quota", "needs_user": "Ready to merge", "archived": false,
                "cwd": "/src/uniji",
                "settings": {"model": "Opus", "ultracode": false},
                "usage": {"used": 10, "size": 200, "measuredAt": 5},
                "checkout": {"isGit": true, "repo": "uniji", "branch": "main"},
                "parent": "p", "origin": {"sessionId": "o", "kind": "started"},
                "background": 2, "background_paused": 1,
            })
        );
    }

    #[test]
    fn details_a_server_does_not_know_are_null() {
        let answer = details_of(info("s", "idle", 0));

        for unknown in ["last_error", "settings", "usage", "checkout", "background"] {
            assert_eq!(
                answer.get(unknown),
                Some(&serde_json::Value::Null),
                "{unknown}"
            );
        }
    }

    #[test]
    fn details_without_an_id_or_a_caller_ask_for_one() {
        let refused = details(&asleep(1), None, None).expect_err("refused");
        assert!(refused.contains("list_sessions"), "{refused}");
    }

    #[test]
    fn a_started_session_whose_listing_fails_still_names_the_session() {
        assert_eq!(
            started_in("stub:1:child", Err("the daemon is restarting".to_string())),
            "Started session stub:1:child."
        );
    }
}
