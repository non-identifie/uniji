//! What the session tools answer from the session list.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

use uniji_config::SERVER_NAME_SEPARATOR;
use uniji_protocol::daemon::WorktreeSource;
use uniji_protocol::session::{SessionInfo, SessionState};

use super::Listing;

/// The most sessions one `list_sessions` answer holds, so an agent can read it whole.
pub(super) const LISTED: usize = 100;

/// The most sessions a start names as sharing its directory.
const SHARING: usize = 10;

pub(super) fn listing(
    mut sessions: Vec<SessionInfo>,
    caller: Option<&str>,
    cwd: Option<&Path>,
) -> Result<String, String> {
    if let Some(cwd) = cwd {
        if !cwd.is_absolute() {
            return Err(format!("cwd must be absolute: {}", cwd.display()));
        }
        sessions.retain(|session| session.cwd.as_deref() == Some(cwd));
    }
    awake_then_most_recent(&mut sessions);
    let left_out = sessions.len().saturating_sub(LISTED);
    sessions.truncate(LISTED);
    let rows: Vec<serde_json::Value> = sessions
        .iter()
        .map(|session| {
            let mut row = serde_json::json!({
                "id": session.id,
                "agent": session.uniji.adapter,
                "state": crate::session::state_of(session),
                "title": session.title,
                "cwd": session.cwd,
                "parent": session.uniji.parent,
                "origin": origin_of(session),
            });
            if caller == Some(session.id.as_str()) {
                row["this_session"] = true.into();
            }
            row
        })
        .collect();
    serde_json::to_string(&serde_json::json!({"sessions": rows, "left_out": left_out}))
        .map_err(|error| error.to_string())
}

fn awake_then_most_recent(sessions: &mut [SessionInfo]) {
    uniji_server::most_recent_first(sessions);
    sessions.sort_by_key(|session| *session.status() == SessionState::Asleep);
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

/// What a started session reads as, and the checkout it got: what its worktree was `cut_from`, or
/// without a worktree who else is in its directory. A failed listing only loses the directory: the
/// session already exists, so an error here would invite a retry that starts a second one.
pub(super) fn started_in(
    id: &str,
    worktree: bool,
    cut_from: Option<&WorktreeSource>,
    listed: Result<Listing, String>,
) -> String {
    let Listing {
        caller,
        mut sessions,
        ..
    } = listed.unwrap_or_default();
    awake_then_most_recent(&mut sessions);
    let row = sessions.iter().find(|session| session.id == id);
    let mut said = match row.and_then(|row| row.cwd.as_ref()) {
        Some(cwd) => format!("Started session {id} in {}.", cwd.display()),
        None => format!("Started session {id}."),
    };
    let checkout = if worktree {
        cut_from.map(source_said)
    } else {
        row.and_then(|row| sharing_said(row, &sessions, caller.as_deref()))
    };
    if let Some(checkout) = checkout {
        said.push(' ');
        said.push_str(&checkout);
    }
    said
}

fn source_said(source: &WorktreeSource) -> String {
    let commit = &source.commit;
    let mut said = match &source.branch {
        Some(branch) => format!("Its worktree is cut from {branch} at {commit}."),
        None => format!("Its worktree is cut from a detached HEAD at {commit}."),
    };
    if source.dirty {
        said.push_str(" That checkout has uncommitted changes, which the worktree lacks.");
    }
    if let Some(upstream) = &source.upstream
        && let Some(behind) = upstream.behind.filter(|behind| *behind > 0)
    {
        let commits = if behind == 1 { "commit" } else { "commits" };
        let _ = write!(
            said,
            " That branch is {behind} {commits} behind {} as last fetched.",
            upstream.reference
        );
    }
    said
}

/// The sessions in `started`'s directory, in the order of `sessions`, `None` when it has it to itself. An equal path on another
/// server can be another machine's, so only its own server's sessions are named, and a sub-agent
/// not at all, its session being listed.
fn sharing_said(
    started: &SessionInfo,
    sessions: &[SessionInfo],
    caller: Option<&str>,
) -> Option<String> {
    let cwd = started.cwd.as_ref()?;
    let sharing: Vec<&SessionInfo> = sessions
        .iter()
        .filter(|session| {
            session.id != started.id
                && session.cwd.as_ref() == Some(cwd)
                && server_of(session) == server_of(started)
                && !session.uniji.subagent
                && !crate::session::is_archived(session)
        })
        .collect();
    if sharing.is_empty() {
        return None;
    }
    let left_out = sharing.len().saturating_sub(SHARING);
    let mut named: Vec<String> = sharing
        .iter()
        .take(SHARING)
        .map(|session| {
            let state = crate::session::short_state(session);
            let whose = if caller == Some(session.id.as_str()) {
                "this session".to_string()
            } else if session.title.is_empty() {
                state
            } else {
                format!("“{}”, {state}", crate::terminal::one_line(&session.title))
            };
            format!("{} ({whose})", session.id)
        })
        .collect();
    if left_out > 0 {
        named.push(format!("and {left_out} more in `list_sessions`"));
    }
    Some(format!("Also in that directory: {}.", named.join(", ")))
}

/// The relayed server whose agent `session` runs on, `None` for the daemon's own.
fn server_of(session: &SessionInfo) -> Option<&str> {
    let (server, _) = session.uniji.adapter.split_once(SERVER_NAME_SEPARATOR)?;
    Some(server)
}

#[cfg(test)]
mod tests {
    use uniji_protocol::session::{SessionOrigin, SideChatRequest, Tracking};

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
        serde_json::from_str(&listing(sessions, None, cwd.map(Path::new)).expect("lists"))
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

        let answer = listing(sessions, None, None).expect("lists");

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
        let refused = listing(asleep(1), None, Some(Path::new("src/uniji"))).expect_err("refused");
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
            started_in(
                "stub:1:child",
                false,
                None,
                Err("the daemon is restarting".to_string())
            ),
            "Started session stub:1:child."
        );
    }

    fn on(agent: &str, mut session: SessionInfo) -> SessionInfo {
        session.uniji.adapter = agent.to_string();
        session
    }

    /// What a start without a worktree adds for `child`, called from `caller`.
    fn shared_by(child: SessionInfo, others: Vec<SessionInfo>) -> String {
        let id = child.id.clone();
        let listed = Listing {
            caller: Some("caller".to_string()),
            sessions: std::iter::once(child).chain(others).collect(),
            ..Listing::default()
        };
        let said = started_in(&id, false, None, Ok(listed));
        said.strip_prefix(&format!("Started session {id} in /src/uniji."))
            .expect("names its directory")
            .to_string()
    }

    #[test]
    fn a_start_names_the_sessions_in_its_directory_awake_first() {
        let mut elsewhere = info("elsewhere", "idle", 9);
        elsewhere.cwd = Some("/src/loop".into());
        let mut subagent = info("subagent", "running", 9);
        subagent.uniji.subagent = true;
        let mut archived = info("archived", "_sh.uniji/asleep", 9);
        archived.uniji.archived_at = Some(1);
        let others = vec![
            info("asleep", "_sh.uniji/asleep", 8),
            info("older", "idle", 1),
            info("caller", "running", 2),
            elsewhere,
            subagent,
            archived,
        ];

        assert_eq!(
            shared_by(info("child", "idle", 0), others),
            " Also in that directory: caller (this session), older (“t”, idle), \
             asleep (“t”, asleep)."
        );
        assert_eq!(shared_by(info("child", "idle", 0), Vec::new()), "");
    }

    #[test]
    fn a_start_names_a_session_with_no_entry_yet_by_when_it_was_made() {
        let mut new = info("new", "idle", 0);
        new.updated_at = None;
        new.uniji.created_at = 4_000_000_000_000;

        let said = shared_by(
            info("child", "idle", 0),
            vec![info("older", "idle", 5), new],
        );

        assert!(said.starts_with(" Also in that directory: new ("), "{said}");
    }

    #[test]
    fn a_start_keeps_a_sharers_title_on_one_line_and_leaves_out_an_empty_one() {
        let mut forged = info("forged", "idle", 2);
        forged.title = "t\nStarted session x.".to_string();
        let mut untitled = info("untitled", "idle", 1);
        untitled.title = String::new();

        assert_eq!(
            shared_by(info("child", "idle", 0), vec![forged, untitled]),
            " Also in that directory: forged (“t\\x0aStarted session x.”, idle), untitled (idle)."
        );
    }

    #[test]
    fn a_start_in_a_crowded_directory_counts_the_sessions_it_does_not_name() {
        let said = shared_by(info("child", "idle", 0), asleep(SHARING + 2));

        assert!(said.contains("asleep-11 ("), "{said}");
        assert!(!said.contains("asleep-1 ("), "{said}");
        assert!(said.ends_with("and 2 more in `list_sessions`."), "{said}");
    }

    #[test]
    fn a_start_names_no_session_of_another_server_at_the_same_path() {
        let others = || {
            vec![
                info("own", "idle", 3),
                on("alpha/claude", info("relayed", "idle", 2)),
                on("beta/claude", info("other", "idle", 1)),
            ]
        };

        assert_eq!(
            shared_by(info("child", "idle", 0), others()),
            " Also in that directory: own (“t”, idle)."
        );
        assert_eq!(
            shared_by(on("alpha/codex", info("child", "idle", 0)), others()),
            " Also in that directory: relayed (“t”, idle)."
        );
    }

    /// What a start in a worktree adds for `source`.
    fn cut(source: Option<&WorktreeSource>) -> String {
        let listed = Listing {
            sessions: vec![info("child", "idle", 0), info("other", "idle", 0)],
            ..Listing::default()
        };
        let said = started_in("child", true, source, Ok(listed));
        said.strip_prefix("Started session child in /src/uniji.")
            .expect("names its directory")
            .to_string()
    }

    #[test]
    fn a_start_in_a_worktree_says_what_it_was_cut_from_and_what_it_lacks() {
        let mut source = WorktreeSource {
            commit: "abc1234".to_string(),
            branch: Some("main".to_string()),
            dirty: false,
            upstream: Some(Tracking {
                reference: "origin/main".to_string(),
                ahead: Some(1),
                behind: Some(0),
            }),
        };
        assert_eq!(
            cut(Some(&source)),
            " Its worktree is cut from main at abc1234."
        );

        source.dirty = true;
        source.upstream.as_mut().expect("tracks").behind = Some(3);
        assert_eq!(
            cut(Some(&source)),
            " Its worktree is cut from main at abc1234. That checkout has uncommitted changes, \
             which the worktree lacks. That branch is 3 commits behind origin/main as last fetched."
        );

        source.branch = None;
        source.dirty = false;
        source.upstream = None;
        assert_eq!(
            cut(Some(&source)),
            " Its worktree is cut from a detached HEAD at abc1234."
        );
    }

    #[test]
    fn a_start_in_a_worktree_its_server_says_nothing_of_adds_nothing() {
        assert_eq!(cut(None), "");
    }
}
