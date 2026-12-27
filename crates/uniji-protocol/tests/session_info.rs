//! The session row, `SessionInfo`, read and written under its wire names.

// allow-expect-in-tests covers only `#[test]` functions, and a helper panicking
// is how a test reports a broken fixture.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::PathBuf;

use serde::Deserialize;
use serde_json::json;
use uniji_protocol::initialize::MarkKind;
use uniji_protocol::session::*;
use uniji_protocol::session_options::{SessionConfigId, SessionConfigOptionCategory};

fn summary_at(activity: Option<u64>) -> SessionInfo {
    SessionInfo {
        id: "abc".to_string(),
        title: "Session 1".to_string(),
        cwd: Some(PathBuf::from("/tmp/work")),
        updated_at: activity.map(|_| "1970-01-01T00:00:00.009Z".to_string()),
        additional_directories: Vec::new(),
        archived: None,
        uniji: SessionInfoMeta {
            adapter: "agent-b".to_string(),
            created_at: 7,
            state: Some(SessionState::Running),
            last_error: None,
            headline: None,
            capabilities: SessionInfoCapabilities::default(),
            prompt_capabilities: Box::default(),
            archived_at: None,
            usage: None,
            account: None,
            settings: None,
            checkout: None,
            last_prompt_at: None,
            turn_started_at: None,
            agent_session_id: None,
            background: None,
            background_paused: None,
            unread_since: None,
            mark: SessionMark::Unmarked,
            needs_user: None,
            attention: None,
            pending_archive: None,
            unattended: false,
            parent: None,
            origin: None,
            subagent: false,
        },
        extensions: serde_json::Map::new(),
    }
}

fn summary_with_session_info() -> SessionInfo {
    SessionInfo {
        uniji: SessionInfoMeta {
            settings: Some(vec![
                SettingReading {
                    config_id: SessionConfigId::new("model"),
                    name: "Model".to_string(),
                    category: Some(SessionConfigOptionCategory::Model),
                    value: SettingValue::Label("Opus 5.5".to_string()),
                },
                SettingReading {
                    config_id: SessionConfigId::new("feature:fast"),
                    name: "Fast mode".to_string(),
                    category: None,
                    value: SettingValue::Toggle(true),
                },
            ]),
            checkout: Some(Box::new(Checkout {
                is_git: true,
                repo: Some("app".to_string()),
                branch: Some("feat/x".to_string()),
                dirty: Some(true),
                worktree: Some(WorktreeKind::Managed),
                main_checkout: Some("/Users/demo/Code/app".to_string()),
                base: Some(Tracking {
                    reference: "main".to_string(),
                    ahead: Some(3),
                    behind: Some(0),
                }),
                upstream: Some(Tracking {
                    reference: "origin/feat/x".to_string(),
                    ahead: None,
                    behind: None,
                }),
                kept: None,
            })),
            last_prompt_at: Some(1_760_000_000_000),
            turn_started_at: Some(1_760_000_100_000),
            agent_session_id: Some("9c3f6a7d".to_string()),
            ..summary_at(Some(9)).uniji
        },
        ..summary_at(Some(9))
    }
}

#[test]
fn session_info_travels_under_its_wire_names() {
    let value = serde_json::to_value(summary_with_session_info()).expect("serializes");
    assert_eq!(
        value["_meta"]["sh.uniji/session"]["settings"],
        json!([
            {"configId": "model", "name": "Model", "category": "model", "value": "Opus 5.5"},
            {"configId": "feature:fast", "name": "Fast mode", "value": true},
        ])
    );
    assert_eq!(
        value["_meta"]["sh.uniji/session"]["checkout"],
        json!({
            "isGit": true, "repo": "app", "branch": "feat/x", "dirty": true, "worktree": "managed",
            "mainCheckout": "/Users/demo/Code/app",
            "base": {"ref": "main", "ahead": 3, "behind": 0},
            "upstream": {"ref": "origin/feat/x", "ahead": null, "behind": null},
        })
    );
    assert_eq!(
        value["_meta"]["sh.uniji/session"]["lastPromptAt"],
        1_760_000_000_000_u64
    );
    assert_eq!(
        value["_meta"]["sh.uniji/session"]["turnStartedAt"],
        1_760_000_100_000_u64
    );
    assert_eq!(
        value["_meta"]["sh.uniji/session"]["agentSessionId"],
        "9c3f6a7d"
    );
    let back: SessionInfo = serde_json::from_value(value).expect("round-trips");
    assert_eq!(back, summary_with_session_info());
}

#[test]
fn a_non_git_checkout_is_one_member() {
    let checkout = Checkout {
        is_git: false,
        repo: None,
        branch: None,
        dirty: None,
        worktree: None,
        main_checkout: None,
        base: None,
        upstream: None,
        kept: None,
    };
    assert_eq!(
        serde_json::to_value(&checkout).expect("serializes"),
        json!({"isGit": false})
    );
}

#[test]
fn an_unknown_worktree_kind_is_kept() {
    let checkout: Checkout =
        serde_json::from_value(json!({"isGit": true, "worktree": "vendor"})).expect("decodes");
    assert_eq!(
        checkout.worktree,
        Some(WorktreeKind::Other("vendor".to_string()))
    );
}

#[test]
fn a_reader_of_the_base_members_reads_the_new_summary() {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    // Only decoding is under test.
    #[allow(dead_code)]
    struct Before {
        session_id: String,
        title: String,
        cwd: Option<PathBuf>,
        #[serde(rename = "_meta")]
        meta: BeforeMeta,
    }
    #[derive(Deserialize)]
    // Only decoding is under test.
    #[allow(dead_code)]
    struct BeforeMeta {
        #[serde(rename = "sh.uniji/session")]
        session: BeforeSession,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    // Only decoding is under test.
    #[allow(dead_code)]
    struct BeforeSession {
        agent: String,
        created_at: u64,
        state: SessionState,
        last_error: Option<String>,
        headline: Option<String>,
        archived_at: Option<u64>,
        account: Option<String>,
    }
    let value = serde_json::to_value(summary_with_session_info()).expect("serializes");
    serde_json::from_value::<Before>(value).expect("the new members are additive");
}

#[test]
fn the_summary_takes_acp_session_info_names() {
    let value = serde_json::to_value(summary_at(Some(9))).expect("serializes");

    assert_eq!(
        value,
        json!({
            "sessionId": "abc",
            "title": "Session 1",
            "cwd": "/tmp/work",
            "updatedAt": "1970-01-01T00:00:00.009Z",
            "_meta": {"sh.uniji/session": {
                "agent": "agent-b",
                "createdAt": 7,
                "state": "running",
                "lastError": null,
                "headline": null,
                "capabilities": {},
                "promptCapabilities": {},
                "archivedAt": null,
                "usage": null,
                "account": null,
                "settings": null,
                "checkout": null,
                "lastPromptAt": null,
                "turnStartedAt": null,
                "agentSessionId": null,
            }},
        })
    );
}

#[test]
fn a_session_with_no_activity_has_no_updated_at() {
    let value = serde_json::to_value(summary_at(None)).expect("serializes");
    assert!(value.get("updatedAt").is_none());
}

#[test]
fn needs_user_round_trips() {
    let summary = SessionInfo {
        uniji: SessionInfoMeta {
            needs_user: Some("The draft is ready for a read".to_string()),
            ..summary_at(None).uniji
        },
        ..summary_at(None)
    };
    let value = serde_json::to_value(&summary).expect("serializes");
    assert_eq!(
        value["_meta"]["sh.uniji/session"]["needsUser"],
        json!("The draft is ready for a read")
    );
    let read: SessionInfo = serde_json::from_value(value).expect("decodes");
    assert_eq!(read, summary);
}

#[test]
fn a_request_sits_beside_needs_user_with_its_details_left_out_when_absent() {
    let attention = |details: Option<&str>| {
        let summary = SessionInfo {
            uniji: SessionInfoMeta {
                attention: Some(AttentionRequest {
                    details: details.map(str::to_string),
                }),
                ..summary_at(None).uniji
            },
            ..summary_at(None)
        };
        let value = serde_json::to_value(&summary).expect("serializes");
        let read: SessionInfo = serde_json::from_value(value.clone()).expect("decodes");
        assert_eq!(read, summary);
        value["_meta"]["sh.uniji/session"]["attention"].clone()
    };
    assert_eq!(attention(None), json!({}));
    assert_eq!(attention(Some("Read it")), json!({"details": "Read it"}));
    let absent = serde_json::to_value(summary_at(None)).expect("serializes");
    assert!(
        absent["_meta"]["sh.uniji/session"]
            .get("attention")
            .is_none()
    );
}

#[test]
fn a_pending_archive_is_absent_when_none_and_keeps_a_value_it_does_not_know() {
    let sent = |pending: Option<PendingArchive>| {
        let mut summary = summary_at(None);
        summary.uniji.pending_archive = pending;
        let value = serde_json::to_value(&summary).expect("serializes");
        let read: SessionInfo = serde_json::from_value(value.clone()).expect("decodes");
        assert_eq!(read, summary);
        value["_meta"]["sh.uniji/session"]
            .get("pendingArchive")
            .cloned()
    };
    assert_eq!(sent(None), None);
    assert_eq!(sent(Some(PendingArchive::Armed)), Some(json!("armed")));
    assert_eq!(
        sent(Some(PendingArchive::Checking)),
        Some(json!("checking"))
    );
    assert_eq!(
        sent(Some(PendingArchive::Other("later".to_string()))),
        Some(json!("later"))
    );
}

#[test]
fn background_and_unread_round_trip() {
    let summary = SessionInfo {
        uniji: SessionInfoMeta {
            background: Some(2),
            unread_since: Some(1_760_000_000_000),
            ..summary_at(None).uniji
        },
        ..summary_at(None)
    };
    let value = serde_json::to_value(&summary).expect("serializes");
    assert_eq!(value["_meta"]["sh.uniji/session"]["background"], json!(2));
    assert_eq!(
        value["_meta"]["sh.uniji/session"]["unreadSince"],
        json!(1_760_000_000_000_u64)
    );
    let read: SessionInfo = serde_json::from_value(value).expect("decodes");
    assert_eq!(read, summary);
}

#[test]
fn a_row_keeps_the_meta_keys_beside_its_own() {
    let mut value = serde_json::to_value(summary_at(None)).expect("serializes");
    assert_eq!(
        value["_meta"].as_object().map(serde_json::Map::len),
        Some(1)
    );
    value["_meta"]["vendor/x"] = json!({"a": 1});
    let read: SessionInfo = serde_json::from_value(value.clone()).expect("decodes");
    assert_eq!(
        read.extension::<serde_json::Value>("vendor/x"),
        Some(json!({"a": 1}))
    );
    assert_eq!(read.extensions.len(), 1);
    assert_eq!(serde_json::to_value(&read).expect("serializes"), value);

    let mut written = summary_at(None);
    written.set_extension("vendor/y", &json!({"b": 2}));
    let value = serde_json::to_value(&written).expect("serializes");
    assert_eq!(value["_meta"]["vendor/y"], json!({"b": 2}));
    assert!(value["_meta"]["sh.uniji/session"].is_object());
}

#[test]
fn no_extension_replaces_the_session_summary() {
    let mut written = summary_at(None);
    written.set_extension("sh.uniji/session", &json!(1));
    assert!(written.extensions.is_empty());
    written
        .extensions
        .insert("sh.uniji/session".to_string(), json!(1));
    let text = serde_json::to_string(&written).expect("serializes");
    assert_eq!(text.matches("\"sh.uniji/session\"").count(), 1, "{text}");
    let value = serde_json::to_value(&written).expect("serializes");
    assert!(value["_meta"]["sh.uniji/session"].is_object());
}

#[test]
fn a_mark_round_trips_by_its_wire_name() {
    for (mark, wire) in [
        (SessionMark::Pinned, "pinned"),
        (SessionMark::SetAside, "set_aside"),
    ] {
        let summary = SessionInfo {
            uniji: SessionInfoMeta {
                mark: mark.clone(),
                ..summary_at(None).uniji
            },
            ..summary_at(None)
        };
        let value = serde_json::to_value(&summary).expect("serializes");
        assert_eq!(value["_meta"]["sh.uniji/session"]["mark"], json!(wire));
        let read: SessionInfo = serde_json::from_value(value).expect("decodes");
        assert_eq!(read.uniji.mark, mark);
    }
    let explicit = summary_with(&[("mark", json!("default"))]);
    assert_eq!(explicit.uniji.mark, SessionMark::Unmarked);
}

#[test]
fn a_set_aside_mark_is_known_and_parked_is_not() {
    let mark = |wire: &str| summary_with(&[("mark", json!(wire))]).uniji.mark;
    assert!(!matches!(mark("set_aside"), SessionMark::Other(_)));
    assert_eq!(mark("parked"), SessionMark::Other("parked".to_string()));

    let listed = |wire: &str| serde_json::from_value::<MarkKind>(json!(wire));
    assert!(listed("set_aside").is_ok());
    assert!(listed("parked").is_err());
}

#[test]
fn an_unheard_of_mark_is_kept_rather_than_failing_the_summary() {
    let summary = summary_with(&[("mark", json!("starred"))]);
    assert_eq!(
        summary.uniji.mark,
        SessionMark::Other("starred".to_string())
    );
    let value = serde_json::to_value(&summary).expect("serializes");
    assert_eq!(value["_meta"]["sh.uniji/session"]["mark"], json!("starred"));
}

#[test]
fn a_summary_decodes_from_acps_session_info_names() {
    let summary = summary_with(&[("updatedAt", json!("2025-09-26T07:02:03.456Z"))]);
    assert_eq!(summary.id, "abc");
    assert_eq!(
        summary.updated_at.as_deref(),
        Some("2025-09-26T07:02:03.456Z")
    );
}

#[test]
fn capabilities_read_absent_or_null_as_unsupported() {
    for unsupported in [json!({}), json!({"cancel": null, "steer": null})] {
        let read: SessionInfoCapabilities = serde_json::from_value(unsupported).expect("decodes");
        assert_eq!(read, SessionInfoCapabilities::default());
    }
    let both: SessionInfoCapabilities =
        serde_json::from_value(json!({"cancel": {}, "steer": {}})).expect("decodes");
    assert!(both.cancel.is_some() && both.steer.is_some());
}

#[test]
fn capabilities_read_an_absent_rewind_as_unsupported() {
    for unsupported in [json!({}), json!({"rewind": null})] {
        let read: SessionInfoCapabilities = serde_json::from_value(unsupported).expect("decodes");
        assert_eq!(read.rewind, None);
    }
    let read: SessionInfoCapabilities = serde_json::from_value(
        json!({"rewind": {"modes": ["conversation", "both"], "duringTurn": "stop"}}),
    )
    .expect("decodes");
    assert_eq!(
        read.rewind,
        Some(RewindCapability {
            modes: vec![RewindMode::Conversation, RewindMode::Both],
            during_turn: RewindDuringTurn::Stop,
        })
    );
}

#[test]
fn capabilities_read_an_absent_fork_as_unsupported() {
    for unsupported in [json!({}), json!({"fork": null})] {
        let read: SessionInfoCapabilities = serde_json::from_value(unsupported).expect("decodes");
        assert_eq!(read.fork, None);
    }
    let read: SessionInfoCapabilities =
        serde_json::from_value(json!({"fork": {"history": ["verbatim", "context"]}}))
            .expect("decodes");
    assert_eq!(
        read.fork,
        Some(ForkCapability {
            history: vec![ForkHistory::Verbatim, ForkHistory::Context],
            side_chat: false,
        })
    );
}

#[test]
fn prompt_capabilities_travel_under_acps_name() {
    let summary = summary_with(&[(
        "promptCapabilities",
        json!({"image": {}, "embeddedContext": {}}),
    )]);
    assert!(summary.uniji.prompt_capabilities.image.is_some());
    assert!(summary.uniji.prompt_capabilities.embedded_context.is_some());
    assert!(summary.uniji.prompt_capabilities.audio.is_none());
}

#[test]
fn a_summary_without_a_member_that_is_never_null_does_not_decode() {
    for member in ["agent", "createdAt", "capabilities", "promptCapabilities"] {
        let mut wire = wire_summary("abc");
        assert!(serde_json::from_value::<SessionInfo>(wire.clone()).is_ok());
        wire["_meta"]["sh.uniji/session"]
            .as_object_mut()
            .expect("an object")
            .remove(member);
        assert!(
            serde_json::from_value::<SessionInfo>(wire).is_err(),
            "{member}"
        );
    }
}

#[test]
fn an_absent_nullable_member_reads_as_null() {
    let summary: SessionInfo = serde_json::from_value(json!({
        "sessionId": "abc",
        "title": "Session 1",
        "_meta": {"sh.uniji/session": {
            "agent": "agent-a",
            "createdAt": 0,
            "state": "idle",
            "capabilities": {},
            "promptCapabilities": {},
        }},
    }))
    .expect("decodes");
    assert_eq!(summary, summary_with(&[]));
}

fn wire_summary(id: &str) -> serde_json::Value {
    json!({
        "sessionId": id,
        "title": "Session 1",
        "cwd": null,
        "_meta": {"sh.uniji/session": {
            "agent": "agent-a",
            "createdAt": 0,
            "state": "idle",
            "lastError": null,
            "headline": null,
            "capabilities": {},
            "promptCapabilities": {},
            "archivedAt": null,
            "usage": null,
            "account": null,
            "settings": null,
            "checkout": null,
            "lastPromptAt": null,
            "turnStartedAt": null,
            "agentSessionId": null,
        }},
    })
}

fn summary_with(extra: &[(&str, serde_json::Value)]) -> SessionInfo {
    let mut wire = wire_summary("abc");
    for (key, value) in extra {
        if ["cwd", "updatedAt", "archived"].contains(key) {
            wire[*key] = value.clone();
        } else {
            wire["_meta"]["sh.uniji/session"][*key] = value.clone();
        }
    }
    serde_json::from_value(wire).expect("a summary")
}

#[test]
fn a_summary_names_its_account() {
    let summary = summary_with(&[("account", json!("agent-a:3f1c2e7a"))]);
    assert_eq!(summary.uniji.account.as_deref(), Some("agent-a:3f1c2e7a"));
}

/// The trouble a failing session reports, round-tripped the same way
/// `updatedAt` is above: this is the field an expired credential's
/// row exists for, so it must survive the wire and stay distinguishable
/// from "nothing went wrong".
#[test]
fn a_summarys_last_error_survives_the_wire() {
    let summary = summary_with(&[("lastError", json!("401 Unauthorized: token expired"))]);
    assert_eq!(
        summary.uniji.last_error.as_deref(),
        Some("401 Unauthorized: token expired")
    );
}

#[test]
fn every_session_status_round_trips_through_its_wire_spelling() {
    for (status, wire) in [
        (SessionState::Running, "\"running\""),
        (SessionState::RequiresAction, "\"requires_action\""),
        (SessionState::Idle, "\"idle\""),
        (SessionState::Asleep, "\"_sh.uniji/asleep\""),
        (SessionState::Lost, "\"_sh.uniji/lost\""),
    ] {
        let encoded = serde_json::to_string(&status).expect("a status encodes");
        assert_eq!(encoded, wire);
        let decoded: SessionState =
            serde_json::from_str(wire).expect("a status decodes from its own spelling");
        assert_eq!(decoded, status);
    }
}

#[test]
fn an_unheard_of_status_decodes_as_other() {
    let decoded: SessionState = serde_json::from_str("\"queued\"").expect("decodes");
    assert_eq!(decoded, SessionState::Other("queued".to_string()));
    assert_eq!(
        serde_json::to_string(&decoded).expect("encodes"),
        "\"queued\""
    );
}

#[test]
fn an_unknown_status_is_not_bound() {
    assert!(!SessionState::Other("queued".to_string()).is_bound());
    assert!(!SessionState::Asleep.is_bound());
    assert!(!SessionState::Lost.is_bound());
    assert!(SessionState::Running.is_bound());
    assert!(SessionState::RequiresAction.is_bound());
    assert!(SessionState::Idle.is_bound());
}

#[test]
fn a_list_with_an_unknown_status_still_decodes() {
    let row = |id: &str, status: &str| {
        let mut row = wire_summary(id);
        row["_meta"]["sh.uniji/session"]["state"] = json!(status);
        row
    };
    let result: ListSessionsResponse = serde_json::from_value(json!({
        "sessions": [row("a", "idle"), row("b", "queued"), row("c", "running")],
        "_meta": {"sh.uniji/sessionList": {"seq": 1}},
    }))
    .expect("one unknown status costs no row");
    assert_eq!(result.sessions.len(), 3);
    assert_eq!(
        *result.sessions[1].status(),
        SessionState::Other("queued".to_string())
    );
}

#[test]
fn a_malformed_row_costs_that_row_only() {
    let mut no_status = wire_summary("b");
    no_status["_meta"]["sh.uniji/session"]
        .as_object_mut()
        .expect("an object")
        .remove("state");
    let mut no_id = wire_summary("c");
    no_id
        .as_object_mut()
        .expect("an object")
        .remove("sessionId");
    let mut bad_time = wire_summary("d");
    bad_time["_meta"]["sh.uniji/session"]["createdAt"] = json!("yesterday");
    let result: ListSessionsResponse = serde_json::from_value(json!({
        "sessions": [wire_summary("a"), no_status, no_id, bad_time, wire_summary("e")],
        "_meta": {"sh.uniji/sessionList": {"seq": 1}},
    }))
    .expect("a malformed row does not fail the list");
    let ids: Vec<_> = result.sessions.iter().map(|s| s.id.as_str()).collect();
    assert_eq!(ids, ["a", "e"]);
}

#[test]
fn a_during_turn_this_version_does_not_know_costs_no_row() {
    let rewind = json!({"rewind": {"modes": ["conversation"], "duringTurn": "queue"}});
    let mut later = wire_summary("a");
    later["_meta"]["sh.uniji/session"]["capabilities"] = rewind.clone();
    let result: ListSessionsResponse = serde_json::from_value(json!({
        "sessions": [later, wire_summary("b")],
        "_meta": {"sh.uniji/sessionList": {"seq": 1}},
    }))
    .expect("decodes");
    assert_eq!(result.sessions.len(), 2);
    let served = &result.sessions[0].uniji.capabilities;
    assert_eq!(
        served.rewind.as_ref().map(|rewind| &rewind.during_turn),
        Some(&RewindDuringTurn::Other("queue".to_string()))
    );
    assert_eq!(serde_json::to_value(served).expect("encodes"), rewind);
}

fn opened_with(transcript: &serde_json::Value) -> serde_json::Value {
    json!({
        "sessionId": "abc",
        "transcript": transcript,
        "pendingPermissions": [],
        "pendingElicitations": [],
        "state": "idle",
        "seq": 7,
    })
}

#[test]
fn an_open_without_a_member_the_page_requires_does_not_decode() {
    let whole = opened_with(&json!([]));
    assert!(serde_json::from_value::<OpenSessionResponse>(whole.clone()).is_ok());
    for member in [
        "sessionId",
        "transcript",
        "pendingPermissions",
        "pendingElicitations",
        "state",
        "seq",
    ] {
        let mut wire = whole.clone();
        wire.as_object_mut().expect("an object").remove(member);
        assert!(
            serde_json::from_value::<OpenSessionResponse>(wire).is_err(),
            "{member}"
        );
    }
    assert!(
        serde_json::from_value::<PageResponse>(json!({"sessionId": "abc", "transcript": []}))
            .is_err(),
        "a page without seq"
    );
}

#[test]
fn an_entry_without_an_id_costs_that_entry_only() {
    let body = json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "end_turn"});
    let transcript = json!([
        {"id": 1, "body": body},
        {"body": body},
        {"id": 0, "body": body},
        {"id": 2, "body": "text"},
        {"id": 3, "body": body},
    ]);
    let opened: OpenSessionResponse =
        serde_json::from_value(opened_with(&transcript)).expect("decodes");
    let page: PageResponse =
        serde_json::from_value(json!({"sessionId": "abc", "transcript": transcript, "seq": 7}))
            .expect("decodes");
    for transcript in [opened.transcript, page.transcript] {
        let ids: Vec<_> = transcript.iter().map(|entry| entry.id).collect();
        assert_eq!(ids, [1, 3]);
    }
}

#[test]
fn a_list_result_names_its_partial_backends_in_camel_case() {
    let meta = SessionListResponseMeta {
        seq: 7,
        partial: true,
        partial_backends: Some(vec!["relayed".into()]),
    };
    let wire = json!({"seq": 7, "partial": true, "partialBackends": ["relayed"]});
    assert_eq!(serde_json::to_value(&meta).expect("encodes"), wire);
    assert_eq!(
        serde_json::from_value::<SessionListResponseMeta>(wire).expect("decodes"),
        meta
    );
}

#[test]
fn an_origin_travels_with_a_kind_this_build_does_not_know() {
    let mut value = serde_json::to_value(summary_at(None)).expect("serializes");
    assert!(value["_meta"]["sh.uniji/session"].get("origin").is_none());
    let origin = json!({"sessionId": "abc", "kind": "imported"});
    value["_meta"]["sh.uniji/session"]["origin"] = origin.clone();

    let row: SessionInfo = serde_json::from_value(value).expect("decodes");

    let back = serde_json::to_value(row).expect("serializes");
    assert_eq!(back["_meta"]["sh.uniji/session"]["origin"], origin);
}
