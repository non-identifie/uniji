//! Each reason in `docs/protocol/errors.md` § Who an error is for, as it serializes.

// allow-expect-in-tests covers only `#[test]` functions, and a helper panicking
// is how a test reports a broken fixture.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use serde_json::{Value, json};
use uniji_protocol::elicitation::{ElicitationSchema, Unfit, validate};
use uniji_protocol::session::{RewindMode, rewind_unsupported};
use uniji_protocol::{NoDefault, RpcError, TooLarge, TooLargeOf};

fn wire(error: &RpcError) -> (Value, Value) {
    let value = serde_json::to_value(error).expect("serializes");
    (value["code"].clone(), value["data"].clone())
}

fn unfit() -> Unfit {
    let answer = json!({"action": "accept", "content": {"q1": "a"}});
    let answer = serde_json::from_value(answer).expect("a response");
    validate(&ElicitationSchema::new(), &answer).expect_err("the form asks nothing")
}

/// `docs/protocol/permissions.md` and `elicitation.md`: what a losing answer may be told.
#[test]
fn a_late_answer_may_be_told_what_won() {
    let outcome = serde_json::from_value(json!({"outcome": "selected", "optionId": "allow"}))
        .expect("an outcome");
    assert_eq!(
        RpcError::unknown_permission("p1", Some(&outcome)).data,
        Some(json!({"outcome": {"outcome": "selected", "optionId": "allow"}}))
    );
    assert_eq!(RpcError::unknown_permission("p1", None).data, None);
    let response = serde_json::from_value(json!({"action": "decline"})).expect("a response");
    assert_eq!(
        RpcError::unknown_elicitation("e1", Some(&response)).data,
        Some(json!({"response": {"action": "decline"}}))
    );
    assert_eq!(RpcError::unknown_elicitation("e1", None).data, None);
}

#[test]
fn every_unavailable_reason_has_its_wire_shape() {
    let reasons = [
        (RpcError::unreachable("m"), json!({"reason": "unreachable"})),
        (RpcError::unanswered("m"), json!({"reason": "unanswered"})),
        (
            RpcError::agent_failed("m", Some("d")),
            json!({"reason": "agentFailed", "detail": "d"}),
        ),
        (
            RpcError::agent_failed("m", None),
            json!({"reason": "agentFailed"}),
        ),
        (
            RpcError::cannot_run("omp", "m", Some("d")),
            json!({"reason": "cannotRun", "name": "omp", "detail": "d"}),
        ),
        (
            RpcError::hooks_not_loaded("omp", "m", Some("d")),
            json!({"reason": "hooksNotLoaded", "name": "omp", "detail": "d"}),
        ),
        (
            RpcError::signed_out("copilotcli", Some("https://api.github.com"), "m", Some("d")),
            json!({
                "reason": "signedOut", "name": "copilotcli",
                "resource": "https://api.github.com", "detail": "d"
            }),
        ),
        (
            RpcError::not_configured("omp", "m"),
            json!({"reason": "notConfigured", "name": "omp"}),
        ),
        (RpcError::no_provider("m"), json!({"reason": "noProvider"})),
    ];
    for (error, data) in reasons {
        assert_eq!(wire(&error), (json!(-31004), data));
    }
}

#[test]
fn a_held_option_carries_what_confirms_it() {
    assert_eq!(
        wire(&RpcError::option_unconfirmed("m", Some("d"), "c1")),
        (
            json!(-32602),
            json!({"reason": "optionRefused", "detail": "d", "confirm": "c1"})
        )
    );
}

#[test]
fn every_invalid_params_reason_has_its_wire_shape() {
    let available = ["agent-a".to_string()];
    let over = TooLarge {
        what: TooLargeOf::Upload,
        limit: 8,
        size: Some(9),
        name: Some("a.png".into()),
    };
    let reasons = [
        (
            RpcError::unknown_agent("agent-c", "m", Some(&available)),
            json!({"reason": "unknownAgent", "name": "agent-c", "available": ["agent-a"]}),
        ),
        (
            RpcError::unknown_agent("agent-c", "m", None),
            json!({"reason": "unknownAgent", "name": "agent-c"}),
        ),
        (
            RpcError::no_default(NoDefault::Agent, "m"),
            json!({"reason": "noDefault", "what": "agent"}),
        ),
        (
            RpcError::no_default(NoDefault::Cwd, "m"),
            json!({"reason": "noDefault", "what": "cwd"}),
        ),
        (
            RpcError::cwd_unavailable("/w", "m", Some("d")),
            json!({"reason": "cwdUnavailable", "cwd": "/w", "detail": "d"}),
        ),
        (
            RpcError::not_a_repository("/w", "m"),
            json!({"reason": "notARepository", "cwd": "/w"}),
        ),
        (
            RpcError::no_commits("/w", "m"),
            json!({"reason": "noCommits", "cwd": "/w"}),
        ),
        (
            RpcError::worktree_failed("/w", "m", Some("d")),
            json!({"reason": "worktreeFailed", "cwd": "/w", "detail": "d"}),
        ),
        (
            RpcError::no_worktrees("m", Some("d")),
            json!({"reason": "noWorktrees", "detail": "d"}),
        ),
        (
            RpcError::too_large(&over, "m"),
            json!({"reason": "tooLarge", "what": "upload", "limit": 8, "size": 9, "name": "a.png"}),
        ),
        (RpcError::no_preview("m"), json!({"reason": "noPreview"})),
        (
            RpcError::unsupported_content("m", Some("image"), Some("image/heic"), Some("a")),
            json!({"reason": "unsupportedContent", "kind": "image", "mime": "image/heic", "name": "a"}),
        ),
        (
            RpcError::upload_gone("a.png"),
            json!({"reason": "uploadGone", "name": "a.png"}),
        ),
        (
            RpcError::no_fork_point("m", Some("d")),
            json!({"reason": "noForkPoint", "detail": "d"}),
        ),
        (
            RpcError::answer_required("q1", "m"),
            json!({"reason": "answerRequired", "key": "q1"}),
        ),
        (
            RpcError::answer_refused("m", Some("d")),
            json!({"reason": "answerRefused", "detail": "d"}),
        ),
        (
            unfit().refusal("e1"),
            json!({"reason": "answerRefused", "key": "q1"}),
        ),
        (
            RpcError::option_refused("m", Some("d")),
            json!({"reason": "optionRefused", "detail": "d"}),
        ),
        (
            RpcError::session_read_only("m", Some("d")),
            json!({"reason": "sessionReadOnly", "detail": "d"}),
        ),
        (
            RpcError::session_archived("m"),
            json!({"reason": "sessionArchived"}),
        ),
        (
            RpcError::not_detachable("m"),
            json!({"reason": "notDetachable"}),
        ),
    ];
    for (error, data) in reasons {
        assert_eq!(wire(&error), (json!(-32602), data));
    }
}

#[test]
fn every_title_reason_has_its_wire_shape() {
    let reasons = [
        (RpcError::title_empty(), json!({"reason": "titleEmpty"})),
        (
            RpcError::title_too_long(200),
            json!({"reason": "titleTooLong", "limit": 200}),
        ),
        (
            RpcError::title_refused("exited with 1", Some("gate")),
            json!({"reason": "titleRefused", "detail": "exited with 1", "hook": "gate"}),
        ),
        (
            RpcError::title_superseded("Mine"),
            json!({"reason": "titleSuperseded", "title": "Mine"}),
        ),
        (
            RpcError::session_asleep("m"),
            json!({"reason": "sessionAsleep"}),
        ),
        (
            RpcError::nothing_to_name(),
            json!({"reason": "nothingToName"}),
        ),
    ];
    for (error, data) in reasons {
        assert_eq!(wire(&error), (json!(-32602), data));
    }
}

#[test]
fn a_guards_refusal_has_its_wire_shape() {
    let held = RpcError::archive_held("PR 214 waits", Some("gate"));
    let data = json!({"reason": "archiveHeld", "detail": "PR 214 waits", "hook": "gate"});
    assert_eq!(wire(&held), (json!(-32602), data));

    let denied = RpcError::prompt_denied("no secrets");
    let data = json!({"reason": "promptDenied", "detail": "no secrets"});
    assert_eq!(wire(&denied), (json!(-32602), data));
}

#[test]
fn every_push_register_reason_has_its_wire_shape() {
    let over = |what| {
        let over = TooLarge {
            what,
            limit: 8,
            size: None,
            name: None,
        };
        RpcError::too_large(&over, "m")
    };
    let reasons = [
        (
            over(TooLargeOf::PushUrl),
            json!({"reason": "tooLarge", "what": "pushUrl", "limit": 8}),
        ),
        (
            over(TooLargeOf::SendToken),
            json!({"reason": "tooLarge", "what": "sendToken", "limit": 8}),
        ),
        (
            RpcError::too_many_bindings(4),
            json!({"reason": "tooManyBindings", "limit": 4}),
        ),
        (
            RpcError::access_revoked("m"),
            json!({"reason": "accessRevoked"}),
        ),
    ];
    for (error, data) in reasons {
        assert_eq!(wire(&error), (json!(-32602), data));
    }
}

#[test]
fn a_member_joins_the_reason_rather_than_replacing_it() {
    let failed = RpcError::agent_failed("m", None).with_member("cleanupSessionId", "s1");
    assert_eq!(failed.reason(), Some("agentFailed"));
    assert_eq!(failed.data.expect("data")["cleanupSessionId"], "s1");
}

#[test]
fn a_system_prompt_refusal_has_its_wire_shape() {
    for (error, data) in [
        (
            RpcError::system_prompt_unsupported("m", Some("override")),
            json!({"reason": "systemPromptUnsupported", "mode": "override"}),
        ),
        (
            RpcError::system_prompt_bound("m"),
            json!({"reason": "systemPromptBound"}),
        ),
    ] {
        assert_eq!(wire(&error), (json!(-32602), data));
    }
}

#[test]
fn a_session_setup_refusal_has_its_wire_shape() {
    for (error, data) in [
        (
            RpcError::mcp_server_unsupported("docs", "http"),
            json!({"reason": "mcpServerUnsupported", "name": "docs", "transport": "http"}),
        ),
        (
            RpcError::mcp_server_name_taken("uniji"),
            json!({"reason": "mcpServerNameTaken", "name": "uniji"}),
        ),
        (
            RpcError::additional_directories_unsupported(),
            json!({"reason": "additionalDirectoriesUnsupported"}),
        ),
        (
            RpcError::session_setup_bound("mcpServers"),
            json!({"reason": "setupBound", "member": "mcpServers"}),
        ),
    ] {
        assert_eq!(wire(&error), (json!(-32602), data));
    }
}

#[test]
fn a_missing_rewind_or_fork_capability_is_refused_by_reason() {
    let rewind = rewind_unsupported("s", &RewindMode::Files);
    let fork = RpcError::fork_unsupported("s", "it grants no fork");
    assert_eq!(
        wire(&rewind),
        (json!(-32602), json!({"reason": "rewindUnsupported"}))
    );
    assert_eq!(
        wire(&fork),
        (json!(-32602), json!({"reason": "forkUnsupported"}))
    );
    assert!(rewind.is_rewind_unsupported() && !rewind.is_fork_unsupported());
    assert!(fork.is_fork_unsupported() && !fork.is_rewind_unsupported());
}
