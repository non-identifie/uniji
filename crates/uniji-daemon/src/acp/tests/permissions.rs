use super::*;
use crate::acp::asks::runs_in_a_shell;
use crate::asks::{Arrival, Kind};
use crate::permission::Permission;
use uniji_protocol::entry::EntryBody;

#[test]
fn a_permission_entry_carries_the_call_as_its_subject() {
    let request = RequestPermissionRequest::new(
        "acp-1",
        ToolCallUpdate::new(
            "call_2",
            ToolCallUpdateFields::new()
                .title("Write a.rs".to_string())
                .kind(ToolKind::Edit)
                .locations(vec![ToolCallLocation::new("/tmp/a.rs").line(3)])
                .content(vec![ToolCallContent::Diff(AcpDiff::new(
                    "/tmp/a.rs",
                    "a\n",
                ))]),
        ),
        vec![
            AcpPermissionOption::new("allow", "Allow", AcpPermissionOptionKind::AllowOnce),
            AcpPermissionOption::new("reject", "Reject", AcpPermissionOptionKind::RejectOnce),
        ],
    );

    let pending = recorded(&request, "perm-1");
    let held = serde_json::to_value(entry::EntryBody::Permission(pending.clone()))
        .expect("a body serialises");
    assert_eq!(held["permissionId"], "perm-1");
    assert_eq!(held["title"], "Write a.rs");
    assert_eq!(held["subject"]["type"], "tool_call");
    let call = &held["subject"]["toolCall"];
    assert_eq!(call["toolCallId"], "call_2");
    assert_eq!(call["kind"], "edit");
    assert_eq!(call["locations"], json!([{"path": "/tmp/a.rs", "line": 3}]));
    assert_eq!(call["content"][0]["type"], "diff");
    assert_eq!(
        held["options"],
        json!([
            {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
            {"optionId": "reject", "name": "Reject", "kind": "reject_once"}
        ])
    );
    assert!(held.get("outcome").is_none(), "pending: {held}");

    let EntryBody::Permission(resolved) = Permission::decided(
        pending,
        v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new("allow")),
    ) else {
        panic!("a permission entry");
    };
    assert_eq!(
        resolved.outcome,
        Some(v2::RequestPermissionOutcome::Selected(
            v2::SelectedPermissionOutcome::new("allow")
        ))
    );
    assert!(resolved.decided_at.is_some());

    let untitled = RequestPermissionRequest::new(
        "acp-1",
        ToolCallUpdate::new("call_3", ToolCallUpdateFields::new()),
        vec![],
    );
    assert_eq!(recorded(&untitled, "perm-2").title, "");
}

fn recorded(request: &RequestPermissionRequest, permission_id: &str) -> entry::PermissionBody {
    let requested = requested_permission(request, None);
    pending_permission(&PermissionRequestedNotification {
        session_id: "s".to_string(),
        permission_id: permission_id.to_string(),
        title: requested.title,
        description: requested.description,
        subject: requested.subject,
        options: requested.options,
        meta: requested.meta,
    })
}

/// The request's `_meta` reaches the push and the entry unchanged.
#[test]
fn a_requests_meta_is_relayed_unchanged() {
    let Value::Object(meta) = json!({"vendor": {"trace": "t-1"}}) else {
        unreachable!("an object literal");
    };
    let request = RequestPermissionRequest::new(
        "acp-1",
        ToolCallUpdate::new("call_1", ToolCallUpdateFields::new()),
        vec![v1::PermissionOption::new(
            "allow",
            "Allow",
            v1::PermissionOptionKind::AllowOnce,
        )],
    )
    .meta(meta.clone());
    assert_eq!(
        requested_permission(&request, None).meta,
        Some(meta.clone())
    );
    assert_eq!(recorded(&request, "perm-1").meta, Some(meta));
}

#[test]
fn a_requests_air_reason_is_its_description() {
    let described = |record: Value| {
        let Value::Object(meta) = json!({"jetbrains": {"air": {"permission": record}}}) else {
            unreachable!("an object literal");
        };
        let request = RequestPermissionRequest::new(
            "acp-1",
            ToolCallUpdate::new("call_1", ToolCallUpdateFields::new()),
            vec![],
        )
        .meta(meta);
        recorded(&request, "perm-1").description
    };
    let reason = "Reason: Dangerous rm operation on 'shots/*'";
    assert_eq!(
        described(json!({"version": 1, "title": "rm shots/*", "description": reason})).as_deref(),
        Some(reason)
    );
    assert_eq!(described(json!({"version": 1, "title": "ls"})), None);
    assert_eq!(described(json!({"version": 1, "description": "  "})), None);
}

/// The elicitation protocol page, § *Forms that are not raised*.
#[tokio::test]
async fn an_ask_is_raised_or_refused_with_its_reason() {
    use agent_client_protocol::JsonRpcMessage;

    let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
    let form = |params: Value| {
        OrderedForm::parse_message("elicitation/create", &params).expect("an elicitation")
    };
    let cases = [
        json!({"sessionId": "acp-1", "mode": "url", "message": "Sign in",
            "elicitationId": "e1", "url": "https://example.com"}),
        json!({"requestId": 7, "mode": "url", "message": "Sign in",
            "elicitationId": "e2", "url": "https://example.com"}),
        json!({"sessionId": "acp-1", "mode": "_vendor", "message": "Which?"}),
        json!({"sessionId": "acp-1", "mode": "form", "message": "Which?",
            "requestedSchema": {"type": "object",
                "properties": {"where": {"type": "object"}}}}),
        json!({"requestId": 7, "mode": "form", "message": "Which?",
            "requestedSchema": {"type": "object",
                "properties": {"ok": {"type": "boolean"}}}}),
    ];
    let mut outcomes = Vec::new();
    for params in cases {
        outcomes.push(match raisable_ask(&state, "stub", 1, form(params)).await {
            Ok(_) => "raised".to_string(),
            Err(unraisable) => unraisable.reason(),
        });
    }
    assert_eq!(
        outcomes,
        [
            "raised",
            "elicitation scoped by `requestId` is not supported; only a session's is",
            "elicitation mode `_vendor` is not supported",
            "the form cannot be shown: property `where`",
            "elicitation scoped by `requestId` is not supported; only a session's is",
        ]
    );
}

/// ACP requires an option, so a request offering none is refused `-32602` and raises nothing.
#[tokio::test]
async fn a_request_with_no_options_is_refused_unraised() {
    let (state, mut events) = harness(vec![("stub".to_string(), failing_runner())]);
    let request = RequestPermissionRequest::new(
        "acp-1",
        ToolCallUpdate::new("call_1", ToolCallUpdateFields::new()),
        vec![],
    );
    let (told, agent) = std::sync::mpsc::channel();
    let open = OpenRequest::answered_by(Box::new(move |answer| {
        let _ = told.send(answer);
        Ok(())
    }));
    await_permission(
        state.clone(),
        "stub".to_string(),
        1,
        request,
        open,
        Arrival::next(),
    )
    .await;
    assert_eq!(
        agent.try_recv(),
        Ok(Err(agent_client_protocol::Error::invalid_params()))
    );
    assert!(
        events.try_recv().is_err(),
        "a refused request publishes nothing"
    );
}

/// The elicitation protocol page, § `_sh.uniji/elicitation/requested`: the order is the
/// agent's, and one the agent names itself stands.
#[tokio::test]
async fn a_form_is_raised_in_the_order_its_agent_asks() {
    use agent_client_protocol::JsonRpcMessage;

    let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
    let properties = json!({"z": {"type": "boolean"}, "m": {"type": "boolean"},
        "a": {"type": "boolean"}});
    for (meta, order) in [
        (Value::Null, ["z", "m", "a"]),
        (json!({"sh.uniji/form": {"order": ["a"]}}), ["a", "z", "m"]),
    ] {
        let mut schema = json!({"type": "object", "properties": properties});
        if !meta.is_null() {
            schema["_meta"] = meta;
        }
        let params = json!({"sessionId": "acp-1", "mode": "form", "message": "Which?",
            "requestedSchema": schema});
        let form = OrderedForm::parse_message("elicitation/create", &params).expect("a form");
        let Ok((_, asked, _)) = raisable_ask(&state, "stub", 1, form).await else {
            panic!("raised");
        };
        assert!(asked.requested_schema.properties.keys().eq(order));
        assert_eq!(
            asked.requested_schema.meta.expect("marked")["sh.uniji/form"],
            json!({"order": order})
        );
    }
}

#[test]
fn an_mcp_call_an_agent_reports_as_execute_runs_in_no_shell() {
    let held = |source: &str| -> v2::ToolCallUpdate {
        serde_json::from_value(json!({
            "toolCallId": "call_1", "kind": "execute",
            "_meta": {"sh.uniji/toolCall": {
                "source": {"type": source, "server": "db", "tool": "run"},
            }},
        }))
        .expect("a call")
    };
    let request = ToolCallUpdate::new("call_1", ToolCallUpdateFields::new());
    assert!(!runs_in_a_shell(&request, Some(&held("mcp"))));
    assert!(runs_in_a_shell(&request, Some(&held("builtin"))));
    assert!(!runs_in_a_shell(&request, None));
}
