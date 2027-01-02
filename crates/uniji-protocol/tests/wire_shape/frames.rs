//! Canonical server→client frames, written from these types into `frames/`
//! for the hand-written clients to decode strictly.
//!
//! The golden pins key sets; these files pin whole frames, so a client test
//! decodes real values rather than shapes. Most responses and every push have at
//! least one file. Regenerate with:
//!
//!     UPDATE_FRAMES=1 cargo test -p uniji-protocol --test wire_shape frames
//!
//! A client's strict frame tests can read them.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::de::DeserializeOwned;

use super::*;

const FRAMES_DIR: &str = "frames";

const REGENERATE: &str = "UPDATE_FRAMES=1 cargo test -p uniji-protocol --test wire_shape frames";

fn lossless<T: DeserializeOwned + Serialize>(raw: &Value) -> T {
    let value: T = T::deserialize(raw).expect("fixture JSON must decode");
    assert_eq!(
        to_json(&value),
        *raw,
        "the type drops a key the fixture names"
    );
    value
}

fn to_json(value: &impl Serialize) -> Value {
    serde_json::to_value(value).expect("must serialize")
}

fn response(id: i64, result: Value) -> Value {
    to_json(&Envelope::result(RequestId::Number(id), result))
}

fn stem(method: &str) -> String {
    method.replace('/', "-")
}

fn capabilities() -> AgentCapabilities {
    let mut map = AgentCapabilities::new();
    for (key, value) in [
        (
            uniji_protocol::meta::key::AGENTS,
            to_json(&vec![
                advertised_adapter(),
                unavailable_adapter(),
                labelled_adapter(),
                pictured_adapter(),
            ]),
        ),
        (uniji_protocol::meta::key::AGENT_LIST, json!({})),
        (
            uniji_protocol::meta::key::BACKENDS,
            to_json(&vec![
                AdvertisedBackend::new("example-server", "Example", "example"),
                build_host(),
                lost_backend(),
            ]),
        ),
        (uniji_protocol::meta::key::HOME, json!("/home/u")),
        (
            uniji_protocol::meta::key::DEFAULT_CWD,
            json!("/home/u/Code"),
        ),
        (
            uniji_protocol::meta::key::SUBSCRIPTIONS,
            to_json(&subscriptions()),
        ),
        (
            uniji_protocol::meta::key::UPLOAD,
            to_json(&UploadCapability {
                max_size: 33_554_432,
            }),
        ),
        (
            uniji_protocol::meta::key::UPSTREAM,
            to_json(&UpstreamCapability {
                name: "relay".to_string(),
                version: Some("0.9.0".to_string()),
                hostname: Some("build-host".to_string()),
            }),
        ),
        (
            uniji_protocol::meta::key::FETCH,
            to_json(&FetchCapability::links(33_554_432).with_paths()),
        ),
        (
            uniji_protocol::meta::key::ACCOUNTS,
            to_json(&AccountsCapability::default()),
        ),
        (
            uniji_protocol::meta::key::PUSH,
            to_json(&PushCapability {
                version: Some("0.3.1".to_string()),
                max_bindings: Some(32),
                max_push_url: Some(2048),
                max_send_token: Some(512),
            }),
        ),
        (uniji_protocol::meta::key::AUTH, json!({})),
        (uniji_protocol::meta::key::DIRECTORIES, json!({})),
    ] {
        map.declare(key, value);
    }
    map.session(
        SessionCapabilities::new()
            .prompt(
                PromptCapabilities::new()
                    .image(PromptImageCapabilities::new())
                    .audio(PromptAudioCapabilities::new())
                    .embedded_context(PromptEmbeddedContextCapabilities::new()),
            )
            .delete(SessionDeleteCapabilities::new())
            .archive(SessionArchiveCapabilities::new())
            .title(SessionTitleCapabilities::new())
            .options(SessionOptionsCapabilities::new())
            .fork(SessionForkCapabilities::new())
            .system_prompt(
                uniji_protocol::session::SessionSystemPromptCapabilities::new().mode(
                    uniji_protocol::session::SessionSystemPromptModeCapabilities::new().override_(
                        uniji_protocol::session::SessionSystemPromptOverrideCapabilities::new(),
                    ),
                ),
            )
            .with(uniji_protocol::meta::key::SESSION_OPTIONS)
            .with(uniji_protocol::meta::key::WORKTREE)
            .with(uniji_protocol::meta::key::START_KEY)
            .with(uniji_protocol::meta::key::PAGE)
            .with(uniji_protocol::meta::key::PARENT)
            .with(uniji_protocol::meta::key::ATTENTION)
            .with(uniji_protocol::meta::key::PENDING_ARCHIVE)
            .with(uniji_protocol::meta::key::DIFF)
            .with(uniji_protocol::meta::key::REFERENCES)
            .with_marks(&[MarkKind::Pinned, MarkKind::SetAside]),
    )
}

fn new_entry(id: EntryId, turn: TurnIndex, body: &Value) -> TranscriptEntry {
    lossless(&json!({
        "id": id,
        "turn": turn,
        "recordedAt": 1_700_000_000_000u64,
        "updatedAt": 0,
        "body": body,
    }))
}

fn new_entries(bodies: Vec<(&'static str, Value)>) -> Vec<(&'static str, TranscriptEntry)> {
    let mut turn = 0;
    let mut entries = Vec::new();
    for (id, (name, body)) in (1..).zip(bodies) {
        entries.push((name, new_entry(id, turn, &body)));
        turn += TurnIndex::from(body["sessionUpdate"] == "_sh.uniji/turn_end");
    }
    entries
}

/// The entry as a snapshot holds it, after the patch that decided it or linked it.
fn held_entry(mut entry: TranscriptEntry) -> TranscriptEntry {
    let body = to_json(&entry.body);
    let linked = body.pointer("/_meta/sh.uniji~1message/links").is_some()
        || body
            .pointer("/locations/0/_meta/sh.uniji~1location")
            .is_some();
    entry.updated_at = match body["decidedAt"].as_u64() {
        Some(decided_at) => decided_at,
        None if linked => 1_700_000_005_000,
        None => 0,
    };
    entry
}

fn message_body(tag: &str, text: &str, marks: &Value) -> Value {
    json!({
        "sessionUpdate": tag,
        "messageId": format!("{tag}-1"),
        "content": [{"type": "text", "text": text}],
        "_meta": {"sh.uniji/message": marks},
    })
}

fn user_message_body() -> Value {
    message_body(
        "user_message",
        "hello from https://github.com/acme/app/issues/7",
        &json!({"delivery": {"name": "Morning digest"}, "externalLinks": [
            {"start": 11, "end": 47, "url": "https://github.com/acme/app/issues/7",
             "label": "app#7", "glyph": "github", "rule": "github-item"},
        ]}),
    )
}

fn agent_message_body() -> Value {
    message_body(
        "agent_message",
        "`src/lib.rs:12`, `README.md`, [setup](docs/Setup.md#install), 0a1b2c3d, [notes](notes://open?note=Setup), `shots/demo.mp4`, https://github.com/acme/app/actions/runs/42",
        &json!({"links": [
            {"start": 1, "end": 14, "uri": "uniji://file/work/app/src/lib.rs", "line": 12},
            {"start": 18, "end": 27, "uri": "uniji://file/work/app/README.md"},
            {"start": 31, "end": 36, "uri": "uniji://file/work/app/docs/Setup.md", "heading": "install"},
            {"start": 80, "end": 103, "uri": "uniji://file/work/app/docs/Setup.md"},
            {"start": 107, "end": 121, "uri": "uniji://media/L3dvcmsvYXBwL3Nob3RzL2RlbW8ubXA0", "mimeType": "video/mp4"},
        ], "sessionLinks": [
            {"start": 62, "end": 70, "sessionId": "agent:1:0a1b2c3d-0000-4000-8000-000000000000"},
        ], "externalLinks": [
            {"start": 124, "end": 167, "url": "https://github.com/acme/app/actions/runs/42",
             "label": "app · run", "glyph": "github", "rule": "github-run"},
        ]}),
    )
}

fn agent_thought_body() -> Value {
    message_body("agent_thought", "hello", &json!({"progressUpdate": true}))
}

fn paused_call_body() -> Value {
    json!({
        "sessionUpdate": "tool_call_update",
        "toolCallId": "t2",
        "title": "sleep 60",
        "kind": "execute",
        "status": "paused",
        "_meta": {"sh.uniji/toolCall": {
            "source": {"type": "builtin"}, "description": "Wait a minute",
            "explanation": {
                "type": "done",
                "summary": "Waits a minute, then runs the release script.",
                "deletes": ["dist/"],
                "leavesMachine": ["Uploads dist.zip to example.com"],
                "changesOutside": ["Writes ~/.netrc"],
                "couldNotTell": ["ship.sh was not sent: it is outside the session's directory"],
                "model": "Haiku 5.5",
                "scripts": ["./release.sh"],
            },
        }},
    })
}

fn tool_call_body() -> Value {
    json!({
        "sessionUpdate": "tool_call_update",
        "toolCallId": "t1",
        "name": "Edit",
        "title": "Edit src/lib.rs",
        "kind": "edit",
        "status": "completed",
        "content": [
            {"type": "content", "content": {"type": "text", "text": "done"}},
            {"type": "diff", "changes": [{
                "operation": "modify",
                "path": "/work/app/src/lib.rs",
                "_meta": {"sh.uniji/diffChange": {"unplaced": true}},
            }], "patch": {"format": "git_patch", "text": "@@ -1 +1 @@\n-a\n+b\n"}},
            {"type": "terminal", "terminalId": "term-1"},
        ],
        "locations": [{
            "path": "/work/app/src/lib.rs",
            "line": 1,
            "_meta": {"sh.uniji/location": {"uri": "uniji://file/work/app/src/lib.rs"}},
        }],
        "rawInput": {"file_path": "src/lib.rs"},
        "rawOutput": {"ok": true},
        "_meta": {"sh.uniji/toolCall": {
            "source": {
                "type": "mcp", "server": "xcode", "tool": "XcodeListWorkspaces",
                "plugin": "xcode-integration",
            },
            "role": {"type": "question", "declined": false, "questions": [{
                "question": "Which targets ship first?",
                "header": "Targets",
                "options": [{"label": "iOS", "description": "The phone first."}],
                "multiSelect": true,
                "answer": "iOS",
            }]},
            "query": "lib.rs",
            "url": "https://example.com",
            "steps": [{
                "name": "Read", "kind": "read", "title": "src/lib.rs",
                "source": {"type": "builtin"},
            }],
        }},
    })
}

fn transcript_bodies() -> Vec<(&'static str, Value)> {
    vec![
        ("user-message", user_message_body()),
        ("agent-message", agent_message_body()),
        ("agent-thought", agent_thought_body()),
        ("tool-call-update", tool_call_body()),
        ("tool-call-paused", paused_call_body()),
        (
            "plan-update",
            json!({
                "sessionUpdate": "plan_update",
                "plan": {"type": "items", "planId": "plan-1", "entries": [
                    {"content": "write the test", "priority": "high", "status": "in_progress"},
                ]},
            }),
        ),
        (
            "terminal-update",
            json!({
                "sessionUpdate": "terminal_update",
                "terminalId": "term-1",
                "command": "cargo test",
                "cwd": "/work/app",
                "output": {"data": "b2sK"},
                "exitStatus": {"exitCode": 0, "signal": "SIGTERM"},
            }),
        ),
        (
            "permission",
            json!({
                "sessionUpdate": "_sh.uniji/permission",
                "permissionId": "s1/p1",
                "title": "Write file",
                "description": "a",
                "options": [to_json(&permission_option())],
                "_meta": agent_meta(),
                "outcome": {"outcome": "selected", "optionId": "allow"},
                "requestedAt": 1_700_000_000_000u64,
                "decidedAt": 1_700_000_002_000u64,
            }),
        ),
        ("elicitation", to_json(&elicitation_entry())),
        (
            "error",
            json!({"sessionUpdate": "_sh.uniji/error", "message": "boom", "code": "overloaded"}),
        ),
        (
            "session-failure",
            json!({
                "sessionUpdate": "_sh.uniji/error", "message": "The agent is temporarily rate limited.",
                "code": "session_failure",
                "failure": {"category": "limit", "reason": "rate_limit", "actions": ["retry"]},
            }),
        ),
        (
            "turn-end",
            json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "end_turn"}),
        ),
        (
            "plan-update-markdown",
            json!({
                "sessionUpdate": "plan_update",
                "plan": {"type": "markdown", "planId": "plan-2", "content": "# Plan\n\n- Parse the header\n"},
            }),
        ),
        (
            "session-message",
            json!({
                "sessionUpdate": "session_message",
                "messageId": "session_message-1",
                "senderSessionId": "s2",
                "content": [{"type": "text", "text": "hello"}],
            }),
        ),
        (
            "session-failure-reset",
            json!({
                "sessionUpdate": "_sh.uniji/error", "message": "The account has no available quota.",
                "code": "session_failure",
                "failure": {"category": "limit", "actions": [], "resetsAt": 1_797_041_400_000u64},
            }),
        ),
    ]
}

fn commands() -> Vec<v2::AvailableCommand> {
    vec![
        lossless(&json!({
            "type": "command",
            "name": "review",
            "description": "Review the diff",
            "input": {"type": "text", "hint": "what to look at"},
        })),
        lossless(&json!({
            "type": "skill",
            "name": "proofread",
            "description": "Read a draft for typos and unclear sentences",
            "path": "/home/a/skills/proofread/SKILL.md",
        })),
    ]
}

fn config_options() -> Vec<SessionConfigOption> {
    use uniji_protocol::session_options::{marked_default, marked_read_only};

    let select = |options: SessionConfigSelectOptions| {
        config_option(SessionConfigKind::Select(SessionConfigSelect::new(
            "opus", options,
        )))
    };
    vec![
        marked_read_only(config_option(SessionConfigKind::Boolean(
            SessionConfigBoolean::new(true),
        ))),
        select(vec![marked_default(config_choice())].into()),
        select(
            vec![SessionConfigSelectGroup::new(
                "anthropic",
                "Anthropic",
                vec![uniji_protocol::session_options::marked_ladder(
                    uniji_protocol::session_options::marked_default(config_choice()),
                    "Opus",
                )],
            )]
            .into(),
        ),
    ]
}

fn pages(transcript: Vec<TranscriptEntry>) -> Vec<(&'static str, Value)> {
    vec![(
        method::PAGE,
        to_json(&PageResponse {
            transcript: transcript.into_iter().take(2).collect(),
            cursors: vec![cursor()],
            ..page_result()
        }),
    )]
}

fn results(transcript: Vec<TranscriptEntry>) -> Vec<(&'static str, Value)> {
    vec![
        (
            method::INITIALIZE,
            to_json(&{
                let mut result = initialize_result();
                result.capabilities = capabilities();
                result
            }),
        ),
        (method::LIST_SESSIONS, {
            let mut listed = sessions_result();
            listed.sessions.extend(linked_rows());
            to_json(&listed)
        }),
        (
            method::NEW_SESSION,
            to_json(
                &session_created_result()
                    .config_options(config_options())
                    .available_commands(commands()),
            ),
        ),
        (
            method::SESSION_OPTIONS,
            to_json(
                &SessionOptionsResponse::new()
                    .config_options(config_options())
                    .available_commands(commands()),
            ),
        ),
        (
            method::OPEN_SESSION,
            to_json(&OpenSessionResponse {
                transcript,
                config_options: config_options(),
                available_commands: commands(),
                prompt_suggestions: vec![PromptSuggestion::new(vec!["Run the tests again".into()])],
                cursors: vec![cursor()],
                ..session_opened_result()
            }),
        ),
        (method::PROMPT, to_json(&PromptResponse::new("msg-1"))),
        (
            method::FILE_UPLOAD,
            to_json(&ContentBlock::ResourceLink(uploaded_link())),
        ),
        (
            method::FILE_FETCH,
            to_json(&lossless::<v2::BlobResourceContents>(&json!({
                "uri": upload_uri("u1"),
                "mimeType": "image/webp",
                "blob": "AAAA",
            }))),
        ),
        (
            method::FORK,
            to_json(
                &forked("s2", ForkHistory::Verbatim)
                    .config_options(config_options())
                    .available_commands(commands()),
            ),
        ),
        (
            method::RESUME,
            to_json(
                &ResumeSessionResponse::new()
                    .config_options(config_options())
                    .available_commands(commands()),
            ),
        ),
        (
            method::SET_CONFIG_OPTION,
            to_json(&SetSessionConfigOptionResponse::new(config_options())),
        ),
        (method::SUBSCRIBE, to_json(&subscription_result())),
        (method::LIST_DIRECTORY, to_json(&directory_listing())),
        (
            method::LIST_AGENTS,
            to_json(&AgentList {
                agents: vec![
                    advertised_adapter(),
                    unavailable_adapter(),
                    labelled_adapter(),
                    pictured_adapter(),
                ],
            }),
        ),
        (
            method::LIST_ACCOUNTS,
            to_json(&AccountListResponse {
                accounts: vec![account()],
                seq: 30,
            }),
        ),
    ]
}

fn sign_ins() -> Vec<(&'static str, Value)> {
    vec![
        (method::AUTH_STATUS, to_json(&auth_status_result())),
        (method::AUTH_LOGIN, to_json(&AgentLoginResponse {})),
        (method::AUTH_LOGOUT, to_json(&AgentLogoutResponse {})),
    ]
}

fn acknowledgements() -> Vec<(&'static str, Value)> {
    vec![
        (
            method::PERMISSION_RESPOND,
            to_json(&RespondPermissionResponse {}),
        ),
        (
            method::ELICITATION_RESPOND,
            to_json(&RespondElicitationResponse {}),
        ),
        (
            method::SET_TITLE,
            to_json(&SetSessionTitleResponse::new("Fix the parser".to_string())),
        ),
        (
            method::TOOL_CALL_CANCEL,
            to_json(&CancelToolCallResponse::new()),
        ),
        (method::REWIND, to_json(&RewindResponse {})),
        (method::CLOSE, to_json(&CloseSessionResponse::new())),
        (method::DELETE, to_json(&DeleteSessionResponse::new())),
        (method::MARK_READ, to_json(&MarkReadResponse {})),
        (method::SET_MARK, to_json(&SetMarkResponse {})),
        (method::SET_PARENT, to_json(&SetParentResponse {})),
        (
            method::DETACH,
            to_json(&DetachResponse { session_id: sid() }),
        ),
        (
            method::DISMISS_ATTENTION,
            to_json(&DismissAttentionResponse {}),
        ),
        (method::DISARM_ARCHIVE, to_json(&DisarmArchiveResponse {})),
        (method::DIFF, to_json(&diff_result())),
        (method::REFERENCES, to_json(&references_result())),
        (method::EXPLAIN, to_json(&ExplainResponse {})),
        (
            method::TERMINAL_CANCEL,
            to_json(&CancelTerminalResponse::new()),
        ),
        (
            method::SESSION_REWIND,
            to_json(&RewindSessionResponse::new()),
        ),
    ]
}

fn events() -> Vec<Event> {
    vec![
        Event::TranscriptAppend(transcript_append_params()),
        Event::TranscriptUpdate(TranscriptUpdateNotification {
            session_id: sid(),
            entry_id: 4,
            body: lossless(
                &json!({"sessionUpdate": "tool_call_update", "status": "failed", "toolCallId": "t1"}),
            ),
            at: 1_700_000_002_000,
        }),
        Event::SessionChanged(session_changed_params()),
        Event::SessionDeleted(SessionDeletedNotification { session_id: sid() }),
        Event::SessionConfigChanged(SessionConfigChangedNotification {
            session_id: sid(),
            config_options: config_options(),
        }),
        Event::SessionCommandsChanged(SessionCommandsChangedNotification {
            session_id: sid(),
            update: v2::AvailableCommandsUpdate::new(commands()),
        }),
        Event::SessionUsageChanged(SessionUsageChangedNotification {
            session_id: sid(),
            usage: session_usage(),
        }),
        Event::TranscriptReplaced(TranscriptReplacedNotification { session_id: sid() }),
        Event::AccountChanged(AccountChangedNotification { account: account() }),
        Event::AccountRemoved(AccountRemovedNotification {
            account_id: "agent-a:3f1c2e7a".to_string(),
        }),
        Event::BackendChanged(BackendChangedNotification {
            backend: lost_backend(),
        }),
        Event::AgentsChanged(AgentList {
            agents: vec![advertised_adapter(), labelled_adapter()],
        }),
        Event::ServerStopping(ServerStoppingNotification {}),
        Event::PermissionRequested(permission_requested_params()),
        Event::PermissionResolved(permission_resolved_params()),
        Event::ElicitationRequested(elicitation_requested_params()),
        Event::ElicitationRequested(page_requested_params()),
        Event::ElicitationResolved(elicitation_resolved_params()),
        Event::SessionNotice(SessionNoticeNotification {
            session_id: sid(),
            notice: v2::Notice::new(v2::NoticeSeverity::Warning, "MCP server unavailable")
                .description("Continuing without it."),
        }),
        Event::PlanRemoved(PlanRemovedNotification {
            session_id: sid(),
            removed: v2::PlanRemoved::new("plan-mode"),
        }),
        Event::StateUpdate(state_update_params()),
        Event::ReplayComplete(ReplayCompleteNotification { session_id: sid() }),
        Event::SessionPromptSuggestionsUpdate(SessionPromptSuggestionsUpdateNotification {
            session_id: sid(),
            suggestions: vec![PromptSuggestion::new(vec!["Run the tests again".into()])],
        }),
        Event::CursorUpdate(CursorUpdateNotification {
            session_id: sid(),
            cursor: cursor(),
        }),
        Event::SessionRewound(SessionRewoundNotification {
            session_id: sid(),
            rewound: v2::SessionRewound::new("before:m1"),
        }),
        Event::AuthChanged(auth_changed_params()),
    ]
}

pub(super) fn frames() -> BTreeMap<String, Value> {
    let mut frames = BTreeMap::new();
    let mut add = |name: String, frame: Value| {
        assert!(
            frames.insert(name.clone(), frame).is_none(),
            "two frames named {name}"
        );
    };

    let named_entries = new_entries(transcript_bodies());
    let transcript: Vec<TranscriptEntry> = named_entries
        .iter()
        .map(|(_, entry)| held_entry(entry.clone()))
        .collect();

    for (id, (method, result)) in (1..).zip(
        results(transcript.clone())
            .into_iter()
            .chain(pages(transcript))
            .chain(acknowledgements())
            .chain(sign_ins()),
    ) {
        add(format!("response.{}", stem(method)), response(id, result));
    }
    add(
        "response.error".to_string(),
        to_json(&Envelope::error(
            RequestId::Number(100),
            RpcError::unknown_session("s9"),
        )),
    );

    let questions = [
        (
            uniji_protocol::question::REQUEST_PERMISSION,
            to_json(&uniji_protocol::question::permission_request(
                &permission_requested_params(),
            )),
        ),
        (
            uniji_protocol::question::CREATE_ELICITATION,
            to_json(&uniji_protocol::question::elicitation_request(
                &elicitation_requested_params(),
            )),
        ),
    ];
    for (number, (method, params)) in (1..).zip(questions) {
        let id = RequestId::Text(format!("question-{number}"));
        add(
            format!("request.{}", stem(method)),
            to_json(&Envelope::request(id, method, params)),
        );
    }
    add(
        "withdrawal.$-cancel_request".to_string(),
        to_json(&Envelope::Notification {
            method: uniji_protocol::question::CANCEL_REQUEST.to_string(),
            params: Some(json!({"requestId": "question-1"})),
        }),
    );

    let entry_pushes = named_entries.into_iter().map(|(name, entry)| {
        let event = Event::TranscriptEntry(TranscriptEntryNotification {
            session_id: sid(),
            entry,
        });
        (format!("push.{}.entry.{name}", stem(event.method())), event)
    });
    let other_pushes = events().into_iter().map(|event| (push_name(&event), event));
    let mut numbers = 1..;
    for (name, event) in entry_pushes.chain(other_pushes) {
        let seq = is_sequenced(&event).then(|| numbers.next()).flatten();
        let envelope = event
            .into_sequenced_envelope(seq)
            .expect("event must serialize");
        add(name, to_json(&envelope));
    }
    frames
}

/// `docs/protocol/subscriptions.md`, "Sequence numbers".
fn is_sequenced(event: &Event) -> bool {
    event.is_recorded()
        || matches!(
            event.topic(),
            Some(Topic::Sessions | Topic::Accounts | Topic::Auth)
        )
}

/// A `session/update` frame is named for its update, since one method carries many.
fn push_name(event: &Event) -> String {
    let method = stem(event.method());
    if let Event::ElicitationRequested(asked) = event
        && asked.mode == RaisedMode::Url
    {
        return format!("push.{method}.url");
    }
    if event.method() != notification::SESSION_UPDATE {
        return format!("push.{method}");
    }
    let params = event.params().expect("event must serialize");
    let tag = params["update"]["sessionUpdate"]
        .as_str()
        .expect("an update is tagged")
        .replace('_', "-");
    let kind = match event {
        Event::TranscriptAppend(_) => "chunk.",
        Event::TranscriptUpdate(_) => "patch.",
        _ => "",
    };
    format!("push.{method}.{kind}{tag}")
}

#[test]
fn frames_match_committed_fixtures() {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(FRAMES_DIR);
    frame_files::check_frames(&dir, &frames(), REGENERATE);
}
