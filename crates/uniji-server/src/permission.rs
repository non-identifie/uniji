//! A permission's transcript entry, from its ask to its decision.

use std::path::Path;

use agent_client_protocol::v1::schema::ToolCallUpdate;
use tokio::sync::broadcast;
use uniji_protocol::entry::EntryId;
use uniji_protocol::entry::{EntryBody, PermissionBody, TranscriptEntry, v2};
use uniji_protocol::event::Event;
use uniji_protocol::permission::{
    PermissionAnswer, PermissionRequestedNotification, PermissionResolvedNotification,
};

use crate::backend::Emitted;
use crate::fold::TurnState;
use crate::sink::TranscriptSink;
use crate::time::now_ms;

/// How an ask a person answered with `option` resolves.
#[must_use]
pub fn selected(option: &str) -> v2::RequestPermissionOutcome {
    v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new(option.to_string()))
}

/// How an ask nobody answered resolves.
#[must_use]
pub fn cancelled() -> v2::RequestPermissionOutcome {
    v2::RequestPermissionOutcome::Cancelled(v2::CancelledPermissionOutcome::new())
}

/// What a client's answer resolves its ask with.
#[must_use]
pub fn outcome(answer: &PermissionAnswer) -> v2::RequestPermissionOutcome {
    match answer {
        PermissionAnswer::Selected(option) => selected(option),
        PermissionAnswer::Dismissed => cancelled(),
    }
}

/// Whether an agent's request can be raised: ACP requires at least one option.
#[must_use]
pub fn raisable(options: &[v2::PermissionOption]) -> bool {
    !options.is_empty()
}

/// An ACP v1 request's tool call as the ask's subject: its paths resolved
/// against `dir` and its diffs lifted to patches, as a call's update is.
#[must_use]
pub fn subject(mut call: ToolCallUpdate, dir: Option<&Path>) -> v2::RequestPermissionSubject {
    crate::agent_path::resolve_call(&mut call, dir);
    v2::RequestPermissionSubject::from(crate::fold::patched_call(
        v2::ToolCallUpdate::new(call.tool_call_id.to_string()),
        &crate::fold::ToolCallPatch::from(&call),
    ))
}

/// The status of a call the server named itself for an ask whose agent named none: nothing
/// else will ever report on it.
#[must_use]
pub fn minted_call_status(
    options: &[v2::PermissionOption],
    outcome: &v2::RequestPermissionOutcome,
) -> v2::ToolCallStatus {
    let allowed = matches!(outcome, v2::RequestPermissionOutcome::Selected(selected)
        if options.iter().any(|option| option.option_id == selected.option_id
            && matches!(option.kind, v2::PermissionOptionKind::AllowOnce
                | v2::PermissionOptionKind::AllowAlways)));
    if allowed {
        v2::ToolCallStatus::Completed
    } else {
        v2::ToolCallStatus::Cancelled
    }
}

/// Applies a `tool_call` subject's `toolCall` to its call, as ACP v2 has a client do before
/// showing the request.
/// <https://agentclientprotocol.com/protocol/v2/tool-calls#requesting-permission>
pub async fn apply_subject<S: TranscriptSink>(
    sink: &S,
    subject: Option<&v2::RequestPermissionSubject>,
    turn: &mut TurnState,
) {
    if let Some(call) = subject_call(subject) {
        crate::fold::apply_call(sink, call, turn).await;
    }
}

/// Gives a `tool_call` subject the description its held call carries, which an agent leaves out
/// of its request. The call's other marks come with it, since a patch replaces the key whole.
pub async fn describe_subject<S: TranscriptSink>(
    sink: &S,
    subject: &mut Option<v2::RequestPermissionSubject>,
) {
    let Some(v2::RequestPermissionSubject::ToolCall(subject)) = subject else {
        return;
    };
    let call = &mut subject.tool_call;
    let id = call.tool_call_id.to_string();
    if let Some(marks) = crate::fold::described_marks(sink, &id).await {
        let mut meta = std::mem::take(&mut call.meta).take().unwrap_or_default();
        meta.insert(uniji_protocol::meta::key::TOOL_CALL.to_string(), marks);
        *call = call.clone().meta(meta);
    }
}

/// The call a `tool_call` subject names.
#[must_use]
pub fn subject_call(subject: Option<&v2::RequestPermissionSubject>) -> Option<&v2::ToolCallUpdate> {
    match subject {
        Some(v2::RequestPermissionSubject::ToolCall(subject)) => Some(&subject.tool_call),
        _ => None,
    }
}

/// The undecided transcript entry for an ask, requested at `at`.
#[must_use]
pub fn asked(params: &PermissionRequestedNotification, at: u64) -> EntryBody {
    EntryBody::Permission(PermissionBody {
        permission_id: params.permission_id.clone(),
        title: params.title.clone(),
        description: params.description.clone(),
        subject: params.subject.clone(),
        options: params.options.clone(),
        meta: params.meta.clone(),
        outcome: None,
        requested_at: at,
        decided_at: None,
    })
}

/// The decided body for `entry`, if it is the ask `permission_id` names; a
/// picker for a newest-first search of the transcript.
#[must_use]
pub fn decided(
    entry: &TranscriptEntry,
    permission_id: &str,
    outcome: &v2::RequestPermissionOutcome,
    at: u64,
) -> Option<(EntryId, EntryBody)> {
    let EntryBody::Permission(body) = &entry.body else {
        return None;
    };
    (body.permission_id == permission_id).then(|| {
        let decided = PermissionBody {
            outcome: Some(outcome.clone()),
            decided_at: Some(at),
            ..body.clone()
        };
        (entry.id, EntryBody::Permission(decided))
    })
}

/// Applies the subject's call, records the ask, has `hold` hold it as pending, and tells
/// subscribers, in that order: a client may answer as soon as it is told.
pub async fn raise<S: TranscriptSink>(
    sink: &S,
    events: &broadcast::Sender<Emitted>,
    request: &PermissionRequestedNotification,
    turn: &mut TurnState,
    hold: impl FnOnce(),
) {
    apply_subject(sink, request.subject.as_ref(), turn).await;
    let body = asked(request, now_ms());
    sink.record(move |_| body).await;
    hold();
    let _ = events.send((Event::PermissionRequested(request.clone()), None));
}

/// Tells subscribers the ask resolved, whoever answered it. Called once the agent has accepted
/// the answer, and before [`decide`].
pub(crate) fn announce(
    events: &broadcast::Sender<Emitted>,
    request: &PermissionRequestedNotification,
    outcome: &v2::RequestPermissionOutcome,
) {
    let _ = events.send((
        Event::PermissionResolved(PermissionResolvedNotification {
            session_id: request.session_id.clone(),
            permission_id: request.permission_id.clone(),
            outcome: outcome.clone(),
        }),
        None,
    ));
}

/// Decides the entry of an ask [`announce`] resolved.
async fn decide<S: TranscriptSink>(
    sink: &S,
    request: &PermissionRequestedNotification,
    outcome: &v2::RequestPermissionOutcome,
) {
    let at = now_ms();
    let held = sink
        .find_held(|entry| decided(entry, &request.permission_id, outcome, at))
        .await;
    if let Some((entry_id, body)) = held {
        sink.update(entry_id, body).await;
    }
}

/// The call the subject names when the server minted it for an ask whose agent named none:
/// a minted call is named after the permission, and any other id is the agent's own call.
#[must_use]
pub fn own_call<'a>(
    permission_id: &str,
    subject: Option<&'a v2::RequestPermissionSubject>,
) -> Option<&'a v2::ToolCallUpdate> {
    subject_call(subject).filter(|call| call.tool_call_id.to_string() == permission_id)
}

/// [`decide`], ending the subject's call too when the server minted it ([`own_call`]).
pub(crate) async fn decide_with_own_call<S: TranscriptSink>(
    sink: &S,
    request: &PermissionRequestedNotification,
    outcome: &v2::RequestPermissionOutcome,
) {
    decide(sink, request, outcome).await;
    if let Some(call) = own_call(&request.permission_id, request.subject.as_ref()) {
        let status = minted_call_status(&request.options, outcome);
        let id = call.tool_call_id.to_string();
        crate::fold::amend_held_call(sink, &id, |held| held.status(status)).await;
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::{Mutex, broadcast};
    use uniji_protocol::event::Event;

    use super::*;
    use crate::transcript::{Sink, Transcript};

    fn request() -> PermissionRequestedNotification {
        PermissionRequestedNotification {
            session_id: "s1".into(),
            permission_id: "p1".into(),
            title: "Run a command".into(),
            description: None,
            subject: None,
            options: vec![v2::PermissionOption::new(
                "once",
                "Allow once",
                v2::PermissionOptionKind::AllowOnce,
            )],
            meta: None,
        }
    }

    #[tokio::test]
    async fn a_raised_permission_is_an_entry_and_an_event_until_it_is_resolved() {
        let transcript = Mutex::new(Transcript::<()>::default());
        let (events, mut heard) = broadcast::channel(16);
        let sink = Sink::now("s1", &transcript, &events);
        let selected: v2::RequestPermissionOutcome =
            serde_json::from_value(serde_json::json!({"outcome": "selected", "optionId": "once"}))
                .expect("an outcome");

        raise(
            &sink,
            &events,
            &request(),
            &mut TurnState::default(),
            || {
                assert!(matches!(
                    heard.try_recv(),
                    Ok((Event::TranscriptEntry(_), _))
                ));
                assert!(heard.try_recv().is_err(), "held before it is published");
            },
        )
        .await;
        announce(&events, &request(), &selected);
        decide(&sink, &request(), &selected).await;

        let held = transcript.lock().await;
        let [entry] = held.entries() else {
            panic!("expected one entry, got {:?}", held.entries());
        };
        assert!(matches!(
            &entry.body,
            EntryBody::Permission(body)
                if body.permission_id == "p1" && body.outcome == Some(selected.clone())
        ));
        drop(held);
        let mut kinds = Vec::new();
        while let Ok((event, _)) = heard.try_recv() {
            kinds.push(match event {
                Event::PermissionRequested(_) => "requested",
                Event::PermissionResolved(_) => "resolved",
                _ => "other",
            });
        }
        assert_eq!(kinds, ["requested", "resolved", "other"]);
    }

    fn asking(subject: &serde_json::Value) -> PermissionRequestedNotification {
        serde_json::from_value(serde_json::json!({
            "sessionId": "s1", "permissionId": "p1", "title": "Write a.rs",
            "subject": subject,
            "options": [
                {"optionId": "once", "name": "Allow once", "kind": "allow_once"},
                {"optionId": "no", "name": "Reject", "kind": "reject_once"},
            ],
        }))
        .expect("a request")
    }

    async fn raised_after(
        held: Vec<serde_json::Value>,
        subject: serde_json::Value,
    ) -> Vec<serde_json::Value> {
        let transcript = Mutex::new(Transcript::<()>::default());
        let (events, _heard) = broadcast::channel(16);
        let sink = Sink::now("s1", &transcript, &events);
        for call in held {
            let call: v2::ToolCallUpdate = serde_json::from_value(call).expect("a call");
            sink.record(move |_| EntryBody::ToolCallUpdate(call)).await;
        }
        let mut turn = TurnState::default();
        let mut request = asking(&subject);
        apply_subject(&sink, request.subject.as_ref(), &mut turn).await;
        describe_subject(&sink, &mut request.subject).await;
        raise(&sink, &events, &request, &mut turn, || {}).await;
        let held = transcript.lock().await;
        held.entries()
            .iter()
            .map(|entry| serde_json::to_value(&entry.body).expect("a body"))
            .collect()
    }

    #[tokio::test]
    async fn a_first_seen_id_creates_the_call_ahead_of_the_ask() {
        let bodies = raised_after(
            Vec::new(),
            serde_json::json!({"type": "tool_call",
                "toolCall": {"toolCallId": "call_1", "kind": "edit"}}),
        )
        .await;

        assert_eq!(bodies.len(), 2);
        assert_eq!(
            bodies[0],
            serde_json::json!({
                "sessionUpdate": "tool_call_update", "toolCallId": "call_1", "kind": "edit"
            })
        );
        assert_eq!(bodies[1]["sessionUpdate"], "_sh.uniji/permission");
    }

    #[tokio::test]
    async fn a_known_id_is_patched_in_place_as_a_tool_call_update() {
        let bodies = raised_after(
            vec![serde_json::json!({
                "toolCallId": "call_1", "title": "Write a.rs", "kind": "edit",
                "status": "pending", "locations": [{"path": "/repo/a.rs"}],
                "_meta": {"x.test/kept": 1, "x.test/replaced": 1},
            })],
            serde_json::json!({"type": "tool_call", "toolCall": {
                "toolCallId": "call_1", "locations": null,
                "content": [{"type": "content", "content": {"type": "text", "text": "new"}}],
                "_meta": {"x.test/replaced": 2},
            }}),
        )
        .await;

        assert_eq!(bodies.len(), 2);
        assert_eq!(
            bodies[0],
            serde_json::json!({
                "sessionUpdate": "tool_call_update", "toolCallId": "call_1",
                "title": "Write a.rs", "kind": "edit", "status": "pending",
                "content": [{"type": "content", "content": {"type": "text", "text": "new"}}],
                "_meta": {"x.test/kept": 1, "x.test/replaced": 2},
            })
        );
    }

    /// The second request names its source and no kind, so it cannot be read as a command's.
    #[tokio::test]
    async fn an_ask_carries_its_calls_description_and_clears_none_of_its_marks() {
        let marks = serde_json::json!({"source": {"type": "builtin"}, "description": "Build it"});
        for asked in [
            serde_json::json!({"toolCallId": "call_1", "title": "make"}),
            serde_json::json!({"toolCallId": "call_1", "title": "make",
                "_meta": {"sh.uniji/toolCall": {"source": {"type": "builtin"}}}}),
        ] {
            let bodies = raised_after(
                vec![serde_json::json!({
                    "toolCallId": "call_1", "title": "make", "kind": "execute",
                    "_meta": {"sh.uniji/toolCall": marks},
                })],
                serde_json::json!({"type": "tool_call", "toolCall": asked}),
            )
            .await;

            assert_eq!(bodies[0]["_meta"]["sh.uniji/toolCall"], marks);
            assert_eq!(
                bodies[1]["subject"]["toolCall"]["_meta"]["sh.uniji/toolCall"],
                marks
            );
        }
    }

    #[tokio::test]
    async fn an_ask_leaves_out_its_calls_explanation() {
        let marks = serde_json::json!({"description": "Build it"});
        let mut held = marks.clone();
        held["explanation"] = serde_json::json!({"type": "running"});
        let bodies = raised_after(
            vec![serde_json::json!({
                "toolCallId": "call_1", "title": "make", "kind": "execute",
                "_meta": {"sh.uniji/toolCall": held},
            })],
            serde_json::json!({"type": "tool_call",
                "toolCall": {"toolCallId": "call_1", "title": "make"}}),
        )
        .await;

        assert_eq!(
            bodies[1]["subject"]["toolCall"]["_meta"]["sh.uniji/toolCall"],
            marks
        );
    }

    #[tokio::test]
    async fn a_command_subject_touches_no_call() {
        let bodies = raised_after(
            Vec::new(),
            serde_json::json!({"type": "command", "command": "ls", "cwd": "/repo",
                "toolCallId": "call_1"}),
        )
        .await;

        assert_eq!(bodies.len(), 1);
    }

    #[test]
    fn a_minted_call_ends_completed_only_when_allowed() {
        let request = asking(&serde_json::json!({"type": "tool_call",
            "toolCall": {"toolCallId": "m"}}));

        for (outcome, status) in [
            (selected("once"), v2::ToolCallStatus::Completed),
            (selected("no"), v2::ToolCallStatus::Cancelled),
            (cancelled(), v2::ToolCallStatus::Cancelled),
        ] {
            assert_eq!(minted_call_status(&request.options, &outcome), status);
        }
    }

    #[test]
    fn only_a_call_named_after_the_permission_is_the_servers_own() {
        let minted = asking(&serde_json::json!({"type": "tool_call",
            "toolCall": {"toolCallId": "p1"}}));
        let agents = asking(&serde_json::json!({"type": "tool_call",
            "toolCall": {"toolCallId": "toolu_1"}}));

        assert!(own_call(&minted.permission_id, minted.subject.as_ref()).is_some());
        assert!(own_call(&agents.permission_id, agents.subject.as_ref()).is_none());
    }
}
