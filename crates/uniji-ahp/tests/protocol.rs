//! The cases the translators share, over a scripted host.

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_ahp::Hub;
use uniji_ahp::testing::FakeHost;
use uniji_server::testing::cases::{Because, Known, Stage, Subject};

use crate::common::{CHAT, SESSION, chat_state, hub, message, session_state, summary};

struct Ahp {
    host: FakeHost,
    hub: Arc<Hub>,
}

fn agents() -> Value {
    let agent = |provider: &str| {
        json!({"provider": provider, "displayName": provider, "description": "",
            "models": [{"id": "default", "provider": provider, "name": "Default"}]})
    };
    json!([agent("copilot"), agent("claude-acp")])
}

fn config() -> Value {
    json!({
        "schema": { "type": "object", "properties": {
            "mode": { "type": "string", "title": "Mode", "enum": ["ask", "plan"],
                "enumLabels": ["Ask", "Plan"], "default": "ask", "sessionMutable": true }
        } },
        "values": { "mode": "ask" }
    })
}

/// A running turn holding `parts`.
fn turn(parts: &Value) -> Value {
    json!({ "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Work"),
        "responseParts": parts })
}

fn permission() -> Value {
    json!([{ "kind": "toolCall", "toolCall": {
        "status": "pending-confirmation", "toolCallId": "c1", "toolName": "shell",
        "displayName": "Shell", "invocationMessage": "rm -rf build",
        "options": [
            { "id": "allow", "label": "Allow", "kind": "approve" },
            { "id": "deny", "label": "Deny", "kind": "deny" }
        ]
    } }])
}

fn form() -> Value {
    json!([{ "kind": "inputRequest", "request": {
        "id": "q1", "message": "A question",
        "questions": [{ "kind": "single-select", "id": "mode", "message": "Which mode?",
            "required": true, "allowFreeformInput": false,
            "options": [{ "id": "fast", "label": "Fast" }, { "id": "safe", "label": "Safe" }] }]
    } }])
}

impl Subject for Ahp {
    type Hub = Hub;

    const KNOWN: &'static [Known] = &[
        Known {
            case: "archiving_stops_the_running_turn",
            fails_with: "was not told to stop the turn",
            because: Because::Task("uniji-ahp-archive-stops-turn"),
        },
        Known {
            case: "archiving_files_the_session_asleep",
            fails_with: "no row was pushed archived and asleep",
            because: Because::Task("uniji-ahp-archive-stops-turn"),
        },
    ];

    async fn at(stage: Stage) -> Self {
        let active = match stage {
            Stage::Idle => Value::Null,
            Stage::TurnRunning => turn(&json!([])),
            Stage::AskingPermission => turn(&permission()),
            Stage::AskingQuestion => turn(&form()),
        };
        let mut session = session_state();
        session["config"] = config();
        let host = FakeHost::speaking("1.1.0")
            .with_agents(agents())
            .with_resolved_config(config())
            .with_session_pages(vec![vec![summary(SESSION, "Work", "2026-12-11T10:00:00Z")]])
            .with_snapshot(SESSION, session)
            .with_snapshot(CHAT, chat_state(&json!([]), &active))
            .confirming();
        let hub = hub(&host).await;
        Self { host, hub }
    }

    fn hub(&self) -> Arc<Hub> {
        Arc::clone(&self.hub)
    }

    fn session(&self) -> String {
        SESSION.to_string()
    }

    fn cwd(&self) -> String {
        "/tmp/work".to_string()
    }

    fn started_on(&self) -> Vec<String> {
        let provider = |sent: &Value| sent["provider"].as_str().map(String::from);
        let creates = self.host.requests("createSession");
        creates.iter().filter_map(provider).collect()
    }

    fn answers_sent(&self) -> usize {
        self.dispatched(&["chat/toolCallConfirmed", "chat/inputCompleted"])
    }

    fn told_to_stop(&self) -> bool {
        self.dispatched(&["chat/turnCancelled"]) > 0
    }
}

impl Ahp {
    /// How many actions of these kinds the host was sent.
    fn dispatched(&self, kinds: &[&str]) -> usize {
        self.host
            .requests("dispatchAction")
            .iter()
            .filter(|sent| kinds.iter().any(|kind| sent["action"]["type"] == *kind))
            .count()
    }
}

uniji_server::shared_cases!(Ahp);
