//! The cases the translators share, over a scripted host.

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_orca::Hub;
use uniji_orca::testing::FakeOrca;
use uniji_server::testing::cases::{Known, Stage, Subject};

use crate::common::{connected, message, session_id, turn};

struct Orca {
    fake: FakeOrca,
    hub: Arc<Hub>,
}

fn pending() -> Value {
    json!({"state": "pending", "selectedOptionId": null, "resolvedBy": null, "resolvedAt": null})
}

fn approval() -> Value {
    json!({"itemId": "ap1", "body": {"kind": "approval", "title": "Bash", "detail": "rm -rf build",
        "options": [
            {"id": "yes", "label": "Allow", "intent": "allow_once"},
            {"id": "no", "label": "Deny", "intent": "reject_once"},
        ],
        "resolution": pending()}})
}

fn question() -> Value {
    json!({"itemId": "q1", "body": {"kind": "question", "question": "Before I start",
        "options": [], "resolution": pending(),
        "questions": [{"id": "colour", "question": "Which colour?", "multiSelect": false,
            "options": [{"id": "red", "label": "Red"}, {"id": "blue", "label": "Blue"}]}]}})
}

impl Subject for Orca {
    type Hub = Hub;

    const KNOWN: &'static [Known] = &[];

    async fn at(stage: Stage) -> Self {
        let fake = FakeOrca::start().await;
        let journal = match stage {
            Stage::Idle => vec![message("u0", "user", "Hi")],
            Stage::TurnRunning => vec![turn("t1", "running")],
            Stage::AskingPermission => vec![approval()],
            Stage::AskingQuestion => vec![question()],
        };
        fake.journal(&session_id(), journal);
        fake.options(
            &session_id(),
            json!({"models": [{"id": "sonnet", "label": "Sonnet", "isDefault": true,
                    "efforts": []}],
                "current": {"model": "sonnet", "permissionMode": "ask"}}),
        );
        fake.agents(
            &["claude", "codex"],
            json!({"agents": ["claude", "codex"], "settings": {}}),
        );
        let hub = connected(&fake).await;
        Self { fake, hub }
    }

    fn hub(&self) -> Arc<Hub> {
        Arc::clone(&self.hub)
    }

    fn session(&self) -> String {
        session_id()
    }

    fn cwd(&self) -> String {
        "/repo".to_string()
    }

    fn started_on(&self) -> Vec<String> {
        let agent = |sent: &Value| sent["agent"].as_str().map(String::from);
        let creates = self.fake.requests("agentSession.create");
        creates.iter().filter_map(agent).collect()
    }

    fn answers_sent(&self) -> usize {
        ["respondToApproval", "respondToQuestion"]
            .into_iter()
            .map(|verb| self.fake.requests(&format!("agentSession.{verb}")).len())
            .sum()
    }

    fn told_to_stop(&self) -> bool {
        !self.fake.requests("agentSession.cancel").is_empty()
    }
}

uniji_server::shared_cases!(Orca);
