//! The cases the translators share, over a scripted server.

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_opencode::Hub;
use uniji_opencode::testing::FakeOpenCode;
use uniji_server::testing::cases::{Because, Known, Stage, Subject};

use crate::common::{SESSION, TOKEN, login, opened, streaming, until_running};

const CWD: &str = "/Users/demo/Code/app";

struct OpenCode {
    fake: FakeOpenCode,
    hub: Arc<Hub>,
}

fn agent(id: &str) -> Value {
    json!({"id": id, "name": id, "mode": "primary", "hidden": false})
}

fn permission() -> Value {
    json!({"id": "per_1", "sessionID": SESSION, "action": "bash", "resources": ["ls"],
        "source": {"type": "tool", "messageID": "msg_1", "id": "call_1"}})
}

fn form() -> Value {
    json!({"id": "frm_1", "sessionID": SESSION, "title": "Questions",
        "metadata": {"kind": "question", "tool": {"messageID": "msg_1", "id": "call_1"}},
        "fields": [{"key": "q0", "type": "string", "title": "Colour",
            "description": "Which colour?", "custom": false,
            "options": [{"value": "red", "label": "red"}, {"value": "blue", "label": "blue"}]}]})
}

impl OpenCode {
    async fn until_asked(&self) {
        for _ in 0..200 {
            let held = opened(&self.hub, SESSION).await;
            if !held.pending_permissions.is_empty() || !held.pending_elicitations.is_empty() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        panic!("nothing was asked");
    }
}

impl Subject for OpenCode {
    type Hub = Hub;

    const KNOWN: &'static [Known] = &[Known {
        case: "options_of_an_open_session_are_its_own",
        fails_with: "is not served here",
        because: Because::Documented("the OpenCode page, under session/options"),
    }];

    async fn at(stage: Stage) -> Self {
        let fake = FakeOpenCode::start(TOKEN).await;
        fake.set_pages(vec![vec![json!({"id": SESSION, "title": "Work",
            "time": {"created": 1, "updated": 1}, "location": {"directory": CWD}})]]);
        fake.set_messages(SESSION, Vec::new());
        fake.set_models(vec![json!({"id": "opus", "modelID": "opus",
            "providerID": "anthropic", "name": "Opus", "enabled": true, "variants": []})]);
        fake.set_default_model(Some(json!({"providerID": "anthropic", "id": "opus"})));
        fake.set_agents(vec![agent("build"), agent("plan")]);
        let hub = Hub::connect(login(&fake, TOKEN)).await.expect("connects");
        opened(&hub, SESSION).await;
        streaming(&fake).await;
        let subject = Self { fake, hub };
        match stage {
            Stage::Idle => {}
            Stage::TurnRunning => {
                let started = json!({"sessionID": SESSION});
                subject.fake.emit("session.execution.started", started);
                until_running(&subject.hub, SESSION).await;
            }
            Stage::AskingPermission => {
                subject.fake.emit("permission.asked", permission());
                subject.until_asked().await;
            }
            Stage::AskingQuestion => {
                subject.fake.emit("form.created", json!({"form": form()}));
                subject.until_asked().await;
            }
        }
        subject
    }

    fn hub(&self) -> Arc<Hub> {
        Arc::clone(&self.hub)
    }

    fn session(&self) -> String {
        SESSION.to_string()
    }

    fn cwd(&self) -> String {
        CWD.to_string()
    }

    fn started_on(&self) -> Vec<String> {
        self.fake
            .creates()
            .iter()
            .map(|_| "opencode".to_string())
            .collect()
    }

    fn answers_sent(&self) -> usize {
        self.fake.permission_replies().len()
            + self.fake.form_replies().len()
            + self.fake.form_cancels().len()
    }

    fn told_to_stop(&self) -> bool {
        !self.fake.interrupts().is_empty()
    }
}

uniji_server::shared_cases!(OpenCode);
