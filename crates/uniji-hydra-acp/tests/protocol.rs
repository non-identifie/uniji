//! The cases the translators share, over a scripted hydra.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_hydra_acp::Hub;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::session::OpenSessionRequest;
use uniji_server::snapshot::SnapshotHold;
use uniji_server::testing::cases::{Because, Known, Stage, Subject};

const TOKEN: &str = "secret";
const SESSION: &str = "hydra_session_1";

struct Hydra {
    fake: FakeHydra,
    hub: Arc<Hub>,
}

fn agent(id: &str) -> Value {
    json!({"id": id, "name": id, "version": "1.0.0", "distributions": ["npx"],
        "installed": "yes", "source": "registry"})
}

impl Subject for Hydra {
    type Hub = Hub;

    const KNOWN: &'static [Known] = &[Known {
        case: "options_of_an_open_session_are_its_own",
        fails_with: "is not served here",
        because: Because::Documented("the hydra page, under session/options"),
    }];

    async fn at(stage: Stage) -> Self {
        let fake = FakeHydra::start(TOKEN).await;
        fake.put_agents(vec![agent("claude-acp"), agent("codex-acp")]);
        fake.add_session(SESSION);
        fake.declare(
            SESSION,
            json!({"configOptions": [{"id": "model", "name": "Model", "type": "select",
                "currentValue": "opus", "options": [{"value": "opus", "name": "Opus"}]}]}),
        );
        fake.put_row(
            json!({"sessionId": SESSION, "agentId": "claude-acp", "title": "one",
            "status": "warm", "busy": false, "awaitingInput": false,
            "updatedAt": "2026-10-16T18:01:23.000Z"}),
        );
        fake.stall_turns(SESSION);
        let hub = Hub::connect(&fake.url, TOKEN).await.expect("connects");
        match stage {
            Stage::Idle => {}
            Stage::TurnRunning => {
                hub.prompt(PromptRequest::text(SESSION, "go"))
                    .await
                    .expect("started");
            }
            Stage::AskingPermission => {
                let open = OpenSessionRequest {
                    session_id: SESSION.to_string(),
                    limit: None,
                };
                hub.open_session(open, &SnapshotHold::none())
                    .await
                    .expect("opens");
                let mut events = hub.events();
                fake.ask_permission(SESSION, "call-ls");
                tokio::time::timeout(Duration::from_secs(5), async {
                    while !matches!(
                        events.recv().await.expect("received").0,
                        Event::PermissionRequested(_)
                    ) {}
                })
                .await
                .expect("asked");
            }
            Stage::AskingQuestion => unreachable!("hydra raises no form"),
        }
        Self { fake, hub }
    }

    fn hub(&self) -> Arc<Hub> {
        Arc::clone(&self.hub)
    }

    fn session(&self) -> String {
        SESSION.to_string()
    }

    fn cwd(&self) -> String {
        "/tmp/w".to_string()
    }

    fn started_on(&self) -> Vec<String> {
        let agent = |sent: &Value| {
            sent["_meta"]["hydra-acp"]["agentId"]
                .as_str()
                .map(String::from)
        };
        self.fake.news().iter().filter_map(agent).collect()
    }

    fn answers_sent(&self) -> usize {
        self.fake.answers().len()
    }

    fn told_to_stop(&self) -> bool {
        !self.fake.cancels().is_empty() || !self.fake.closes().is_empty()
    }
}

uniji_server::shared_cases!(Hydra);
