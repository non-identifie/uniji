//! The cases the translators share, over the recorded dashboard.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};
use uniji_hermes::Hub;
use uniji_hermes::testing::FakeHermes;
use uniji_protocol::event::Event;
use uniji_server::testing::cases::{Because, Known, Stage, Subject};

use crate::common::{
    TAPE, approval, asked_by, connected, interruptible, methods, opened, prompt, requested,
    runtime, sent, session, until, until_tool_call,
};

const CWD: &str = "/tmp/work";

struct Hermes {
    fake: Arc<FakeHermes>,
    hub: Arc<Hub>,
    started: AtomicUsize,
}

fn roster() -> Value {
    json!({"profiles": [
        {"name": "default", "is_default": true, "display_name": ""},
        {"name": "ops", "is_default": false, "display_name": "Operations"},
    ]})
}

fn clarify() -> Value {
    json!({"session_id": runtime(), "questions": [
        {"qid": "q0", "question": "Which colour?", "choices": ["red", "blue"], "multi_select": false},
    ]})
}

impl Subject for Hermes {
    type Hub = Hub;

    const KNOWN: &'static [Known] = &[Known {
        case: "options_of_an_open_session_are_its_own",
        fails_with: "is not served here",
        because: Because::Documented("the Hermes page, under session/options"),
    }];

    async fn at(stage: Stage) -> Self {
        let (fake, hub) = match stage {
            Stage::TurnRunning => interruptible(TAPE).await,
            _ => connected().await,
        };
        let fake = Arc::new(fake);
        let mut events = hub.events();
        match stage {
            Stage::Idle => {
                fake.answer_next("profiles.list", Ok(roster()));
                hub.agents().await;
            }
            Stage::TurnRunning => {
                prompt(&hub, "run a shell call").await;
                until_tool_call(&mut events).await;
            }
            Stage::AskingPermission => {
                opened(&hub).await;
                asked_by(&fake, "srq-1", "approval", approval(&["once", "deny"]));
                requested(&mut events).await;
            }
            Stage::AskingQuestion => {
                opened(&hub).await;
                asked_by(&fake, "srq-1", "clarify", clarify());
                until(&mut events, |event| {
                    matches!(event, Event::ElicitationRequested(_)).then_some(())
                })
                .await;
            }
        }
        fake.answer_next("session.archive", Ok(json!({"archived": true})));
        fake.answer_next("session.close", Ok(json!({"closed": true})));
        Self {
            fake,
            hub,
            started: AtomicUsize::new(0),
        }
    }

    fn hub(&self) -> Arc<Hub> {
        Arc::clone(&self.hub)
    }

    fn session(&self) -> String {
        session()
    }

    fn cwd(&self) -> String {
        CWD.to_string()
    }

    fn before_start(&self, _agent: &str) {
        let profiles = json!({"profiles": [{"name": "default", "is_default": true}]});
        self.fake.answer_next("profiles.list", Ok(profiles));
        let nth = self.started.fetch_add(1, Ordering::Relaxed);
        self.fake.answer_next(
            "session.create",
            Ok(json!({
                "session_id": format!("runtime-{nth}"), "stored_session_id": format!("stored-{nth}"),
                "message_count": 0, "messages": [], "info": {"cwd": CWD, "lazy": true},
            })),
        );
    }

    fn started_on(&self) -> Vec<String> {
        sent(&self.fake, "session.create")
            .iter()
            .map(|create| match create["profile"].as_str() {
                Some(profile) => format!("hermes:{profile}"),
                None => "hermes".to_string(),
            })
            .collect()
    }

    fn answers_sent(&self) -> usize {
        self.fake.replies().len()
    }

    fn told_to_stop(&self) -> bool {
        methods(&self.fake).contains(&"session.interrupt".to_string())
    }
}

uniji_server::shared_cases!(Hermes);
