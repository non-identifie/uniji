//! Where a session's title comes from: the first prompt line while the agent
//! sends none, an agent title over it, a rename over both.

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use tokio::sync::broadcast::Receiver;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::{LabelOrigin, SharedState};
use uniji_daemon::testing::{CancelLog, PromptLog, Wake, waking_stub_runner};
use uniji_protocol::{
    event::Event,
    prompt::{PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{NewSessionRequest, NewSessionResponse, SetSessionTitleRequest},
};

const SOON: Duration = Duration::from_secs(5);

struct Session {
    state: Arc<SharedState>,
    events: Receiver<SequencedEvent>,
    wake: Wake,
    id: String,
    acp: String,
}

async fn new_session() -> Session {
    let wake = Wake::new();
    let (state, events) = uniji_daemon::testing::harness(vec![(
        "stub".to_string(),
        waking_stub_runner(
            "stub",
            None,
            CancelLog::new(),
            wake.clone(),
            PromptLog::new(),
            None,
        ),
    )]);
    let result = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default().with_adapter("stub".to_string())),
        &state,
    )
    .await
    .expect("the adapter starts");
    let id = serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string();
    let acp = state
        .sessions
        .lock()
        .await
        .get(&id)
        .and_then(|entry| entry.acp_session_id.clone())
        .expect("a minted session is bound");
    Session {
        state,
        events,
        wake,
        id,
        acp,
    }
}

impl Session {
    async fn label(&self) -> (String, LabelOrigin) {
        let sessions = self.state.sessions.lock().await;
        let entry = sessions.get(&self.id).expect("the session");
        (entry.label.clone(), entry.label_origin)
    }

    async fn prompt(&mut self, text: &str) {
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(self.id.clone(), text.to_string())),
            &self.state,
        )
        .await
        .expect("the prompt is accepted");
        let id = self.id.clone();
        tokio::time::timeout(SOON, async {
            loop {
                let event = self.events.recv().await.expect("still publishing");
                if event
                    .event
                    .turn_end()
                    .is_some_and(|end| end.session_id == id)
                {
                    return;
                }
            }
        })
        .await
        .expect("the turn ends");
    }

    async fn agent_titles(&mut self, title: &str) {
        self.wake
            .raw(
                &self.acp,
                &json!({"sessionUpdate": "session_info_update", "title": title}),
            )
            .expect("the stub is up");
        self.titled(title).await;
    }

    async fn titled(&mut self, title: &str) {
        let id = self.id.clone();
        tokio::time::timeout(SOON, async {
            loop {
                if let Event::SessionChanged(params) =
                    self.events.recv().await.expect("still publishing").event
                    && params.session.id == id
                    && params.session.title == title
                {
                    return;
                }
            }
        })
        .await
        .expect("the title is published");
    }

    async fn rename(&self, title: &str) {
        handle_request(
            ClientRequest::SetTitle(SetSessionTitleRequest::new(
                self.id.clone(),
                title.to_string(),
            )),
            &self.state,
        )
        .await
        .expect("rename is accepted");
    }

    /// Lets a title the stub sent but the daemon refused reach it, so the
    /// assertion after it is not merely early.
    async fn settle(&mut self) {
        self.prompt("ping").await;
    }
}

#[tokio::test]
async fn a_session_not_yet_prompted_has_no_title() {
    let session = new_session().await;
    assert_eq!(
        session.label().await,
        ("Session 1".to_string(), LabelOrigin::Ordinal)
    );
}

#[tokio::test]
async fn the_first_prompt_line_titles_a_session_the_agent_left_untitled() {
    let mut session = new_session().await;
    session
        .prompt("\n  Fix the parser  \nIt drops the last token.")
        .await;
    assert_eq!(
        session.label().await,
        ("Fix the parser".to_string(), LabelOrigin::Titled)
    );

    session.prompt("A later prompt").await;
    assert_eq!(session.label().await.0, "Fix the parser");
}

#[tokio::test]
async fn a_first_prompt_that_reads_like_the_ordinal_still_titles_the_session() {
    let mut session = new_session().await;
    session.prompt("Session 1").await;
    session.prompt("A later prompt").await;
    assert_eq!(
        session.label().await,
        ("Session 1".to_string(), LabelOrigin::Titled)
    );
}

#[tokio::test]
async fn an_agent_title_replaces_the_prompt_line() {
    let mut session = new_session().await;
    session.prompt("Fix the parser").await;
    session.agent_titles("Parser drops last token").await;
    assert_eq!(
        session.label().await,
        ("Parser drops last token".to_string(), LabelOrigin::Titled)
    );
}

#[tokio::test]
async fn a_prompt_after_an_agent_title_leaves_it() {
    let mut session = new_session().await;
    session.agent_titles("Parser drops last token").await;
    session.prompt("Fix the parser").await;
    assert_eq!(session.label().await.0, "Parser drops last token");
}

#[tokio::test]
async fn a_rename_beats_the_prompt_line_and_the_agent() {
    let mut session = new_session().await;
    session.rename("Lisbon notes").await;
    session.prompt("Fix the parser").await;
    session
        .wake
        .raw(
            &session.acp,
            &json!({"sessionUpdate": "session_info_update", "title": "Parser"}),
        )
        .expect("the stub is up");
    session.settle().await;
    assert_eq!(
        session.label().await,
        ("Lisbon notes".to_string(), LabelOrigin::Renamed)
    );
}
