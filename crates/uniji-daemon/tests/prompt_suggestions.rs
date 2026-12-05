//! The next prompt claude-agent-acp predicts, read from AIR's
//! `session_info_update._meta.promptSuggestions`, reaches clients until a turn
//! starts.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast::Receiver;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{CancelLog, PromptLog, Wake, waking_stub_runner};
use uniji_protocol::entry::v2::ContentBlock;
use uniji_protocol::{
    event::Event,
    prompt::{PromptRequest, PromptRequestExt, PromptSuggestion},
    request::ClientRequest,
    session::{
        NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse, SessionId,
    },
};

const SOON: Duration = Duration::from_secs(5);
const NEXT: &str = "Run the tests again";

fn setup() -> (Arc<SharedState>, Receiver<SequencedEvent>, Wake) {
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
    (state, events, wake)
}

async fn new_session(state: &Arc<SharedState>) -> (SessionId, String) {
    let result = handle_request(
        ClientRequest::NewSession(
            NewSessionRequest {
                cwd: None,
                config_options: Vec::new(),
                ..NewSessionRequest::default()
            }
            .with_adapter("stub".to_string()),
        ),
        state,
    )
    .await
    .expect("the adapter starts");
    let session_id = serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string();
    let acp = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .and_then(|entry| entry.acp_session_id.clone())
        .expect("a minted session is bound");
    (session_id, acp)
}

async fn prompt(state: &Arc<SharedState>, session_id: &str) {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            "go".to_string(),
        )),
        state,
    )
    .await
    .expect("the prompt is accepted");
}

async fn opened(state: &Arc<SharedState>, session_id: &str) -> Vec<PromptSuggestion> {
    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("the session is in the session list");
    serde_json::from_value::<OpenSessionResponse>(result)
        .expect("decodes")
        .prompt_suggestions
}

async fn turn_ended(events: &mut Receiver<SequencedEvent>, session_id: &str) {
    tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the daemon is still publishing");
            if let Some(end) = event.event.turn_end()
                && end.session_id == session_id
            {
                return;
            }
        }
    })
    .await
    .expect("the turn ends");
}

async fn pushed(events: &mut Receiver<SequencedEvent>, session_id: &str) -> Vec<String> {
    tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the daemon is still publishing");
            if let Event::SessionPromptSuggestionsUpdate(params) = event.event
                && params.session_id == session_id
            {
                return params
                    .suggestions
                    .into_iter()
                    .flat_map(|suggestion| suggestion.prompt)
                    .filter_map(|block| match block {
                        ContentBlock::Text(text) => Some(text.text),
                        _ => None,
                    })
                    .collect();
            }
        }
    })
    .await
    .expect("prompt suggestions are pushed")
}

fn suggesting(texts: &[&str]) -> Value {
    let suggestions: Vec<Value> = texts.iter().map(|text| json!({"text": text})).collect();
    json!({
        "sessionUpdate": "session_info_update",
        "_meta": {"promptSuggestions": {"suggestions": suggestions}},
    })
}

async fn suggested_after_a_turn() -> (
    Arc<SharedState>,
    Receiver<SequencedEvent>,
    Wake,
    String,
    String,
) {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = new_session(&state).await;
    prompt(&state, &session_id).await;
    turn_ended(&mut events, &session_id).await;
    wake.raw(&acp, &suggesting(&[NEXT]))
        .expect("the stub is up");
    assert_eq!(pushed(&mut events, &session_id).await, [NEXT]);
    (state, events, wake, session_id, acp)
}

#[tokio::test]
async fn a_suggestion_after_a_turn_reaches_clients_and_open() {
    let (state, _events, _wake, session_id, _acp) = suggested_after_a_turn().await;
    assert_eq!(
        opened(&state, &session_id).await,
        [PromptSuggestion::new(vec![NEXT.into()])]
    );
}

#[tokio::test]
async fn the_next_prompt_clears_it() {
    let (state, mut events, _wake, session_id, _acp) = suggested_after_a_turn().await;
    prompt(&state, &session_id).await;
    assert_eq!(pushed(&mut events, &session_id).await, Vec::<String>::new());
    assert_eq!(
        opened(&state, &session_id).await,
        Vec::<PromptSuggestion>::new()
    );
}

#[tokio::test]
async fn an_empty_list_clears_it() {
    let (state, mut events, wake, session_id, acp) = suggested_after_a_turn().await;
    wake.raw(&acp, &suggesting(&[])).expect("the stub is up");
    assert_eq!(pushed(&mut events, &session_id).await, Vec::<String>::new());
    assert_eq!(
        opened(&state, &session_id).await,
        Vec::<PromptSuggestion>::new()
    );
}

#[tokio::test]
async fn a_suggestion_repeating_the_last_prompt_is_dropped() {
    let (_state, mut events, wake, session_id, acp) = suggested_after_a_turn().await;
    wake.raw(&acp, &suggesting(&["go", NEXT]))
        .expect("the stub is up");
    wake.raw(&acp, &suggesting(&["go"]))
        .expect("the stub is up");
    assert_eq!(pushed(&mut events, &session_id).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_blank_suggestion_is_none() {
    let (state, mut events, wake, session_id, acp) = suggested_after_a_turn().await;
    wake.raw(&acp, &suggesting(&["  "]))
        .expect("the stub is up");
    assert_eq!(pushed(&mut events, &session_id).await, Vec::<String>::new());
    assert_eq!(
        opened(&state, &session_id).await,
        Vec::<PromptSuggestion>::new()
    );
}

#[tokio::test]
async fn archiving_drops_it() {
    let (state, mut events, _wake, session_id, _acp) = suggested_after_a_turn().await;
    handle_request(
        ClientRequest::Archive(uniji_protocol::session::ArchiveSessionRequest::new(
            session_id.clone(),
        )),
        &state,
    )
    .await
    .expect("the session closes");
    assert_eq!(pushed(&mut events, &session_id).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_turn_the_agent_takes_on_its_own_shows_the_held_prediction_again() {
    let (state, mut events, wake, session_id, acp) = suggested_after_a_turn().await;
    wake.start(&acp).expect("the stub is up");
    assert_eq!(pushed(&mut events, &session_id).await, Vec::<String>::new());
    wake.end(&acp).expect("the stub is up");
    assert_eq!(pushed(&mut events, &session_id).await, [NEXT]);
    assert_eq!(
        opened(&state, &session_id).await,
        [PromptSuggestion::new(vec![NEXT.into()])]
    );
}

#[tokio::test]
async fn a_turn_the_agent_starts_on_its_own_clears_it() {
    let (state, mut events, wake, session_id, acp) = suggested_after_a_turn().await;
    wake.start(&acp).expect("the stub is up");
    assert_eq!(pushed(&mut events, &session_id).await, Vec::<String>::new());
    assert_eq!(
        opened(&state, &session_id).await,
        Vec::<PromptSuggestion>::new()
    );
}
