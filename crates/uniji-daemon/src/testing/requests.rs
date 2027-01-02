//! The requests the crate's tests send through the seam, and the waits that follow them.

use std::sync::Arc;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::sync::broadcast;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt, StateUpdateNotification};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, NewSessionRequest, NewSessionResponse,
    OpenSessionRequest, OpenSessionResponse, SessionInfo,
};

use crate::ipc::handle_request;
use crate::sequence::SequencedEvent;
use crate::state::SharedState;

pub(crate) async fn call<T: DeserializeOwned>(
    state: &Arc<SharedState>,
    request: ClientRequest,
) -> T {
    let method = request.method();
    let result = handle_request(request, state)
        .await
        .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
    serde_json::from_value(result).unwrap_or_else(|error| panic!("{method} answered: {error}"))
}

pub(crate) async fn started_as(state: &Arc<SharedState>, request: NewSessionRequest) -> String {
    call::<NewSessionResponse>(state, ClientRequest::NewSession(request))
        .await
        .session_id
        .to_string()
}

pub(crate) async fn started(state: &Arc<SharedState>, adapter: Option<&str>) -> String {
    let request = NewSessionRequest::default().with_adapter(adapter.map(str::to_string));
    started_as(state, request).await
}

pub(crate) async fn opened(state: &Arc<SharedState>, id: &str) -> OpenSessionResponse {
    let request = OpenSessionRequest {
        session_id: id.to_string(),
        limit: None,
    };
    call(state, ClientRequest::OpenSession(request)).await
}

pub(crate) async fn listed(state: &Arc<SharedState>) -> Vec<SessionInfo> {
    let request = ClientRequest::ListSessions(ListSessionsRequest::default());
    call::<ListSessionsResponse>(state, request).await.sessions
}

pub(crate) async fn prompted(state: &Arc<SharedState>, id: &str, text: &str) {
    let request = PromptRequest::text(id.to_string(), text.to_string());
    call::<Value>(state, ClientRequest::Prompt(request)).await;
}

/// `None` once `within` passes, which is how "this turn is still in flight" is asserted.
pub(crate) async fn ended_turn(
    events: &mut broadcast::Receiver<SequencedEvent>,
    id: &str,
    within: Duration,
) -> Option<StateUpdateNotification> {
    tokio::time::timeout(within, async {
        loop {
            match events.recv().await {
                Ok(SequencedEvent { event, .. })
                    if event.turn_end().is_some_and(|ended| ended.session_id == id) =>
                {
                    return event.turn_end().cloned();
                }
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    })
    .await
    .ok()
    .flatten()
}

pub(crate) async fn until(what: &str, mut ready: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !ready().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}
