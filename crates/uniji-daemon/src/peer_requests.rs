//! The requests the daemon sends one connection on an extension's behalf, and their answers.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use serde_json::{Value, json};
use tokio::sync::oneshot;
use uniji_protocol::envelope::{Envelope, RequestId, ResponsePayload, RpcError};
use uniji_server::backend::Notice;
use uniji_server::serve::CANCEL_REQUEST;

use crate::extension::Peer;

/// Why a connection gave a request no result.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Unanswered {
    /// It answered with an error.
    Refused(RpcError),
    /// It ended first.
    Gone,
}

#[derive(Debug, Default)]
struct Asked {
    last_id: u64,
    waiting: HashMap<RequestId, oneshot::Sender<ResponsePayload>>,
}

/// The requests one connection was sent and has not answered. Their ids start with `request-`,
/// apart from the `question-` ones the server asks the same connection.
#[derive(Debug, Default)]
pub(crate) struct PeerRequests(Mutex<Asked>);

impl PeerRequests {
    fn asked(&self) -> MutexGuard<'_, Asked> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn open(&self) -> (RequestId, oneshot::Receiver<ResponsePayload>) {
        let (answer, answered) = oneshot::channel();
        let mut asked = self.asked();
        asked.last_id += 1;
        let id = RequestId::Text(format!("request-{}", asked.last_id));
        asked.waiting.insert(id.clone(), answer);
        (id, answered)
    }

    /// Hands `response` to whoever waits on `id`, or back when nobody does.
    pub(crate) fn settle(
        &self,
        id: &RequestId,
        response: ResponsePayload,
    ) -> Option<ResponsePayload> {
        let Some(answer) = self.asked().waiting.remove(id) else {
            return Some(response);
        };
        let _ = answer.send(response);
        None
    }
}

/// Withdraws a request nobody waits on any more, unless it was answered.
struct Waiting<'a> {
    peer: &'a Peer,
    id: RequestId,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let unanswered = self.peer.requests.asked().waiting.remove(&self.id);
        if unanswered.is_some() {
            let _ = self
                .peer
                .notify(CANCEL_REQUEST, json!({ "requestId": self.id }));
        }
    }
}

impl Peer {
    /// Sends this connection alone a request and waits for its result. Dropped before that, it
    /// withdraws the request with `$/cancel_request`.
    ///
    /// # Errors
    ///
    /// The connection's own refusal, or its end.
    pub async fn request(&self, method: &str, params: Value) -> Result<Value, Unanswered> {
        let (id, answered) = self.requests.open();
        let waiting = Waiting { peer: self, id };
        let sent = self.notices.send(Notice::Send {
            envelope: Envelope::request(waiting.id.clone(), method, params),
            taken: None,
        });
        if sent.is_err() {
            return Err(Unanswered::Gone);
        }
        tokio::select! {
            biased;
            answered = answered => match answered {
                Ok(ResponsePayload::Result(result)) => Ok(result),
                Ok(ResponsePayload::Error(error)) => Err(Unanswered::Refused(error)),
                _ => Err(Unanswered::Gone),
            },
            () = self.gone() => Err(Unanswered::Gone),
        }
    }
}
