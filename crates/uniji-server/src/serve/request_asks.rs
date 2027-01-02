//! What a request still being answered asks of the client that sent it: pages to open, scoped
//! to that request. The protocol specification's *Elicitation* page, § URL mode.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use uniji_protocol::elicitation::{CreateElicitationResponse, ElicitationId, Meta};
use uniji_protocol::question;

use super::{Arc, Outbox, RequestId, oneshot, questions, send, send_all};
use crate::sync::locked;

/// Asks the client that sent one request, and no other, while that request is answered.
#[derive(Clone)]
pub struct RequestAsks(Arc<Asking>);

struct Asking {
    request: RequestId,
    asked: Arc<std::sync::Mutex<questions::Asked>>,
    outbound: Outbox,
    ended: AtomicBool,
}

impl std::fmt::Debug for RequestAsks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("RequestAsks").field(&self.0.request).finish()
    }
}

/// Withdraws what a request still asks once it is answered, cancelled or dropped.
pub(super) struct Ending(RequestAsks);

impl Drop for Ending {
    fn drop(&mut self) {
        let Asking {
            request,
            asked,
            outbound,
            ended,
        } = &*self.0.0;
        let mut asked = locked(asked);
        ended.store(true, Ordering::Relaxed);
        send_all(outbound, asked.request_ended(request));
    }
}

/// A page the client was asked to open.
#[derive(Debug)]
pub struct OpenPage {
    elicitation_id: ElicitationId,
    answer: oneshot::Receiver<CreateElicitationResponse>,
}

impl OpenPage {
    /// The server's id for it, which [`RequestAsks::complete`] names.
    #[must_use]
    pub fn elicitation_id(&self) -> &ElicitationId {
        &self.elicitation_id
    }

    /// The client's response. `None` when it answered with an error or with what is no response
    /// to a page, or when the request that asked ended first.
    pub async fn answered(self) -> Option<CreateElicitationResponse> {
        self.answer.await.ok()
    }
}

impl RequestAsks {
    pub(super) fn new(
        request: RequestId,
        asked: Arc<std::sync::Mutex<questions::Asked>>,
        outbound: Outbox,
    ) -> (Self, Ending) {
        let asks = Self(Arc::new(Asking {
            request,
            asked,
            outbound,
            ended: AtomicBool::new(false),
        }));
        (asks.clone(), Ending(asks))
    }

    /// Asks the client to open `url`, carrying `meta` beside the server's own. `None` when it
    /// opens no pages, or when the request has been answered.
    #[must_use]
    pub fn open_page(&self, message: String, url: String, meta: Option<&Meta>) -> Option<OpenPage> {
        static MINTED: AtomicU64 = AtomicU64::new(1);
        let asking = &*self.0;
        let mut asked = locked(&asking.asked);
        if asking.ended.load(Ordering::Relaxed) {
            return None;
        }
        let minted = MINTED.fetch_add(1, Ordering::Relaxed);
        let elicitation_id = ElicitationId::from(format!("request-{minted}"));
        let page = question::page_request(&asking.request, &elicitation_id, message, url, meta);
        let (answering, answer) = oneshot::channel();
        let request = asked.ask_page(&asking.request, &elicitation_id, &page, answering)?;
        send(&asking.outbound, &request);
        Some(OpenPage {
            elicitation_id,
            answer,
        })
    }

    /// Says the page `elicitation_id` opened is done with, once.
    pub fn complete(&self, elicitation_id: &ElicitationId) {
        let asking = &*self.0;
        let completed = locked(&asking.asked).page_completed(elicitation_id);
        send_all(&asking.outbound, completed);
    }

    /// Takes back the page `elicitation_id`, which the request no longer needs opened.
    pub fn withdraw(&self, elicitation_id: &ElicitationId) {
        let asking = &*self.0;
        let withdrawn = locked(&asking.asked).page_withdrawn(elicitation_id);
        send_all(&asking.outbound, withdrawn);
    }
}
