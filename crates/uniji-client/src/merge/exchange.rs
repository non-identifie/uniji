//! One request sent on a backend's link, and its answer.

use std::sync::Arc;

use anyhow::{Result, bail};
use serde_json::Value;
use tokio::sync::oneshot;
use uniji_protocol::active;
use uniji_protocol::envelope::{RequestId, ResponsePayload};
use uniji_protocol::request::ClientRequest;

use super::{BackendId, LinkState, Refusal, Settle, Shared, Writer, with_backend};

/// One backend's link, as a request is sent on it.
pub(super) struct Link<'a> {
    pub(super) shared: &'a Shared,
    pub(super) at: usize,
    pub(super) writer: &'a Writer,
    pub(super) backend: &'a BackendId,
}

impl Link<'_> {
    /// Sends `request` and waits for its answer, noting what the answer did to the sessions
    /// active on the link.
    pub(super) async fn exchange(&self, request: ClientRequest) -> Result<Value> {
        self.send(request).await?.answer_from(self.backend).await
    }

    pub(super) async fn send(&self, request: ClientRequest) -> Result<Sent> {
        let Self {
            shared,
            at,
            writer,
            backend,
        } = *self;
        let method = request.method();
        let settle = active::changes_activity(method).then(|| Settle {
            method,
            named: request
                .params()
                .ok()
                .and_then(|params| active::named(&params).map(str::to_owned)),
        });
        let sets_options = match &request {
            ClientRequest::SetConfigOption(set) => Some(set.session_id.0.to_string()),
            _ => None,
        };
        let mut writer = writer.lock().await;
        let Some(writer) = writer.as_mut() else {
            bail!("the link to {backend} is down");
        };
        let id = writer.next_id();
        let (sent, answered) = oneshot::channel();
        let live = with_backend(shared, at, |held| {
            let live = held.link == LinkState::Live;
            if live {
                held.waiting.insert(id.clone(), sent);
                if let Some(session) = sets_options {
                    held.option_sets.insert(id.clone(), session);
                }
                if let Some(settle) = settle {
                    held.settles.insert(id.clone(), settle);
                }
            }
            live
        });
        if live != Some(true) {
            bail!("the link to {backend} is down");
        }
        let sent = Sent {
            shared: Arc::clone(shared),
            at,
            id,
            answered,
        };
        writer.send(request).await?;
        Ok(sent)
    }
}

/// A request waiting for its answer. Dropping it forgets the request.
pub(super) struct Sent {
    shared: Shared,
    at: usize,
    id: RequestId,
    answered: oneshot::Receiver<ResponsePayload>,
}

impl Drop for Sent {
    fn drop(&mut self) {
        self.answered.close();
        with_backend(&self.shared, self.at, |held| held.forget_request(&self.id));
    }
}

impl Sent {
    pub(super) async fn answer_from(mut self, backend: &BackendId) -> Result<Value> {
        match (&mut self.answered).await {
            Ok(ResponsePayload::Result(result)) => Ok(result),
            Ok(ResponsePayload::Error(error)) => Err(Refusal {
                code: error.code,
                reason: error.reason().map(str::to_string),
                confirm: error
                    .data
                    .as_ref()
                    .and_then(|data| data["confirm"].as_str())
                    .map(str::to_string),
                message: error.message,
            }
            .into()),
            Ok(_) => bail!("{backend} sent an unknown answer"),
            Err(_) => bail!("the link to {backend} closed before it answered"),
        }
    }
}
