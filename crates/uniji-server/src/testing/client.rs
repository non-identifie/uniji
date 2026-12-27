//! A Uniji client of a [`Backend`], served in this process the way a real one is.

#![allow(
    clippy::expect_used,
    clippy::missing_panics_doc,
    clippy::panic,
    reason = "a test's client fails the test"
)]

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_protocol::initialize::{Implementation, InitializeRequest, InitializeRequestExt as _};
use uniji_protocol::method;

use crate::backend::Backend;
use crate::pipe::{self, Delivery, Pipe};

/// How long one frame may take: a guard against a hang, never a measure.
const HANG_GUARD: Duration = Duration::from_secs(60);

/// A client past its `initialize`, numbering its own requests. Every wait that finds nothing
/// panics.
///
/// A frame passed over by one wait is kept for the next, so a push ahead of a reply is not lost.
#[derive(Debug)]
pub struct ServedClient {
    pipe: Pipe,
    next_id: u64,
    passed_over: VecDeque<Value>,
    greeting: Value,
}

impl ServedClient {
    /// A Uniji client `backend` has greeted.
    pub async fn greeted<B: Backend>(backend: Arc<B>) -> Self {
        Self::over(pipe::serve(backend)).await
    }

    /// A Uniji client greeted over `pipe`, as a translator's own `open_pipe` hands one out.
    pub async fn over(pipe: Pipe) -> Self {
        let mut client = Self {
            pipe,
            next_id: 0,
            passed_over: VecDeque::new(),
            greeting: Value::Null,
        };
        let hello = InitializeRequest::uniji_client(Implementation::new("uniji-test", "0.0.0"));
        let hello = serde_json::to_value(hello).expect("an initialize serialises");
        client.greeting = client.result(method::INITIALIZE, hello).await;
        client
    }

    /// What `initialize` answered.
    pub fn greeting(&self) -> &Value {
        &self.greeting
    }

    /// Sends a request and answers the id it carries, for [`Self::answer`].
    pub fn send(&mut self, method: &str, params: Value) -> u64 {
        self.next_id += 1;
        let mut request = json!({"jsonrpc": "2.0", "id": self.next_id, "method": method});
        request["params"] = params;
        self.pipe
            .send(request.to_string())
            .expect("the pipe is open");
        self.next_id
    }

    /// Sends a notification, which nothing answers.
    pub fn notify(&self, method: &str, params: Value) {
        let mut notification = json!({"jsonrpc": "2.0", "method": method});
        notification["params"] = params;
        self.pipe
            .send(notification.to_string())
            .expect("the pipe is open");
    }

    /// The whole response to the request `id`: its `result` or its `error`.
    pub async fn answer(&mut self, id: u64) -> Value {
        self.until(|frame| is_response(frame) && frame["id"] == id)
            .await
    }

    /// Sends a request and waits for its whole response.
    pub async fn call(&mut self, method: &str, params: Value) -> Value {
        let id = self.send(method, params);
        self.answer(id).await
    }

    /// The `result` of a request that must succeed.
    pub async fn result(&mut self, method: &str, params: Value) -> Value {
        let mut response = self.call(method, params).await;
        assert!(response.get("result").is_some(), "{method}: {response}");
        response["result"].take()
    }

    /// Makes `session_id` active on this connection, as a client must before prompting it.
    pub async fn resume(&mut self, session_id: &str) -> Value {
        self.result(method::RESUME, json!({"sessionId": session_id}))
            .await
    }

    /// `_sh.uniji/session/open`'s result.
    pub async fn open(&mut self, session_id: &str) -> Value {
        self.result(method::OPEN_SESSION, json!({"sessionId": session_id}))
            .await
    }

    /// The first frame not yet taken that `pick` accepts.
    pub async fn until(&mut self, pick: impl Fn(&Value) -> bool) -> Value {
        let heard = self.until_within(HANG_GUARD, pick).await;
        heard.unwrap_or_else(|| panic!("nothing awaited came; passed over: {:?}", self.passed_over))
    }

    /// [`Self::until`], or `None` once `bound` has passed: for a frame that may never come.
    pub async fn until_within(
        &mut self,
        bound: Duration,
        pick: impl Fn(&Value) -> bool,
    ) -> Option<Value> {
        if let Some(at) = self.passed_over.iter().position(&pick) {
            return self.passed_over.remove(at);
        }
        let deadline = tokio::time::Instant::now() + bound;
        loop {
            let delivery = tokio::time::timeout_at(deadline, self.pipe.next())
                .await
                .ok()?;
            let Delivery::Frame(text) = delivery else {
                panic!("{delivery:?}; passed over: {:?}", self.passed_over);
            };
            let frame = serde_json::from_str(&text).expect("a JSON frame");
            if pick(&frame) {
                return Some(frame);
            }
            self.passed_over.push_back(frame);
        }
    }

    /// Every frame a wait has passed over, in the order they came, and forgets them.
    pub fn take_passed_over(&mut self) -> Vec<Value> {
        self.passed_over.drain(..).collect()
    }
}

/// Whether `frame` answers one of the client's requests, rather than asking or telling it something.
fn is_response(frame: &Value) -> bool {
    frame.get("method").is_none()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::{LineSink as _, LineStream as _};

    /// A server that greets, then says `frames` ahead of its answer to the next request.
    fn saying(frames: Vec<Value>) -> Pipe {
        let (pipe, mut ends) = Pipe::new();
        tokio::spawn(async move {
            let _stop = ends.stop;
            let mut ahead = vec![Vec::new(), frames].into_iter();
            while let Ok(Some(line)) = ends.lines.next_line().await {
                let asked: Value = serde_json::from_slice(&line).expect("json");
                for frame in ahead.next().unwrap_or_default() {
                    ends.sink.write_line(frame.to_string()).await.expect("open");
                }
                let answer =
                    json!({"jsonrpc": "2.0", "id": asked["id"], "result": {"to": asked["method"]}});
                ends.sink
                    .write_line(answer.to_string())
                    .await
                    .expect("open");
            }
        });
        pipe
    }

    #[tokio::test]
    async fn a_push_ahead_of_a_reply_is_kept_for_the_next_wait() {
        let mut client = ServedClient::over(saying(vec![json!({"method": "pushed"})])).await;

        let answered = client.result("asked", json!({})).await;

        assert_eq!(client.greeting()["to"], "initialize");
        assert_eq!(answered["to"], "asked");
        client.until(|frame| frame["method"] == "pushed").await;
        assert_eq!(client.take_passed_over(), Vec::<Value>::new());
    }

    #[tokio::test]
    async fn a_request_from_the_server_is_not_taken_for_an_answer() {
        let asked_back = json!({"id": 2, "method": "session/request_permission"});
        let mut client = ServedClient::over(saying(vec![asked_back.clone()])).await;

        let answered = client.result("asked", json!({})).await;

        assert_eq!(answered["to"], "asked");
        assert_eq!(client.take_passed_over(), [asked_back]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_frame_that_never_comes_is_none_once_the_bound_has_passed() {
        let mut client = ServedClient::over(saying(Vec::new())).await;

        let heard = client.until_within(Duration::from_secs(1), |_| true).await;

        assert_eq!(heard, None);
    }
}
