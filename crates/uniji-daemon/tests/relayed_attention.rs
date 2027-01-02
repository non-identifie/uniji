//! A session on a relayed server asking for a person: its row, for every client of the daemon,
//! and what ends the request.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::session_home;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    Altered, CancelLog, Gate, ToolCaller, cancellable_stub_runner, harness, relay_daemons,
};
use uniji_protocol::daemon::{DaemonRequest, NeedsUserRequest};
use uniji_protocol::prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt as _};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{ArchiveSessionRequest, DeleteSessionRequest, SessionId};
use uniji_protocol::{RpcError, error_code, method, notification};

use crate::calls::{bound, new_session_in};
use crate::hub::Client;
use crate::relayed_tools::{
    CALLER_KEY, SETTLED, SOON, Working, adapter, call, gated_adapter, queued_behind_the_turn, send,
    working, working_on,
};

const REASON: &str = "Pull request ready to merge";

async fn ask(state: &Arc<SharedState>, token: &str, reason: &str) -> Result<Value, RpcError> {
    let request = NeedsUserRequest {
        token: token.to_string(),
        reason: reason.to_string(),
        details: Some("Checks are green".to_string()),
    };
    call(state, DaemonRequest::NeedsUser(request)).await
}

impl Working {
    async fn asks(&self) {
        let answer = ask(&self.hub.state, &self.token, REASON).await;
        assert_eq!(answer.expect("asked"), json!({}));
        assert_eq!(self.reads().await.as_deref(), Some(REASON));
    }

    async fn reads(&self) -> Option<String> {
        session_home::row(&self.hub.state, &self.session)
            .await
            .expect("listed in time")
            .and_then(|row| row.uniji.needs_user)
    }

    async fn once_its_row(&self, what: &str, holds: impl Fn(bool, Option<&str>) -> bool) {
        tokio::time::timeout(SOON, async {
            loop {
                let row = session_home::row(&self.hub.state, &self.session)
                    .await
                    .expect("listed in time")
                    .expect("listed");
                if holds(row.status().has_turn(), row.uniji.needs_user.as_deref()) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the row never reads {what}"));
    }

    async fn ends_its_turn(&self) {
        self.gate.open();
        self.once_its_row("idle", |running, _| !running).await;
        tokio::time::sleep(SETTLED).await;
        self.gate.close();
    }

    async fn stops_asking(&self) {
        self.once_its_row("no request", |_, reason| reason.is_none())
            .await;
    }

    /// Prompts the session on its own server, which the daemon is not told of.
    async fn prompted_on_its_server(&self) {
        let prompt = PromptRequest::text(self.session.clone(), "one more".to_string());
        handle_request(ClientRequest::Prompt(prompt), &self.hub.relayed)
            .await
            .expect("accepted");
    }

    async fn person(&self) -> Client {
        let mut person = Client::to(&self.hub.state).await;
        let session = json!({"sessionId": self.session});
        person.call(method::RESUME, session).await;
        person
    }

    async fn dismissed_by(&self, person: &mut Client, reason: &str) -> Value {
        let asked = json!({"sessionId": self.session, "reason": reason});
        person.call(method::DISMISS_ATTENTION, asked).await
    }

    /// The daemon run again over the files it kept, relaying the same server.
    fn restarted(self) -> Self {
        let (state, _events) = harness(adapter("claude", "c"));
        let caller = Some(ToolCaller::Named(CALLER_KEY));
        let servers = [("relayed", caller, Arc::clone(&self.hub.relayed))];
        let tokens = self.hub.dir.path().join("relay-tokens.json");
        relay_daemons(&state, &servers, &tokens);
        let token = bound(&state, &self.session);
        let mut again = self;
        again.hub.state = state;
        again.token = token;
        again
    }
}

fn row_of<'a>(listed: &'a Value, session: &SessionId) -> &'a Value {
    let rows = listed["result"]["sessions"].as_array().expect("rows");
    let row = rows.iter().find(|row| row["sessionId"] == session.as_str());
    &row.expect("listed")["_meta"]["sh.uniji/session"]
}

async fn prompt(person: &mut Client, session: &SessionId) -> i64 {
    let prompt = PromptRequest::text(session.clone(), "go on".to_string());
    let prompt = serde_json::to_value(prompt).expect("encodes");
    person.ask(method::PROMPT, prompt).await
}

#[tokio::test]
async fn a_relayed_sessions_request_is_on_its_row_for_two_clients() {
    let working = working().await;
    let mut clients = [working.person().await, working.person().await];
    for client in &mut clients {
        let topic = json!({"topic": "sessions"});
        client.call(method::SUBSCRIBE, topic).await;
        client.call(method::LIST_SESSIONS, json!({})).await;
    }

    working.asks().await;

    for client in &mut clients {
        let row = loop {
            let mut told = client.heard(notification::SESSION_CHANGED).await;
            let row = told["session"]["_meta"]["sh.uniji/session"].take();
            if !row["needsUser"].is_null() {
                break row;
            }
        };
        let listed = client.call(method::LIST_SESSIONS, json!({})).await;
        for row in [&row, row_of(&listed, &working.session)] {
            assert_eq!(row["needsUser"], REASON);
            assert_eq!(row["attention"], json!({"details": "Checks are green"}));
        }
    }
}

#[tokio::test]
async fn a_request_outlives_the_turn_that_raised_it_and_ends_with_the_next() {
    let working = working().await;
    working.asks().await;

    working.ends_its_turn().await;
    assert_eq!(working.reads().await.as_deref(), Some(REASON));

    working.prompted_on_its_server().await;
    working.stops_asking().await;
}

#[tokio::test]
async fn a_request_ends_with_a_turn_queued_before_it() {
    let working = working().await;
    let queued = tokio::spawn({
        let relayed = Arc::clone(&working.hub.relayed);
        let prompt = PromptRequest::text(working.session.clone(), "one more".to_string());
        async move { handle_request(ClientRequest::Prompt(prompt), &relayed).await }
    });
    queued_behind_the_turn(&working.hub, &working.session).await;
    working.asks().await;

    working.gate.open();
    queued.await.expect("joins").expect("accepted");

    working.stops_asking().await;
}

#[tokio::test]
async fn a_request_ends_as_the_queued_turn_runs_rather_than_with_it() {
    let gate = Gate::closed();
    let runner = cancellable_stub_runner("b", Some(gate.clone()), CancelLog::default());
    let working = working_on(vec![("build".to_string(), runner)], gate, None).await;
    let queued = tokio::spawn({
        let relayed = Arc::clone(&working.hub.relayed);
        let prompt = PromptRequest::text(working.session.clone(), "one more".to_string());
        async move { handle_request(ClientRequest::Prompt(prompt), &relayed).await }
    });
    queued_behind_the_turn(&working.hub, &working.session).await;
    working.asks().await;

    let cancel = CancelSessionNotification::new(working.session.clone());
    uniji_daemon::ipc::cancel_session(cancel, &working.hub.relayed)
        .await
        .expect("cancels");
    queued.await.expect("joins").expect("accepted");

    working
        .once_its_row("the queued turn, asking nothing", |running, reason| {
            running && reason.is_none()
        })
        .await;
}

#[tokio::test]
async fn a_persons_prompt_ends_a_request_and_its_dismissal() {
    let working = working().await;
    working.asks().await;
    working.ends_its_turn().await;
    let mut person = working.person().await;

    let asked = prompt(&mut person, &working.session).await;
    let answered = person.answer(asked).await;
    assert!(answered.get("result").is_some(), "{answered}");
    working.stops_asking().await;

    working.asks().await;
    working.dismissed_by(&mut person, REASON).await;
    working.ends_its_turn().await;
    let asked = prompt(&mut person, &working.session).await;
    person.answer(asked).await;
    working.asks().await;
}

#[tokio::test]
async fn a_prompt_its_server_refuses_leaves_the_request() {
    let gate = Gate::closed();
    let agents = gated_adapter("build", "b", Some(gate.clone()));
    let working = working_on(agents, gate, Some(Altered::PromptsRefused)).await;
    working.asks().await;
    let mut person = working.person().await;

    let asked = prompt(&mut person, &working.session).await;
    let answered = person.answer(asked).await;

    assert!(answered.get("error").is_some(), "{answered}");
    assert_eq!(working.reads().await.as_deref(), Some(REASON));
}

#[tokio::test]
async fn a_dismissed_reason_stays_quiet_through_a_restart_and_another_sessions_message() {
    let working = working().await;
    working.asks().await;
    let mut person = working.person().await;

    working.dismissed_by(&mut person, "Another reason").await;
    assert_eq!(working.reads().await.as_deref(), Some(REASON));
    let answered = working.dismissed_by(&mut person, REASON).await;
    assert_eq!(answered["result"], json!({}), "{answered}");
    assert_eq!(working.reads().await, None);

    let working = working.restarted();
    let again = ask(&working.hub.state, &working.token, REASON).await;
    assert_eq!(again.expect("answered"), json!({"dismissed": true}));
    let sender = new_session_in(&working.hub.state, working.hub.dir.path()).await;
    let message = send(bound(&working.hub.state, &sender), &working.session);
    call(&working.hub.state, message).await.expect("sent");
    let again = ask(&working.hub.state, &working.token, REASON).await;
    assert_eq!(again.expect("answered"), json!({"dismissed": true}));

    let other = ask(&working.hub.state, &working.token, "The build failed").await;
    assert_eq!(other.expect("asked"), json!({}));
    assert_eq!(working.reads().await.as_deref(), Some("The build failed"));
}

#[tokio::test]
async fn a_request_survives_a_restart_and_still_ends_with_the_next_turn() {
    let working = working().await;
    working.asks().await;
    working.ends_its_turn().await;

    let working = working.restarted();

    assert_eq!(working.reads().await.as_deref(), Some(REASON));
    working.prompted_on_its_server().await;
    working.stops_asking().await;
}

#[tokio::test]
async fn a_restart_during_the_calling_turn_does_not_read_it_as_a_new_one() {
    let working = working().await;
    working.asks().await;

    let working = working.restarted();
    tokio::time::sleep(SETTLED).await;
    working.ends_its_turn().await;

    assert_eq!(working.reads().await.as_deref(), Some(REASON));
}

#[tokio::test]
async fn a_dismissal_that_cannot_be_saved_is_refused_and_leaves_the_request() {
    let working = working().await;
    working.asks().await;
    let mut person = working.person().await;
    let staged = working.hub.dir.path().join("relayed-attention.json.tmp");
    std::fs::create_dir(staged).expect("takes the file's place");

    let refused = working.dismissed_by(&mut person, REASON).await;

    assert_eq!(refused["error"]["code"], error_code::INTERNAL_ERROR);
    assert_eq!(working.reads().await.as_deref(), Some(REASON));
}

#[tokio::test]
async fn an_archive_and_a_deletion_each_end_a_request() {
    let working = working().await;
    working.asks().await;
    working.ends_its_turn().await;
    let archive = ArchiveSessionRequest::new(working.session.clone());

    handle_request(ClientRequest::Archive(archive), &working.hub.relayed)
        .await
        .expect("archives");
    working.stops_asking().await;

    let deleted = crate::relayed_tools::working().await;
    deleted.asks().await;
    deleted.ends_its_turn().await;
    let delete = DeleteSessionRequest::new(deleted.session.clone());
    handle_request(ClientRequest::Delete(delete), &deleted.hub.relayed)
        .await
        .expect("deletes");
    let file = deleted.hub.dir.path().join("relayed-attention.json");
    tokio::time::timeout(SOON, async {
        while std::fs::read_to_string(&file)
            .expect("kept")
            .contains(REASON)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("nothing is kept of a deleted session");
}

#[tokio::test]
async fn a_reason_is_held_to_the_limits_of_the_daemons_own() {
    let working = working().await;

    let refused = ask(&working.hub.state, &working.token, "one\ntwo")
        .await
        .expect_err("two lines");

    assert_eq!(refused.code, error_code::INVALID_PARAMS, "{refused:?}");
    assert_eq!(working.reads().await, None);
}
