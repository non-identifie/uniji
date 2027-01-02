use super::*;

/// A login the stub was asked for, which the test asks through and answers.
pub(super) struct Login {
    asks: RequestAsks,
    answer: oneshot::Sender<Reply>,
}

pub(super) async fn scripted(logins: &mpsc::UnboundedSender<Login>, asks: RequestAsks) -> Reply {
    let (answer, answered) = oneshot::channel();
    let _ = logins.send(Login { asks, answer });
    answered.await.expect("the test answers the login")
}

/// A connection that opens pages when `urls`, with its login `7` asked of the stub.
async fn logging_in(urls: bool) -> (Peer, Login, mpsc::UnboundedReceiver<Login>) {
    let (logins, mut asked) = mpsc::unbounded_channel();
    let (received, lines) = answering_with(Arc::new(Stub {
        logins: Some(logins),
        ..Stub::default()
    }));
    let mut peer = Peer { received, lines };
    let mut initialize = initialize_frame(0);
    if urls {
        initialize["params"]["capabilities"]["elicitation"] = json!({"url": {}});
    }
    peer.send(initialize).await;
    assert_eq!(peer.next().await["id"], 0);
    peer.send(login_frame(7)).await;
    let login = asked_for(&mut asked).await;
    (peer, login, asked)
}

fn login_frame(id: u64) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": method::AUTH_LOGIN,
        "params": {"agent": "a", "methodId": "browser"}})
}

async fn asked_for(logins: &mut mpsc::UnboundedReceiver<Login>) -> Login {
    tokio::time::timeout(Duration::from_secs(5), logins.recv())
        .await
        .expect("the backend is asked in time")
        .expect("the stub is there")
}

fn page(login: &Login) -> Option<OpenPage> {
    let url = "https://example.com/authorize".to_string();
    login.asks.open_page("Sign in".to_string(), url, None)
}

#[tokio::test]
async fn the_requests_after_a_login_are_answered_before_it() {
    let (mut peer, login, _logins) = logging_in(true).await;

    peer.send(json!({"jsonrpc": "2.0", "id": 8, "method": method::ARCHIVE,
        "params": {"sessionId": "a1"}}))
        .await;
    assert_eq!(peer.next().await["id"], 8);

    login.answer.send(Ok(json!({}))).expect("still asked");
    assert_eq!(
        peer.next().await,
        json!({"jsonrpc": "2.0", "id": 7, "result": {}})
    );
}

#[tokio::test]
async fn a_request_slow_to_answer_holds_no_other_request_and_can_be_cancelled() {
    for slow in [
        method::AUTH_STATUS,
        method::AUTH_LOGOUT,
        method::DIFF,
        method::REFERENCES,
    ] {
        let (mut peer, _login, _logins) = logging_in(true).await;
        peer.send(json!({"jsonrpc": "2.0", "id": 8, "method": slow,
            "params": {"agent": "a", "sessionId": "a1"}}))
            .await;
        peer.send(json!({"jsonrpc": "2.0", "id": 9, "method": method::ARCHIVE,
            "params": {"sessionId": "a1"}}))
            .await;
        assert_eq!(peer.next().await["id"], 9, "{slow}");

        peer.send(
            json!({"jsonrpc": "2.0", "method": "$/cancel_request", "params": {"requestId": 8}}),
        )
        .await;
        let answered = peer.next().await;
        assert_eq!(
            (&answered["id"], &answered["error"]["code"]),
            (&json!(8), &json!(-32800)),
            "{slow}: {answered}"
        );
    }
}

#[tokio::test]
async fn cancelling_a_login_drops_it_and_answers_request_cancelled() {
    let (mut peer, mut login, _logins) = logging_in(true).await;

    peer.send(json!({"jsonrpc": "2.0", "method": "$/cancel_request", "params": {"requestId": 7}}))
        .await;

    let answered = peer.next().await;
    assert_eq!(
        (&answered["id"], &answered["error"]["code"]),
        (&json!(7), &json!(-32800)),
        "{answered}"
    );
    login.answer.closed().await;
}

#[tokio::test]
async fn a_login_under_an_id_used_before_can_still_be_cancelled() {
    let (mut peer, first, mut logins) = logging_in(true).await;
    first.answer.send(Ok(json!({}))).expect("still asked");
    assert_eq!(peer.next().await["result"], json!({}));

    peer.send(login_frame(7)).await;
    let mut second = asked_for(&mut logins).await;
    peer.send(json!({"jsonrpc": "2.0", "method": "$/cancel_request", "params": {"requestId": 7}}))
        .await;

    assert_eq!(peer.next().await["error"]["code"], -32800);
    second.answer.closed().await;
}

#[tokio::test]
async fn a_login_cancelled_while_held_unread_never_reaches_the_backend() {
    let (logins, mut asked) = mpsc::unbounded_channel();
    let stub = Arc::new(Stub {
        logins: Some(logins),
        delete_awaits_answer: true,
        ..Stub::default()
    });
    let (received, lines) = answering_with(Arc::clone(&stub));
    let mut peer = Peer { received, lines };
    greeted(&peer.received, &mut peer.lines, &["a1"]).await;
    peer.send(json!({"jsonrpc": "2.0", "id": 1, "method": method::DELETE,
        "params": {"sessionId": "a1"}}))
        .await;
    peer.send(login_frame(2)).await;
    peer.send(json!({"jsonrpc": "2.0", "method": "$/cancel_request", "params": {"requestId": 2}}))
        .await;

    let answered = peer.next().await;
    assert_eq!(
        (&answered["id"], &answered["error"]["code"]),
        (&json!(2), &json!(-32800)),
        "{answered}"
    );
    stub.answered.notify_one();
    assert_eq!(peer.next().await["id"], 1);
    assert!(asked.try_recv().is_err());
}

#[tokio::test]
async fn a_login_goes_with_its_connection() {
    let (peer, mut login, _logins) = logging_in(true).await;
    drop(peer.received);
    tokio::time::timeout(Duration::from_secs(5), login.answer.closed())
        .await
        .expect("the login is dropped");
}

#[tokio::test]
async fn a_page_names_the_login_that_needs_it_and_its_response_answers_it() {
    let (mut peer, login, _logins) = logging_in(true).await;

    let opened = page(&login).expect("the client opens pages");

    let asked = peer.next().await;
    let id = json!(opened.elicitation_id());
    assert_eq!(asked["method"], "elicitation/create");
    assert_eq!(asked["params"]["requestId"], 7);
    assert_eq!(asked["params"]["url"], "https://example.com/authorize");
    assert_eq!(asked["params"]["elicitationId"], id);

    peer.send(json!({"jsonrpc": "2.0", "id": asked["id"], "result": {"action": "accept"}}))
        .await;
    let completed = opened.elicitation_id().clone();
    let answer = opened.answered().await.expect("answered");
    assert_eq!(json!(answer)["action"], "accept");

    login.asks.complete(&completed);
    login.asks.complete(&completed);
    login.answer.send(Ok(json!({}))).expect("still asked");
    let told = peer.next().await;
    assert_eq!(told["method"], "elicitation/complete");
    assert_eq!(told["params"], json!({"elicitationId": id}));
    assert_eq!(peer.next().await["id"], 7, "completed once");
}

#[tokio::test]
async fn a_response_that_is_no_answer_to_a_page_reads_as_none() {
    let (mut peer, login, _logins) = logging_in(true).await;
    for payload in [
        json!({"error": {"code": -32603, "message": "no browser"}}),
        json!({"result": {"action": "accept", "content": {"a": "b"}}}),
        json!({"result": 3}),
    ] {
        let opened = page(&login).expect("the client opens pages");
        let mut response = payload.clone();
        response["jsonrpc"] = json!("2.0");
        response["id"] = peer.next().await["id"].clone();
        peer.send(response).await;
        assert_eq!(opened.answered().await, None, "{payload}");
    }
}

#[tokio::test]
async fn a_login_that_ends_withdraws_its_open_page_and_asks_no_more() {
    let (mut peer, login, _logins) = logging_in(true).await;
    let opened = page(&login).expect("the client opens pages");
    let asked = peer.next().await;
    let asks = login.asks.clone();

    login.answer.send(Ok(json!({}))).expect("still asked");

    let withdrawn = peer.next().await;
    assert_eq!(withdrawn["method"], "$/cancel_request");
    assert_eq!(withdrawn["params"]["requestId"], asked["id"]);
    assert_eq!(peer.next().await["id"], 7);
    assert_eq!(opened.answered().await, None);
    assert!(asks.open_page(String::new(), String::new(), None).is_none());
}

#[tokio::test]
async fn a_client_that_opens_no_pages_is_asked_none() {
    let (mut peer, login, _logins) = logging_in(false).await;
    assert!(page(&login).is_none());
    assert_eq!(quiet_frames(&mut peer.lines).await, Vec::<Value>::new());
}

#[tokio::test]
async fn a_page_taken_back_is_withdrawn_while_the_login_goes_on() {
    let (mut peer, login, _logins) = logging_in(true).await;
    let opened = page(&login).expect("the client opens pages");
    let asked = peer.next().await;

    login.asks.withdraw(opened.elicitation_id());
    login.asks.complete(opened.elicitation_id());
    login.answer.send(Ok(json!({}))).expect("still asked");

    let withdrawn = peer.next().await;
    assert_eq!(withdrawn["method"], "$/cancel_request");
    assert_eq!(withdrawn["params"]["requestId"], asked["id"]);
    assert_eq!(peer.next().await["id"], 7);
}
