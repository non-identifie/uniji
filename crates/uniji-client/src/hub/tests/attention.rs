//! What the daemon keeps of a relayed session's request, on the rows clients read.

use uniji_protocol::session::{AttentionRequest, DismissAttentionRequest, SessionId};

use super::*;

const REASON: &str = "Pull request ready to merge";

/// The requests a test opens, by server and session.
#[derive(Default)]
pub(super) struct Kept {
    open: Mutex<HashMap<(BackendId, SessionId), String>>,
    told: Mutex<Vec<mpsc::UnboundedSender<(BackendId, SessionId)>>>,
    unsaved: bool,
}

impl Kept {
    fn set(&self, server: &str, session: &str, reason: Option<&str>) {
        let at = (BackendId::from(server), session.to_string());
        match reason {
            Some(reason) => self
                .open
                .lock()
                .unwrap()
                .insert(at.clone(), reason.to_string()),
            None => self.open.lock().unwrap().remove(&at),
        };
        for told in self.told.lock().unwrap().iter() {
            let _ = told.send(at.clone());
        }
    }
}

impl Attentions for Kept {
    fn on_row(&self, server: &BackendId, session: &str) -> Option<RowAttention> {
        let at = (server.clone(), session.to_string());
        let reason = self.open.lock().unwrap().get(&at)?.clone();
        let request = AttentionRequest {
            details: Some("Checks are green".to_string()),
        };
        Some(RowAttention { reason, request })
    }

    fn dismiss(
        &self,
        server: &BackendId,
        request: &DismissAttentionRequest,
    ) -> Result<(), RpcError> {
        if self.unsaved {
            return Err(RpcError::internal_error("not saved"));
        }
        let open = self.on_row(server, &request.session_id);
        if open.is_some_and(|open| open.reason == request.reason) {
            self.set(&server.0, &request.session_id, None);
        }
        Ok(())
    }

    fn changes(&self) -> mpsc::UnboundedReceiver<(BackendId, SessionId)> {
        let (told, changes) = mpsc::unbounded_channel();
        self.told.lock().unwrap().push(told);
        changes
    }
}

/// A client of a daemon keeping `kept` and relaying `name`, which lists `sessions`.
async fn client_of(
    kept: &Arc<Kept>,
    name: &'static str,
    sessions: &'static [&'static str],
) -> Hubbed {
    let log = Received::default();
    let received = HashMap::from([(name, log.clone())]);
    let connectors = Connectors::new().with(MEMORY, move |_: Declared| {
        let link: Box<dyn Link> = Box::new(server(name, sessions, log.clone()));
        async move { Ok(link) }
    });
    let declared = vec![Declared {
        id: BackendId::from(name),
        backend: serde_json::from_value(json!({"kind": "memory", "address": name})).unwrap(),
        credential: Credential::default(),
    }];
    let relays = Relays::new(Arc::new(connectors), declared).redialling_after(NOT_REDIALLED);
    let core = Box::new(server(CORE, &["own"], Received::default()));
    Hubbed::marked(core, relays, received, Arc::clone(kept))
        .greeted()
        .await
}

async fn subscribe(hub: &mut Hubbed) {
    call(hub, 1, method::SUBSCRIBE, json!({"topic": "sessions"})).await;
}

fn needs_user(row: &Value) -> Value {
    row["_meta"]["sh.uniji/session"]["needsUser"].clone()
}

async fn listed_needs_user(hub: &mut Hubbed, session: &str) -> Value {
    let listed = listed(hub).await;
    let rows = listed["result"]["sessions"].as_array().unwrap();
    needs_user(rows.iter().find(|row| row["sessionId"] == session).unwrap())
}

async fn changed(hub: &mut Hubbed) -> Value {
    loop {
        let frame = hub.next().await;
        if frame["method"] == notification::SESSION_CHANGED {
            return frame["params"].clone();
        }
    }
}

async fn dismiss(hub: &mut Hubbed, session: &str, reason: &str) -> Value {
    let asked = json!({"sessionId": session, "reason": reason});
    call(hub, 2, method::DISMISS_ATTENTION, asked).await.0
}

#[tokio::test]
async fn a_mark_reaches_two_clients_in_a_change_and_a_fresh_list() {
    let kept = Arc::new(Kept::default());
    let mut first = client_of(&kept, "beta", &["b"]).await;
    let mut second = client_of(&kept, "beta", &["b"]).await;
    for client in [&mut first, &mut second] {
        subscribe(client).await;
        assert_eq!(listed_needs_user(client, "b").await, Value::Null);
    }

    kept.set("beta", "b", Some(REASON));

    for client in [&mut first, &mut second] {
        let told = changed(client).await;
        let row = &told["session"];
        assert_eq!(needs_user(row), REASON);
        let meta = &row["_meta"]["sh.uniji/session"];
        assert_eq!(meta["attention"], json!({"details": "Checks are green"}));
        assert_eq!(meta["agent"], "beta/claude");
        assert_eq!(told["_meta"]["sh.uniji/seq"]["topic"], "sessions");
        assert_eq!(listed_needs_user(client, "b").await, REASON);
    }

    kept.set("beta", "b", None);
    assert_eq!(
        needs_user(&changed(&mut first).await["session"]),
        Value::Null
    );
}

#[tokio::test]
async fn a_mark_stays_on_a_row_its_server_changes() {
    let kept = Arc::new(Kept::default());
    let mut hub = client_of(&kept, "beta", &["b"]).await;
    subscribe(&mut hub).await;
    listed(&mut hub).await;
    kept.set("beta", "b", Some(REASON));
    changed(&mut hub).await;

    let renamed = json!({"sessionId": "b", "title": "renamed"});
    hub.send(&json!({"jsonrpc": "2.0", "id": 3, "method": method::SET_TITLE, "params": renamed}))
        .await;

    let row = changed(&mut hub).await["session"].clone();
    assert_eq!(
        (&row["title"], needs_user(&row)),
        (&json!("renamed"), json!(REASON))
    );
}

#[tokio::test]
async fn a_mark_is_on_the_session_of_its_own_server_alone() {
    let kept = Arc::new(Kept::default());
    kept.set("gamma", "b", Some(REASON));
    kept.set("beta", "own", Some(REASON));
    let mut hub = client_of(&kept, "beta", &["b"]).await;

    assert_eq!(listed_needs_user(&mut hub, "b").await, Value::Null);
    assert_eq!(listed_needs_user(&mut hub, "own").await, Value::Null);
}

#[tokio::test]
async fn a_client_not_subscribed_to_the_sessions_hears_no_mark() {
    let kept = Arc::new(Kept::default());
    let mut hub = client_of(&kept, "beta", &["b"]).await;
    listed(&mut hub).await;

    kept.set("beta", "b", Some(REASON));

    let heard = tokio::time::timeout(Duration::from_millis(200), hub.next()).await;
    assert!(heard.is_err(), "{heard:?}");
}

#[tokio::test]
async fn a_servers_own_request_is_kept_over_the_daemons() {
    let kept = Arc::new(Kept::default());
    kept.set("beta", AWAITING, Some(REASON));
    let mut hub = client_of(&kept, "beta", &[AWAITING]).await;

    assert_eq!(
        listed_needs_user(&mut hub, AWAITING).await,
        "The server asks"
    );
}

#[tokio::test]
async fn a_dismissal_clears_the_daemons_request_and_never_reaches_a_server_that_serves_none() {
    let kept = Arc::new(Kept::default());
    kept.set("beta", "b", Some(REASON));
    let mut hub = client_of(&kept, "beta", &["b"]).await;
    listed(&mut hub).await;

    let other = dismiss(&mut hub, "b", "Another reason").await;
    assert_eq!(other["result"], json!({}), "{other}");
    assert_eq!(listed_needs_user(&mut hub, "b").await, REASON);

    let answered = dismiss(&mut hub, "b", REASON).await;
    assert_eq!(answered["result"], json!({}), "{answered}");
    assert_eq!(listed_needs_user(&mut hub, "b").await, Value::Null);
    assert_eq!(sent_to(&hub.received["beta"], method::DISMISS_ATTENTION), 0);
}

#[tokio::test]
async fn a_dismissal_reaches_the_server_that_raised_the_request_itself() {
    let kept = Arc::new(Kept::default());
    kept.set(DISMISSES, AWAITING, Some(REASON));
    kept.set(DISMISSES, "b", Some(REASON));
    let mut hub = client_of(&kept, DISMISSES, &[AWAITING, "b"]).await;
    listed(&mut hub).await;

    dismiss(&mut hub, AWAITING, "The server asks").await;
    assert_eq!(
        sent_to(&hub.received[DISMISSES], method::DISMISS_ATTENTION),
        1
    );

    dismiss(&mut hub, "b", REASON).await;
    assert_eq!(listed_needs_user(&mut hub, "b").await, Value::Null);
    assert_eq!(
        sent_to(&hub.received[DISMISSES], method::DISMISS_ATTENTION),
        1
    );
}

#[tokio::test]
async fn a_dismissal_the_daemon_cannot_save_or_read_is_refused() {
    let kept = Arc::new(Kept {
        unsaved: true,
        ..Kept::default()
    });
    let mut hub = client_of(&kept, "beta", &["b"]).await;
    listed(&mut hub).await;

    let unsaved = dismiss(&mut hub, "b", REASON).await;
    assert_eq!(unsaved["error"]["code"], error_code::INTERNAL_ERROR);
    let nameless = json!({"sessionId": "b"});
    let (refused, _) = call(&mut hub, 3, method::DISMISS_ATTENTION, nameless).await;
    assert_eq!(refused["error"]["code"], error_code::INVALID_PARAMS);
}

#[test]
fn a_dismissal_is_declared_whatever_the_server_said_of_its_sessions() {
    for (said, kept) in [
        (json!({}), json!({})),
        (json!({"session": null}), json!({})),
        (json!({"session": {"fork": {}}}), json!({"fork": {}})),
    ] {
        let mut capabilities = said;
        super::super::attention::declare_dismissal(&mut capabilities);
        let mut expected = kept;
        expected["_meta"] = json!({"sh.uniji/attention": {}});
        assert_eq!(capabilities, json!({"session": expected}));
    }
}
