use std::future::{Future, ready};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::AsyncReadExt as _;

use uniji_protocol::directory::ListDirectoryRequest;
use uniji_protocol::elicitation::RespondElicitationRequest;
use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
use uniji_protocol::initialize::{AccountsCapability, InitializeRequest, UpstreamCapability};
use uniji_protocol::permission::RespondPermissionRequest;
use uniji_protocol::prompt::{CancelSessionNotification, PromptDelivery};
use uniji_protocol::session::{
    DeleteSessionRequest, ForkCapability, ForkHistory, ForkSessionRequest, ListSessionsRequest,
    MarkReadRequest, NewSessionRequest, OpenSessionRequest, PageRequest, RewindMode, RewindRequest,
    SetSessionTitleRequest,
};
use uniji_protocol::session_options::{SessionOptionsRequest, SetSessionConfigOptionRequest};

use super::*;
use crate::accounts;
use crate::backend::{Emitted, History, Replayed, Withdraw};
use crate::devices::DeviceId;
use crate::submissions::Submissions;

const QUIET: Duration = Duration::from_millis(200);

fn on_no_topic() -> Event {
    Event::Extension(uniji_protocol::event::ExtensionEvent {
        method: "server/on_no_topic",
        session_id: None,
        params: json!({}),
    })
}

/// A Uniji client's delivery, with `a1` active on it.
fn following_a1() -> Delivery {
    let mut delivery = Delivery::promoted(true);
    delivery.answered(&SetUpVerb::Resumed("a1".into()), Some(&json!({})));
    delivery
}

fn entry(id: u64) -> Event {
    Event::TranscriptEntry(uniji_protocol::entry::TranscriptEntryNotification {
        session_id: "a1".into(),
        entry: serde_json::from_value(json!({
            "id": id, "turn": 0, "recordedAt": 1,
            "body": {"sessionUpdate": "agent_message", "messageId": format!("m{id}"), "content": []},
        }))
        .expect("an entry"),
    })
}

/// Replays entry 1 of `a1`, numbered through 1, and grants `fork`.
/// A prompt holds `lock` until `gate` opens; a cancel takes `lock`. A steer is
/// accepted at once and delivered when `delivered` opens. A config set waits on
/// `config_held`, and a prompt records the values its session's turn runs under.
#[derive(Default)]
struct Stub {
    rewinds: std::sync::Mutex<Vec<RewindRequest>>,
    /// Sent in a replay, after its entry.
    replays_cursor: Option<uniji_protocol::session::CursorUpdate>,
    config_held: tokio::sync::Notify,
    config: std::sync::Mutex<HashMap<String, Value>>,
    turned_under: std::sync::Mutex<Vec<Option<Value>>>,
    fork: Option<ForkCapability>,
    forked: AtomicUsize,
    fork_lookups: AtomicUsize,
    /// The last live event a resume's state reflects.
    state_through: u64,
    lock: tokio::sync::Mutex<()>,
    gate: tokio::sync::Notify,
    delivered: tokio::sync::Notify,
    cancelled: AtomicUsize,
    archived: AtomicUsize,
    resumed: AtomicUsize,
    created: AtomicUsize,
    system_prompt: Option<uniji_protocol::session::SessionSystemPromptCapabilities>,
    live: Option<broadcast::Sender<Numbered>>,
    /// The feed a stub with no `live` greets with, held open so its forwarder stays up.
    quiet: std::sync::OnceLock<broadcast::Sender<Numbered>>,
    snapshot: Snapshotting,
    permission_answered: std::sync::atomic::AtomicBool,
    /// Opened when a permission is answered; a delete waits on it when `delete_awaits_answer`.
    answered: tokio::sync::Notify,
    delete_awaits_answer: bool,
    logins: Option<mpsc::UnboundedSender<login::Login>>,
    submissions: Submitted,
    script: Option<Script>,
    usage: Option<std::sync::Mutex<accounts::Accounts>>,
    refuse_connect: Option<RpcError>,
    write_within: Option<Duration>,
    refuses: Vec<&'static str>,
    presences: AtomicUsize,
    notices: std::sync::Mutex<Option<mpsc::UnboundedReceiver<Notice>>>,
    after_replies: AtomicUsize,
    stop: tokio::sync::Notify,
    topics: Vec<Topic>,
    accounts_role: Option<AccountsCapability>,
    connected_with: std::sync::Mutex<Option<(Option<DeviceId>, String)>>,
    roots: HashMap<String, String>,
    options_through: Option<u64>,
    reconnected_as: std::sync::Mutex<Vec<String>>,
    refuse_reconnect: Option<RpcError>,
    /// The state a replay from the start reflects, when less than its transcript.
    history_state_through: Option<u64>,
    published_as_its_seq_is_read: Option<Numbered>,
}

/// Queues every prompt, records it, and answers it the next reply sent.
struct Script {
    asked: mpsc::UnboundedSender<PromptRequest>,
    answers: tokio::sync::Mutex<mpsc::UnboundedReceiver<Reply>>,
}

impl Script {
    async fn prompt(&self, prompt: PromptRequest, mut withdrawal: Withdrawal) -> Reply {
        let _ = self.asked.send(prompt);
        if let Some(queued) = withdrawal.queued() {
            let _ = queued.send(());
        }
        let mut answers = self.answers.lock().await;
        tokio::select! {
            Some(reply) = answers.recv() => reply,
            () = withdrawal.requested() => Err(RpcError::request_cancelled("withdrawn")),
        }
    }
}

struct Submitted(Submissions<Withdraw>);

impl Default for Submitted {
    fn default() -> Self {
        Self(Submissions::remembering())
    }
}

/// Each snapshot is fetched, then read under its hold, then answered, a step at a time.
#[derive(Default)]
struct Snapshotting {
    asked: tokio::sync::Notify,
    fetched: tokio::sync::Notify,
    held: tokio::sync::Notify,
    answered: tokio::sync::Notify,
}

impl Snapshotting {
    async fn read(&self, hold: &SnapshotHold) -> Reply {
        self.asked.notify_one();
        self.fetched.notified().await;
        hold.begin();
        self.held.notify_one();
        self.answered.notified().await;
        Ok(json!({"seq": 1}))
    }
}

macro_rules! unserved {
    ($($verb:ident($params:ty)),* $(,)?) => {$(
        fn $verb(&self, _: $params) -> impl Future<Output = Reply> + Send {
            ready(Err(RpcError::method_not_found(stringify!($verb))))
        }
    )*};
}

impl Backend for Stub {
    const NAME: &str = "Stub";
    const KIND: &str = "stub";

    type Client = ();

    fn implementation(&self) -> Implementation {
        Implementation::new("stub", "0.0.0")
    }

    fn capabilities(&self) -> AgentCapabilities {
        AgentCapabilities::new().session(
            uniji_protocol::initialize::SessionCapabilities::new()
                .system_prompt(self.system_prompt.clone()),
        )
    }
    fn adapters(&self) -> impl Future<Output = Vec<AdvertisedAgent>> + Send {
        ready(vec![AdvertisedAgent::new("stub", "stub")])
    }
    fn advertises_accounts(&self) -> bool {
        self.usage.is_some()
    }
    fn accounts(
        &self,
        hold: &SnapshotHold,
    ) -> impl Future<Output = uniji_protocol::account::AccountListResponse> + Send {
        let usage = self.usage.as_ref().expect("advertised");
        let accounts = usage.lock().expect("unpoisoned");
        hold.begin();
        ready(accounts.list())
    }
    fn default_cwd(&self) -> Option<String> {
        None
    }
    fn upstream(&self) -> Option<UpstreamCapability> {
        None
    }
    fn connected(
        &self,
        origin: &Origin,
        initialize: &InitializeRequest,
    ) -> Result<Self::Client, RpcError> {
        if let Some(refusal) = &self.refuse_connect {
            return Err(refusal.clone());
        }
        let name = initialize.info.name.clone();
        *self.connected_with.lock().expect("unpoisoned") = Some((origin.device.clone(), name));
        Ok(())
    }
    fn reconnected(&self, (): &mut (), initialize: &InitializeRequest) -> Result<(), RpcError> {
        if let Some(refusal) = &self.refuse_reconnect {
            return Err(refusal.clone());
        }
        let name = initialize.info.name.clone();
        self.reconnected_as.lock().expect("unpoisoned").push(name);
        Ok(())
    }
    fn presence(
        &self,
        (): &(),
        _: uniji_protocol::push::ClientPresenceNotification,
    ) -> impl Future<Output = ()> + Send {
        self.presences.fetch_add(1, Ordering::SeqCst);
        ready(())
    }
    fn notices(&self, (): &()) -> Option<mpsc::UnboundedReceiver<Notice>> {
        self.notices.lock().expect("unpoisoned").take()
    }
    fn after_reply(
        &self,
        (): &(),
        method: &str,
        _: bool,
    ) -> Option<impl Future<Output = ()> + Send> {
        (method == "test/after").then_some(async {
            self.after_replies.fetch_add(1, Ordering::SeqCst);
        })
    }
    fn stopping(&self) -> impl Future<Output = ()> + Send {
        self.stop.notified()
    }
    fn topics(&self) -> Vec<Topic> {
        self.topics.clone()
    }
    fn root_of(&self, session_id: &str) -> Option<String> {
        self.roots.get(session_id).cloned()
    }
    fn options_through(&self, _: &str) -> Option<u64> {
        self.options_through
    }
    fn topic_seq(&self, topic: &Topic) -> Option<Seq> {
        if let (Some(live), Some(published)) = (&self.live, &self.published_as_its_seq_is_read) {
            let (live, published) = (live.clone(), published.clone());
            let _ = std::thread::spawn(move || live.send(published).is_ok()).join();
            std::thread::sleep(Duration::from_millis(50));
        }
        self.topics.contains(topic).then_some(5)
    }
    fn accounts_capability(&self) -> AccountsCapability {
        self.accounts_role.clone().unwrap_or_default()
    }
    fn admit(&self, (): &(), method: &str, _: &Value) -> Result<(), RpcError> {
        if self.refuses.contains(&method) {
            return Err(RpcError::method_not_found(method));
        }
        Ok(())
    }
    fn write_within(&self, (): &()) -> Option<Duration> {
        self.write_within
    }
    fn greet(&self) -> impl Future<Output = LiveEvents> + Send {
        let live = self
            .live
            .as_ref()
            .unwrap_or_else(|| self.quiet.get_or_init(|| broadcast::channel(1).0));
        ready(live.subscribe().into())
    }
    fn seed_known(&self, _: &str) -> impl Future<Output = Result<(), RpcError>> + Send {
        ready(Ok(()))
    }
    fn replay(&self, _: &str) -> impl Future<Output = Result<Replayed, RpcError>> + Send {
        ready(Ok(Replayed {
            events: std::iter::once(entry(1))
                .chain(self.replays_cursor.clone().map(|cursor| {
                    Event::CursorUpdate(uniji_protocol::session::CursorUpdateNotification {
                        session_id: "a1".into(),
                        cursor,
                    })
                }))
                .collect(),
            state_through: self.history_state_through.unwrap_or(1),
            transcript_through: 1,
        }))
    }
    fn current_state(
        &self,
        session_id: &str,
    ) -> impl Future<Output = Result<History, RpcError>> + Send {
        ready(match session_id {
            "a1" | "a2" => {
                let row: uniji_protocol::session::SessionInfo = serde_json::from_value(json!({
                    "sessionId": session_id, "title": "t",
                    "_meta": {"sh.uniji/session": {
                        "agent": "a", "capabilities": {}, "promptCapabilities": {},
                        "createdAt": 1, "state": "running",
                        "usage": {"used": 5, "size": 10, "measuredAt": 1},
                    }},
                }))
                .expect("a row");
                Ok((
                    crate::replay::current(&session_id.to_string(), &row),
                    self.state_through,
                ))
            }
            unlisted => Err(RpcError::unknown_session(unlisted)),
        })
    }
    fn known_session(&self, session_id: &str) -> impl Future<Output = Result<(), RpcError>> + Send {
        ready(match session_id {
            "a1" | "a2" => Ok(()),
            unlisted => Err(RpcError::unknown_session(unlisted)),
        })
    }
    unserved! {
        list_sessions(ListSessionsRequest),
        upload(UploadFileRequest),
        fetch(FetchFileRequest),
        rename(SetSessionTitleRequest),
        respond_elicitation(RespondElicitationRequest),
        session_options(SessionOptionsRequest),
        list_directory(ListDirectoryRequest),
        mark_read(MarkReadRequest),
    }
    fn rewind(&self, params: RewindRequest) -> impl Future<Output = Reply> {
        self.rewinds.lock().expect("held").push(params);
        ready(Ok(json!({})))
    }
    async fn auth_login(
        &self,
        _: uniji_protocol::auth::AgentLoginRequest,
        asks: RequestAsks,
    ) -> Reply {
        match &self.logins {
            Some(logins) => login::scripted(logins, asks).await,
            None => Err(RpcError::method_not_found(method::AUTH_LOGIN)),
        }
    }
    async fn auth_status(&self, _: uniji_protocol::auth::AgentAuthStatusRequest) -> Reply {
        match &self.logins {
            Some(_) => std::future::pending().await,
            None => Err(RpcError::method_not_found(method::AUTH_STATUS)),
        }
    }
    async fn auth_logout(&self, _: uniji_protocol::auth::AgentLogoutRequest) -> Reply {
        match &self.logins {
            Some(_) => std::future::pending().await,
            None => Err(RpcError::method_not_found(method::AUTH_LOGOUT)),
        }
    }
    async fn diff(&self, _: uniji_protocol::session::SessionDiffRequest) -> Reply {
        match &self.logins {
            Some(_) => std::future::pending().await,
            None => Err(RpcError::method_not_found(method::DIFF)),
        }
    }
    async fn references(&self, _: uniji_protocol::session::SessionReferencesRequest) -> Reply {
        match &self.logins {
            Some(_) => std::future::pending().await,
            None => Err(RpcError::method_not_found(method::REFERENCES)),
        }
    }
    async fn delete(&self, _: DeleteSessionRequest) -> Reply {
        if self.delete_awaits_answer {
            self.answered.notified().await;
        }
        Ok(json!({}))
    }
    fn respond_permission(
        &self,
        params: RespondPermissionRequest,
    ) -> impl Future<Output = Reply> + Send {
        self.answered.notify_one();
        if self.permission_answered.swap(true, Ordering::SeqCst) {
            return ready(Err(RpcError::unknown_permission(
                &params.permission_id,
                Some(&params.outcome),
            )));
        }
        let resolved =
            Event::PermissionResolved(uniji_protocol::permission::PermissionResolvedNotification {
                session_id: "a1".into(),
                permission_id: params.permission_id,
                outcome: params.outcome,
            });
        for (number, emitted) in [(1, (resolved, None)), (2, (entry(2), Some(2)))] {
            if let Some(live) = &self.live {
                publish(live, number, emitted);
            }
        }
        ready(Ok(json!({})))
    }
    async fn open_session(&self, _: OpenSessionRequest, hold: &SnapshotHold) -> Reply {
        self.snapshot.read(hold).await
    }
    fn pending_questions(&self, _: &str) -> impl Future<Output = questions::Pending> {
        ready(questions::Pending::default())
    }
    async fn page(&self, _: PageRequest, hold: &SnapshotHold) -> Reply {
        self.snapshot.read(hold).await
    }
    fn submissions(&self) -> &Submissions<Withdraw> {
        &self.submissions.0
    }
    async fn prompt(
        &self,
        prompt: PromptRequest,
        delivery: Option<PromptDelivery>,
        mut withdrawal: Withdrawal,
    ) -> Reply {
        if let Some(script) = &self.script {
            return script.prompt(prompt, withdrawal).await;
        }
        if delivery == Some(PromptDelivery::Steer) {
            if let Some(accepted) = withdrawal.queued() {
                let _ = accepted.send(());
            }
            self.delivered.notified().await;
            return Ok(json!({"messageId": "m2"}));
        }
        let under = self
            .config
            .lock()
            .expect("unpoisoned")
            .get(&*prompt.session_id.0)
            .cloned();
        self.turned_under.lock().expect("unpoisoned").push(under);
        let _held = self.lock.lock().await;
        self.gate.notified().await;
        Ok(json!({"messageId": "m1"}))
    }
    async fn set_config_option(&self, request: SetSessionConfigOptionRequest) -> Reply {
        self.config_held.notified().await;
        let value = serde_json::to_value(&request).expect("serialises")["value"].clone();
        let session = request.session_id.0.to_string();
        self.config
            .lock()
            .expect("unpoisoned")
            .insert(session, value);
        Ok(json!({"configOptions": []}))
    }
    async fn cancel(&self, params: CancelSessionNotification) -> Reply {
        let _held = self.lock.lock().await;
        self.cancelled.fetch_add(1, Ordering::SeqCst);
        match &*params.session_id.0 {
            "nope" => return Err(RpcError::unknown_session("nope")),
            "idle" => return Err(RpcError::no_turn_running("idle")),
            "down" => return Err(RpcError::unreachable("the agent is down")),
            _ => {}
        }
        Ok(json!({}))
    }
    fn archive(
        &self,
        _: uniji_protocol::session::ArchiveSessionRequest,
    ) -> impl Future<Output = Reply> + Send {
        self.archived.fetch_add(1, Ordering::SeqCst);
        ready(Ok(json!({})))
    }
    fn unarchive(
        &self,
        _: uniji_protocol::session::UnarchiveSessionRequest,
    ) -> impl Future<Output = Reply> + Send {
        ready(Ok(json!({})))
    }
    fn new_session(&self, _: NewSessionRequest) -> impl Future<Output = Reply> + Send {
        self.created.fetch_add(1, Ordering::SeqCst);
        ready(Ok(json!({"sessionId": "a3"})))
    }
    fn resume(&self, _: ResumeSessionRequest) -> impl Future<Output = Reply> + Send {
        self.resumed.fetch_add(1, Ordering::SeqCst);
        ready(Ok(json!({"configOptions": []})))
    }
    fn fork_capability(
        &self,
        _: &str,
    ) -> impl Future<Output = Result<Option<ForkCapability>, RpcError>> + Send {
        self.fork_lookups.fetch_add(1, Ordering::SeqCst);
        ready(Ok(self.fork.clone()))
    }
    fn fork(&self, _: ForkSessionRequest) -> impl Future<Output = Reply> + Send {
        self.forked.fetch_add(1, Ordering::SeqCst);
        ready(Ok(json!({"sessionId": "a2"})))
    }
}

fn granting(history: &[ForkHistory]) -> Stub {
    Stub {
        fork: Some(ForkCapability::carrying(history.to_vec())),
        ..Stub::default()
    }
}

async fn fork(stub: &Stub, params: Value) -> Reply {
    dispatch(stub, &(), method::FORK, params).await
}

fn refused_as_unsupported(reply: &Reply) -> bool {
    reply
        .as_ref()
        .is_err_and(uniji_protocol::RpcError::is_fork_unsupported)
}

#[tokio::test]
async fn a_list_whose_archived_filter_is_not_one_of_acps_three_answers_invalid_params() {
    let params = json!({"archived": "active"});
    let refused = dispatch(&Stub::default(), &(), method::LIST_SESSIONS, params)
        .await
        .expect_err("refused");
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
}

#[tokio::test]
async fn a_list_cursor_is_invalid_params_through_a_translator() {
    for cursor in [json!("c"), json!(1), json!("")] {
        let params = json!({"cursor": cursor});
        let refused = dispatch(&Stub::default(), &(), method::LIST_SESSIONS, params)
            .await
            .expect_err("refused");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS,
            "{cursor}"
        );
    }
}

#[tokio::test]
async fn a_cancel_sent_as_a_request_is_an_unknown_method() {
    let stub = Stub::default();
    let refused = dispatch(
        &stub,
        &(),
        uniji_protocol::notification::CANCEL,
        json!({"sessionId": "a1"}),
    )
    .await
    .expect_err("ACP's cancel is a notification");
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::METHOD_NOT_FOUND
    );
    assert_eq!(stub.cancelled.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn an_undeclared_upload_is_an_unknown_method_whatever_session_it_names() {
    let params = json!({
        "sessionId": "nope", "name": "a.png", "mimeType": "image/png", "data": "iVBORw==",
    });
    let refused = dispatch(&Stub::default(), &(), method::FILE_UPLOAD, params)
        .await
        .expect_err("not served");
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::METHOD_NOT_FOUND
    );
}

#[tokio::test]
async fn an_unserved_cancel_looks_at_the_session_first() {
    for (verb, mut params) in [
        (method::TOOL_CALL_CANCEL, json!({"toolCallId": "call"})),
        (method::TERMINAL_CANCEL, json!({"terminalId": "term"})),
    ] {
        params["sessionId"] = json!("nope");
        let unlisted = dispatch(&Stub::default(), &(), verb, params.clone()).await;
        assert_eq!(unlisted, Err(RpcError::unknown_session("nope")), "{verb}");

        params["sessionId"] = json!("a1");
        let listed = dispatch(&Stub::default(), &(), verb, params)
            .await
            .expect_err(verb);
        assert_eq!(
            listed.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS,
            "{verb}"
        );
    }
}

#[tokio::test]
async fn a_backend_without_push_declares_none_and_refuses_its_verbs() {
    let initialize = serde_json::to_value(InitializeRequest::uniji_client(Implementation::new(
        "uniji-test",
        "0.0.0",
    )))
    .expect("serialises");
    let greeting = handshake(&Stub::default(), &Origin::default(), initialize)
        .await
        .expect("greets");
    let declared = &greeting["capabilities"]["_meta"];
    assert!(declared.get(key::PUSH).is_none());
    let params = json!({"pushUrl": "https://push.example", "sendToken": "t", "events": []});
    let refused = dispatch(&Stub::default(), &(), method::PUSH_REGISTER, params)
        .await
        .expect_err("refused");
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::METHOD_NOT_FOUND
    );
}

#[tokio::test]
async fn a_translator_closes_by_cancelling_and_files_only_on_archive() {
    let stub = Stub::default();
    let session = json!({"sessionId": "a1"});

    let closed = dispatch(&stub, &(), method::CLOSE, session.clone()).await;
    assert_eq!(closed.expect("closed"), json!({}));
    assert_eq!(stub.cancelled.load(Ordering::SeqCst), 1);
    assert_eq!(
        stub.archived.load(Ordering::SeqCst),
        0,
        "a close files nothing"
    );

    let archived = dispatch(&stub, &(), method::ARCHIVE, session.clone()).await;
    let unarchived = dispatch(&stub, &(), method::UNARCHIVE, session).await;
    assert_eq!(archived.expect("archived"), json!({}));
    assert_eq!(unarchived.expect("unarchived"), json!({}));
    assert_eq!(stub.archived.load(Ordering::SeqCst), 1);
    assert_eq!(
        stub.resumed.load(Ordering::SeqCst),
        0,
        "an unarchive binds nothing"
    );
}

#[tokio::test]
async fn a_fork_the_session_does_not_grant_never_reaches_the_backend() {
    let stub = Stub::default();
    let reply = fork(
        &stub,
        json!({"sessionId": "a1", "_meta": {"sh.uniji/sessionFork": {"prompt": [{"type": "text", "text": "go"}]}}}),
    )
    .await;
    assert!(refused_as_unsupported(&reply), "{reply:?}");
    assert_eq!(stub.forked.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_context_fork_without_a_prompt_never_reaches_the_backend() {
    let stub = granting(&[ForkHistory::Context]);
    let reply = fork(
        &stub,
        json!({"sessionId": "a1", "_meta": {"sh.uniji/sessionFork": {"messageId": "m1"}}}),
    )
    .await;
    assert!(refused_as_unsupported(&reply), "{reply:?}");
    assert_eq!(stub.forked.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_fork_at_a_foreign_cursor_never_reaches_the_backend() {
    let stub = granting(&[ForkHistory::Verbatim]);
    for params in [
        json!({"sessionId": "a1", "cursorId": "c"}),
        json!({"sessionId": "a1", "cursorId": 1}),
        json!({"sessionId": "a1", "cursorId": true}),
        json!({"sessionId": "a1", "cursorId": ""}),
        json!({"sessionId": "a1", "cursorId": "before:m1", "_meta": {"sh.uniji/sessionFork": {"messageId": "m1"}}}),
    ] {
        let refused = fork(&stub, params).await.expect_err("refused");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS
        );
    }
    assert_eq!(stub.forked.load(Ordering::SeqCst), 0);
    assert_eq!(stub.fork_lookups.load(Ordering::SeqCst), 0);
    for params in [
        json!({"sessionId": "a1", "cursorId": null}),
        json!({"sessionId": "a1", "cursorId": "before:m1"}),
    ] {
        let admitted = fork(&stub, params).await;
        assert_eq!(admitted.expect("forked"), json!({"sessionId": "a2"}));
    }
    assert_eq!(stub.forked.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_rewind_at_a_cursor_reaches_the_backend_as_its_prompt() {
    let stub = Stub::default();
    for params in [
        json!({"sessionId": "a1", "cursorId": "before:m1"}),
        json!({"sessionId": "a1", "cursorId": "before:m2",
               "_meta": {"sh.uniji/sessionRewind": {"mode": "both"}}}),
    ] {
        dispatch(&stub, &(), method::SESSION_REWIND, params)
            .await
            .expect("rewound");
    }
    for params in [
        json!({"sessionId": "a1", "cursorId": "after:m1"}),
        json!({"sessionId": "a1", "cursorId": "nope"}),
        json!({"sessionId": "a1"}),
        json!({"sessionId": "a1", "cursorId": "before:m1",
               "_meta": {"sh.uniji/sessionRewind": {"mode": 3}}}),
    ] {
        let refused = dispatch(&stub, &(), method::SESSION_REWIND, params)
            .await
            .expect_err("refused");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS
        );
    }
    let asked = |message_id: &str, mode| RewindRequest {
        session_id: "a1".to_string(),
        message_id: message_id.to_string(),
        mode,
    };
    assert_eq!(
        *stub.rewinds.lock().expect("held"),
        [
            asked("m1", RewindMode::Conversation),
            asked("m2", RewindMode::Both)
        ]
    );
}

#[tokio::test]
async fn a_granted_fork_reaches_the_backend_once() {
    let stub = granting(&[ForkHistory::Context]);
    let reply = fork(
        &stub,
        json!({"sessionId": "a1", "_meta": {"sh.uniji/sessionFork": {"prompt": [{"type": "text", "text": "go"}]}}}),
    )
    .await;
    assert_eq!(reply.expect("forked"), json!({"sessionId": "a2"}));
    assert_eq!(stub.forked.load(Ordering::SeqCst), 1);
}

fn calls(stub: &Stub) -> usize {
    [&stub.created, &stub.forked, &stub.resumed]
        .iter()
        .map(|count| count.load(Ordering::SeqCst))
        .sum()
}

fn with_system_prompt(prompt: &Value) -> [(&'static str, Value); 3] {
    [
        (method::NEW_SESSION, json!({"systemPrompt": prompt})),
        (
            method::FORK,
            json!({"sessionId": "a1", "systemPrompt": prompt}),
        ),
        (
            method::RESUME,
            json!({"sessionId": "a1", "systemPrompt": prompt}),
        ),
    ]
}

#[tokio::test]
async fn a_system_prompt_the_backend_does_not_take_never_reaches_it() {
    let text = json!([{"type": "text", "text": "be brief"}]);
    let appending = Stub {
        system_prompt: Some(uniji_protocol::session::SessionSystemPromptCapabilities::new()),
        ..granting(&[ForkHistory::Verbatim])
    };
    for (stub, prompt) in [
        (
            granting(&[ForkHistory::Verbatim]),
            json!({"mode": "append", "content": text}),
        ),
        (appending, json!({"mode": "override", "content": text})),
    ] {
        for (verb, params) in with_system_prompt(&prompt) {
            let refused = dispatch(&stub, &(), verb, params).await.expect_err(verb);
            assert_eq!(
                refused.code,
                uniji_protocol::envelope::error_code::INVALID_PARAMS,
                "{verb}"
            );
            assert_eq!(refused.reason(), Some("systemPromptUnsupported"), "{verb}");
        }
        assert_eq!(calls(&stub), 0);
    }
}

#[tokio::test]
async fn servers_and_roots_the_backend_does_not_relay_never_reach_it() {
    let stub = granting(&[ForkHistory::Verbatim]);
    let server = json!([{"type": "http", "name": "docs", "url": "https://x", "headers": []}]);
    let roots = json!(["/elsewhere"]);
    for (verb, params, reason) in [
        (
            method::NEW_SESSION,
            json!({"mcpServers": server}),
            "mcpServerUnsupported",
        ),
        (
            method::FORK,
            json!({"sessionId": "a1", "mcpServers": server}),
            "mcpServerUnsupported",
        ),
        (
            method::RESUME,
            json!({"sessionId": "a1", "mcpServers": server}),
            "mcpServerUnsupported",
        ),
        (
            method::NEW_SESSION,
            json!({"additionalDirectories": roots}),
            "additionalDirectoriesUnsupported",
        ),
        (
            method::FORK,
            json!({"sessionId": "a1", "additionalDirectories": roots}),
            "additionalDirectoriesUnsupported",
        ),
        (
            method::RESUME,
            json!({"sessionId": "a1", "additionalDirectories": roots}),
            "additionalDirectoriesUnsupported",
        ),
        (
            method::SESSION_OPTIONS,
            json!({"additionalDirectories": roots}),
            "additionalDirectoriesUnsupported",
        ),
    ] {
        let refused = dispatch(&stub, &(), verb, params).await.expect_err(verb);
        assert_eq!(refused.reason(), Some(reason), "{verb}");
    }
    assert_eq!(calls(&stub), 0);
    for (verb, params) in [
        (
            method::NEW_SESSION,
            json!({"mcpServers": [], "additionalDirectories": []}),
        ),
        (method::RESUME, json!({"sessionId": "a1", "mcpServers": []})),
    ] {
        dispatch(&stub, &(), verb, params).await.expect(verb);
    }
}

#[tokio::test]
async fn a_null_system_prompt_is_served_as_if_absent() {
    let stub = granting(&[ForkHistory::Verbatim]);
    for (verb, params) in with_system_prompt(&Value::Null) {
        dispatch(&stub, &(), verb, params).await.expect(verb);
    }
    assert_eq!(calls(&stub), 3);
}

#[tokio::test]
async fn a_cancel_notification_does_not_stall_the_request_it_waits_on() {
    let stub = Arc::new(Stub::default());
    let (received, mut lines) = answering_with(Arc::clone(&stub));
    greeted(&received, &mut lines, &["a1"]).await;
    let prompt = json!({"jsonrpc": "2.0", "id": 1, "method": "session/prompt",
            "params": {"sessionId": "a1", "prompt": []}});
    feed(&received, &prompt).await;
    while stub.lock.try_lock().is_ok() {
        tokio::task::yield_now().await;
    }
    let cancel =
        json!({"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": "a1"}});
    feed(&received, &cancel).await;
    tokio::time::sleep(QUIET).await;
    stub.gate.notify_one();

    let answered = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let Some(Outbound::Line(line)) = lines.recv().await else {
                panic!("the connection closed");
            };
            let frame: Value = serde_json::from_str(&line).expect("json");
            if frame["id"] == 1 {
                return frame;
            }
        }
    })
    .await
    .expect("the prompt is answered");
    assert_eq!(answered["result"], json!({"messageId": "m1"}));
    tokio::time::timeout(Duration::from_secs(5), async {
        while stub.cancelled.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the cancel ran");
}

#[tokio::test]
async fn a_cancel_read_while_a_request_is_answered_needs_its_session_active() {
    let stub = Arc::new(Stub::default());
    let (received, mut lines) = answering_with(Arc::clone(&stub));
    greeted(&received, &mut lines, &["a1"]).await;
    let open = json!({"jsonrpc": "2.0", "id": 1, "method": method::OPEN_SESSION,
        "params": {"sessionId": "a1"}});
    feed(&received, &open).await;
    stub.snapshot.asked.notified().await;
    for session in ["a2", "a1"] {
        let cancel = json!({"jsonrpc": "2.0", "method": "session/cancel",
            "params": {"sessionId": session}});
        feed(&received, &cancel).await;
    }
    tokio::time::sleep(QUIET).await;
    stub.snapshot.fetched.notify_one();
    stub.snapshot.held.notified().await;
    stub.snapshot.answered.notify_one();

    loop {
        if next_frame(&mut lines).await["id"] == 1 {
            break;
        }
    }
    assert_eq!(
        stub.cancelled.load(Ordering::SeqCst),
        1,
        "only the active session's cancel reaches the backend"
    );
}

#[tokio::test]
async fn a_cancel_naming_a_sub_agent_is_its_roots() {
    let stub = Arc::new(Stub {
        roots: HashMap::from([("child".to_owned(), "a1".to_owned())]),
        ..Stub::default()
    });
    let (received, mut lines) = answering_with(Arc::clone(&stub));
    greeted(&received, &mut lines, &["a1"]).await;
    for session in ["stranger", "child"] {
        let cancel = json!({"jsonrpc": "2.0", "method": "session/cancel",
            "params": {"sessionId": session}});
        feed(&received, &cancel).await;
    }
    tokio::time::sleep(QUIET).await;
    assert_eq!(
        stub.cancelled.load(Ordering::SeqCst),
        1,
        "only the sub-agent of an active root is cancelled"
    );
}

#[tokio::test]
async fn a_config_change_its_set_up_reply_carried_is_not_heard_again() {
    let (live, _) = broadcast::channel(8);
    let stub = Arc::new(Stub {
        live: Some(live.clone()),
        options_through: Some(1),
        ..Stub::default()
    });
    let (received, mut lines) = answering_with(stub);
    greeted(&received, &mut lines, &["a1"]).await;
    for number in [1, 2] {
        let changed = Event::SessionConfigChanged(
            uniji_protocol::session_options::SessionConfigChangedNotification {
                session_id: "a1".to_owned(),
                config_options: Vec::new(),
            },
        );
        publish(&live, number, (changed, Some(number)));
    }
    let heard = next_frame(&mut lines).await;
    assert_eq!(
        heard["params"]["_meta"]["sh.uniji/seq"]["seq"], 2,
        "{heard}"
    );
}

/// `a1`'s state, then its usage, as the stub's row holds them.
async fn assert_hears_the_current_state(lines: &mut mpsc::Receiver<Outbound>) {
    let state = next_frame(lines).await;
    assert_eq!(state["params"]["sessionId"], "a1", "{state}");
    assert_eq!(
        state["params"]["update"]["sessionUpdate"], "state_update",
        "{state}"
    );
    assert_eq!(state["params"]["update"]["state"], "running", "{state}");
    let usage = next_frame(lines).await;
    assert_eq!(
        usage["params"]["update"]["sessionUpdate"], "usage_update",
        "{usage}"
    );
    assert_eq!(usage["params"]["update"]["used"], 5, "{usage}");
}

#[tokio::test]
async fn a_session_scoped_request_needs_its_session_active_on_the_connection() {
    let (received, mut lines) = answering();
    greeted(&received, &mut lines, &[]).await;
    let ask = async |lines: &mut mpsc::Receiver<Outbound>, frame: Value| {
        feed(&received, &frame).await;
        loop {
            let answered = next_frame(lines).await;
            if answered["id"] == frame["id"] {
                return answered;
            }
        }
    };
    let close = json!({"jsonrpc": "2.0", "id": 3, "method": "session/close",
        "params": {"sessionId": "a1"}});

    let refused = ask(&mut lines, cancel_call_frame(1)).await;
    assert_eq!(refused["error"]["code"], -32002, "{refused}");
    assert_eq!(refused["error"]["data"]["sessionId"], "a1", "{refused}");
    let resume = json!({"jsonrpc": "2.0", "id": 2, "method": "session/resume",
        "params": {"sessionId": "a1"}});
    assert!(ask(&mut lines, resume).await.get("result").is_some());
    let served = ask(&mut lines, cancel_call_frame(4)).await;
    assert_eq!(
        served["error"]["code"], -32602,
        "the backend's answer: {served}"
    );
    assert!(ask(&mut lines, close).await.get("result").is_some());
    let refused = ask(&mut lines, cancel_call_frame(5)).await;
    assert_eq!(refused["error"]["code"], -32002, "{refused}");
}

#[tokio::test]
async fn a_session_active_on_one_connection_is_not_active_on_another() {
    let stub = Arc::new(Stub::default());
    let (received, mut lines) = answering_with(Arc::clone(&stub));
    greeted(&received, &mut lines, &["a1"]).await;
    let (other, mut heard) = answering_with(stub);
    greeted(&other, &mut heard, &[]).await;

    feed(&other, &cancel_call_frame(1)).await;
    let refused = next_frame(&mut heard).await;
    assert_eq!(refused["error"]["code"], -32002, "{refused}");
    feed(&received, &cancel_call_frame(1)).await;
    let served = next_frame(&mut lines).await;
    assert_eq!(
        served["error"]["code"], -32602,
        "the backend's answer: {served}"
    );
}

#[tokio::test]
async fn a_bare_resume_sends_the_current_state_before_it_answers() {
    let (received, mut lines) = answering();
    for frame in [
        initialize_frame(0),
        json!({"jsonrpc": "2.0", "id": 1, "method": "session/resume",
            "params": {"sessionId": "a1"}}),
    ] {
        feed(&received, &frame).await;
    }
    assert_eq!(next_frame(&mut lines).await["id"], 0);
    assert_hears_the_current_state(&mut lines).await;
    let answered = next_frame(&mut lines).await;
    assert_eq!(answered["id"], 1, "{answered}");
    assert!(answered.get("result").is_some(), "{answered}");
}

async fn feed(received: &mpsc::Sender<Vec<u8>>, frame: &Value) {
    let line = frame.to_string().into_bytes();
    received.send(line).await.expect("answering");
}

fn publish(live: &broadcast::Sender<Numbered>, number: u64, emitted: Emitted) {
    live.send(Numbered {
        number,
        emitted,
        via: None,
    })
    .expect("subscribed");
}

/// Makes `a1` active on the connection, reading through the resume's reply.
async fn resume_a1(received: &mpsc::Sender<Vec<u8>>, lines: &mut mpsc::Receiver<Outbound>) {
    let resume = json!({"jsonrpc": "2.0", "id": 90, "method": method::RESUME,
        "params": {"sessionId": "a1"}});
    feed(received, &resume).await;
    while next_frame(lines).await["id"] != 90 {}
}

async fn next_frame(lines: &mut mpsc::Receiver<Outbound>) -> Value {
    let line = tokio::time::timeout(Duration::from_secs(5), lines.recv())
        .await
        .expect("answered in time");
    let Some(Outbound::Line(line)) = line else {
        panic!("the connection closed");
    };
    serde_json::from_str(&line).expect("json")
}

/// Initializes the connection and resumes each of `sessions` on it, reading through every
/// answer, so a session-scoped request may name them.
async fn greeted(
    received: &mpsc::Sender<Vec<u8>>,
    lines: &mut mpsc::Receiver<Outbound>,
    sessions: &[&str],
) {
    feed(received, &initialize_frame(0)).await;
    assert_eq!(next_frame(lines).await["id"], 0);
    for session in sessions {
        let id = format!("set-up:{session}");
        let resume = json!({"jsonrpc": "2.0", "id": id, "method": "session/resume",
            "params": {"sessionId": session}});
        feed(received, &resume).await;
        loop {
            let frame = next_frame(lines).await;
            if frame["id"] == id {
                assert!(frame.get("result").is_some(), "{frame}");
                break;
            }
        }
    }
}

fn initialize_frame(id: u64) -> Value {
    let params = serde_json::to_value(uniji_protocol::initialize::InitializeRequest::uniji_client(
        Implementation::new("test", "0.0.0"),
    ))
    .expect("serialises");
    json!({"jsonrpc": "2.0", "id": id, "method": "initialize", "params": params})
}

fn answering() -> (mpsc::Sender<Vec<u8>>, mpsc::Receiver<Outbound>) {
    answering_with(Arc::new(Stub::default()))
}

fn answering_with(stub: Arc<Stub>) -> (mpsc::Sender<Vec<u8>>, mpsc::Receiver<Outbound>) {
    let (outbound, lines) = Outbox::new();
    let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
    tokio::spawn(answer_in_order(stub, inbound, outbound, Opening::default()));
    (received, lines)
}

fn cancel_call_frame(id: u64) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "tool_call/cancel",
        "params": {"sessionId": "a1", "toolCallId": "call"}})
}

async fn quiet_frames(lines: &mut mpsc::Receiver<Outbound>) -> Vec<Value> {
    let mut frames = Vec::new();
    while let Ok(Some(Outbound::Line(line))) = tokio::time::timeout(QUIET, lines.recv()).await {
        frames.push(serde_json::from_str(&line).expect("json"));
    }
    frames
}

fn permission_raised() -> Event {
    Event::from_notification(
        uniji_protocol::notification::PERMISSION_REQUESTED,
        json!({"sessionId": "a1", "permissionId": "p1", "title": "Write",
            "options": [{"optionId": "a", "name": "Allow", "kind": "allow_once"}]}),
    )
    .expect("known")
    .expect("a permission")
}

fn row(status: &str) -> Event {
    Event::from_notification(
        uniji_protocol::notification::SESSION_CHANGED,
        json!({"session": {
            "sessionId": "a1",
            "title": "t",
            "_meta": {"sh.uniji/session": {
                "agent": "a",
                "capabilities": {},
                "promptCapabilities": {},
                "createdAt": 1, "state": status, "lastError": null,
            }},
        }}),
    )
    .expect("known")
    .expect("a row")
}

/// A scripted stub, what it was asked, and how to answer it.
struct Scripted {
    stub: Arc<Stub>,
    asked: mpsc::UnboundedReceiver<PromptRequest>,
    answers: mpsc::UnboundedSender<Reply>,
}

impl Scripted {
    fn new() -> Self {
        let (asking, asked) = mpsc::unbounded_channel();
        let (answers, answering) = mpsc::unbounded_channel();
        let stub = Arc::new(Stub {
            script: Some(Script {
                asked: asking,
                answers: tokio::sync::Mutex::new(answering),
            }),
            ..Stub::default()
        });
        Self {
            stub,
            asked,
            answers,
        }
    }

    async fn connect(&self) -> Peer {
        let (received, lines) = answering_with(Arc::clone(&self.stub));
        let mut peer = Peer { received, lines };
        greeted(&peer.received, &mut peer.lines, &["a1", "a2"]).await;
        peer
    }

    async fn asked(&mut self) -> PromptRequest {
        tokio::time::timeout(Duration::from_secs(5), self.asked.recv())
            .await
            .expect("the backend is asked in time")
            .expect("the stub is there")
    }

    async fn asked_no_more(&mut self) {
        let more = tokio::time::timeout(QUIET, self.asked.recv()).await;
        assert!(more.is_err(), "{more:?}");
    }

    fn answer(&self, message_id: &str) {
        self.answers
            .send(Ok(json!({"messageId": message_id})))
            .expect("the stub is there");
    }
}

struct Peer {
    received: mpsc::Sender<Vec<u8>>,
    lines: mpsc::Receiver<Outbound>,
}

impl Peer {
    async fn send(&self, frame: Value) {
        feed(&self.received, &frame).await;
    }

    async fn prompt(&self, id: u64, session_id: &str, key: Value) {
        self.send(
            json!({"jsonrpc": "2.0", "id": id, "method": "session/prompt", "params": {
                "sessionId": session_id,
                "prompt": [{"type": "text", "text": "go"}],
                "idempotencyKey": key,
            }}),
        )
        .await;
    }

    async fn next(&mut self) -> Value {
        next_frame(&mut self.lines).await
    }
}

mod forwarding;
mod handshake;
mod keys;
mod login;
mod order;
mod session;

/// Fails its first accept as a full descriptor table does, then yields one connection.
struct OutOfDescriptorsOnce {
    calls: AtomicUsize,
    connection: std::sync::Mutex<Option<tokio::io::DuplexStream>>,
}

impl crate::accept::Acceptor for OutOfDescriptorsOnce {
    type Stream = tokio::io::DuplexStream;
    type Peer = &'static str;

    fn accept(&self) -> impl Future<Output = std::io::Result<(Self::Stream, Self::Peer)>> + Send {
        let first = self.calls.fetch_add(1, Ordering::SeqCst) == 0;
        let next = if first {
            None
        } else {
            self.connection.lock().expect("unpoisoned").take()
        };
        async move {
            if first {
                return Err(std::io::Error::from_raw_os_error(24));
            }
            match next {
                Some(stream) => Ok((stream, "peer")),
                None => std::future::pending().await,
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_listener_serves_on_after_an_accept_fails() {
    let (server, mut client) = tokio::io::duplex(16 * 1024);
    let listener = OutOfDescriptorsOnce {
        calls: AtomicUsize::new(0),
        connection: std::sync::Mutex::new(Some(server)),
    };
    let serving = tokio::spawn(serve_on(listener, Arc::new(Stub::default()), None));

    client
        .write_all(b"GET / HTTP/1.1\r\nHost: uniji\r\n\r\n")
        .await
        .expect("sent");
    let mut answer = [0_u8; 12];
    client.read_exact(&mut answer).await.expect("answered");
    assert_eq!(&answer, b"HTTP/1.1 426");
    assert!(!serving.is_finished());
}
