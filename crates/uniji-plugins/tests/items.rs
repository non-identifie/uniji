//! Items over a real Unix socket: a plugin publishes what a session works on, a client reads it
//! on the session's row, and a control the client uses reaches the plugin that published it.

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use uniji_daemon::agent_plugins::AgentPlugins;
use uniji_daemon::ipc::{self, handle_request};
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{PromptLog, harness_at, prompt_stub_runner};
use uniji_plugins::items::{
    MAX_CONTROLS, MAX_FACTS, MAX_ID_CHARS, MAX_ITEMS, MAX_LINE_CHARS, MAX_SESSION_ITEMS,
    MAX_URL_CHARS, MAX_VALUE_BYTES, MAX_WORD_CHARS,
};
use uniji_plugins::wire::{
    CONTROL_REFUSED, CONTROL_UNANSWERED, ITEMS_KEY, PLUGIN_PROFILE_REQUIRED, UNKNOWN_CONTROL,
    method::{CONTROL_INVOKED, INVOKE_CONTROL, PUBLISH_ITEMS},
};
use uniji_plugins::{CONTROL_ANSWERED_WITHIN, MAX_REFUSAL_CHARS, PluginExtension};
use uniji_protocol::daemon::Profile;
use uniji_protocol::error_code::{INVALID_PARAMS, REQUEST_CANCELLED};
use uniji_protocol::initialize::Implementation;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{ArchiveSessionRequest, NewSessionRequest, NewSessionResponse};
use uniji_protocol::{RpcError, method, notification};

const SOON: Duration = Duration::from_secs(20);

struct Daemon {
    state: Arc<SharedState>,
    dir: tempfile::TempDir,
}

impl Daemon {
    async fn start() -> Self {
        Self::answered_within(CONTROL_ANSWERED_WITHIN).await
    }

    async fn answered_within(limit: Duration) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let sessions = dir.path().join("sessions");
        std::fs::create_dir(&sessions).unwrap();
        let runner = prompt_stub_runner("acp", None, PromptLog::new());
        let (state, _events) = harness_at(sessions, vec![("stub".into(), runner)]);
        let plugins = PluginExtension::answered_within(&AgentPlugins::default(), limit);
        state.extensions.link(vec![plugins]);
        let socket = dir.path().join("uniji.sock");
        tokio::spawn(ipc::serve(socket.clone(), Arc::clone(&state)));
        let deadline = Instant::now() + SOON;
        while UnixStream::connect(&socket).await.is_err() {
            assert!(Instant::now() < deadline, "the daemon did not serve");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Self { state, dir }
    }

    async fn session(&self) -> String {
        let request = NewSessionRequest {
            cwd: Some(self.dir.path().to_path_buf()),
            ..NewSessionRequest::default()
        };
        let created = handle_request(ClientRequest::NewSession(request), &self.state)
            .await
            .unwrap();
        let created: NewSessionResponse = serde_json::from_value(created).unwrap();
        created.session_id.to_string()
    }

    async fn client(&self) -> Wire {
        Wire::connect(self, Profile::Client).await
    }

    async fn plugin(&self) -> Wire {
        Wire::connect(self, Profile::Trusted).await
    }
}

struct Wire {
    lines: Lines<BufReader<OwnedReadHalf>>,
    writer: OwnedWriteHalf,
    last_id: u64,
}

impl Wire {
    async fn connect(daemon: &Daemon, profile: Profile) -> Self {
        let socket = daemon.dir.path().join("uniji.sock");
        let (reader, writer) = UnixStream::connect(socket).await.unwrap().into_split();
        let mut wire = Self {
            lines: BufReader::new(reader).lines(),
            writer,
            last_id: 0,
        };
        let who = Implementation::new("uniji-test", "0.0.0");
        let initialize = uniji_protocol::daemon::initialize_as(who, profile);
        let params = serde_json::to_value(initialize).unwrap();
        wire.call(method::INITIALIZE, params).await.unwrap();
        wire
    }

    async fn send(&mut self, message: &Value) {
        let line = format!("{message}\n");
        self.writer.write_all(line.as_bytes()).await.unwrap();
    }

    async fn next(&mut self) -> Value {
        let line = tokio::time::timeout(SOON, self.lines.next_line())
            .await
            .expect("the daemon said something in time")
            .unwrap()
            .expect("the connection is open");
        serde_json::from_str(&line).unwrap()
    }

    /// The next message `wanted` accepts, skipping the rest.
    async fn until(&mut self, wanted: impl Fn(&Value) -> bool) -> Value {
        loop {
            let message = self.next().await;
            if wanted(&message) {
                return message;
            }
        }
    }

    async fn ask(&mut self, method: &str, params: Value) -> u64 {
        self.last_id += 1;
        let id = self.last_id;
        self.send(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await;
        id
    }

    async fn answer(&mut self, id: u64) -> Result<Value, RpcError> {
        let mut message = self
            .until(|message| message["id"] == id && message.get("method").is_none())
            .await;
        match message.get("error") {
            Some(error) => Err(serde_json::from_value(error.clone()).unwrap()),
            None => Ok(message["result"].take()),
        }
    }

    async fn call(&mut self, method: &str, params: Value) -> Result<Value, RpcError> {
        let id = self.ask(method, params).await;
        self.answer(id).await
    }

    async fn publish(&mut self, plugin: &str, items: Value) -> Result<Value, RpcError> {
        let params = json!({"plugin": plugin, "items": items});
        self.call(PUBLISH_ITEMS, params).await
    }

    /// The session's items as `session/list` has them, `None` when its row has no such key.
    async fn listed(&mut self, session_id: &str) -> Option<Value> {
        let params = json!({});
        let listed = self.call(method::LIST_SESSIONS, params).await.unwrap();
        let rows = listed["sessions"].as_array().unwrap();
        let row = rows.iter().find(|row| row["sessionId"] == session_id);
        items_of(row.expect("the session is listed"))
    }

    /// The items of the session's next pushed row.
    async fn pushed(&mut self, session_id: &str) -> Option<Value> {
        let pushed = self
            .until(|message| {
                message["method"] == notification::SESSION_CHANGED
                    && message["params"]["session"]["sessionId"] == session_id
            })
            .await;
        items_of(&pushed["params"]["session"])
    }

    /// The next control the daemon asks this plugin for.
    async fn invoked(&mut self) -> Value {
        self.until(|message| message["method"] == CONTROL_INVOKED)
            .await
    }

    async fn reply(&mut self, asked: &Value, member: &str, value: Value) {
        self.send(&json!({"jsonrpc": "2.0", "id": asked["id"], member: value}))
            .await;
    }
}

fn items_of(row: &Value) -> Option<Value> {
    let held = row["_meta"].get(ITEMS_KEY)?;
    Some(held["items"].clone())
}

fn item(id: &str) -> Value {
    json!({
        "id": id, "kind": "task", "name": "Task", "label": format!("Task {id}"),
        "url": format!("https://example.com/{id}"),
        "state": {"word": "in progress", "mark": "running", "urgency": "active", "changed_at": 1},
        "facts": [{"label": "Owner", "value": "nobody"}],
        "read_at": 2, "holds_for": 600_000,
        "controls": [
            {"id": "watch", "type": "switch", "label": "Changes", "group": "Wake for", "value": true},
            {"id": "send", "type": "button", "label": "Send it"},
        ],
    })
}

fn with(mut value: Value, member: &str, set: Value) -> Value {
    value[member] = set;
    value
}

/// `item`, for a session.
fn on(session_id: &str, item: &Value) -> Value {
    with(item.clone(), "session_id", json!(session_id))
}

/// `item`, as a row holds it.
fn by(plugin: &str, item: &Value) -> Value {
    with(item.clone(), "plugin", json!(plugin))
}

fn using(session_id: &str, plugin: &str, control: &str) -> Value {
    json!({"session_id": session_id, "plugin": plugin, "item": "a", "control": control})
}

#[tokio::test]
async fn an_item_reaches_a_connected_client_on_the_sessions_row() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let mut client = daemon.client().await;
    assert_eq!(client.listed(&session).await, None);

    let mut plugin = daemon.plugin().await;
    let answer = plugin
        .publish("one", json!([on(&session, &item("a"))]))
        .await;

    assert_eq!(answer.unwrap(), json!({"unknown_sessions": []}));
    let expected = Some(json!([by("one", &item("a"))]));
    assert_eq!(client.pushed(&session).await, expected);
    assert_eq!(client.listed(&session).await, expected);
}

#[tokio::test]
async fn publishing_again_replaces_every_item_and_sends_only_the_rows_that_moved() {
    let daemon = Daemon::start().await;
    let (kept, moved, left) = (
        daemon.session().await,
        daemon.session().await,
        daemon.session().await,
    );
    let mut plugin = daemon.plugin().await;
    let all = [&kept, &moved, &left].map(|session| on(session, &item("a")));
    plugin.publish("one", json!(all)).await.unwrap();
    let mut client = daemon.client().await;

    let later = with(item("a"), "read_at", json!(3));
    let again = json!([on(&kept, &item("a")), on(&moved, &later)]);
    plugin.publish("one", again).await.unwrap();

    let mut pushed = Vec::new();
    while pushed.len() < 2 {
        let message = client
            .until(|message| message["method"] == notification::SESSION_CHANGED)
            .await;
        let row = &message["params"]["session"];
        pushed.push((row["sessionId"].clone(), items_of(row)));
    }
    assert!(pushed.contains(&(json!(moved), Some(json!([by("one", &later)])))));
    assert!(pushed.contains(&(json!(left), None)), "{pushed:?}");
    let unmoved = Some(json!([by("one", &item("a"))]));
    assert_eq!(client.listed(&kept).await, unmoved);
}

#[tokio::test]
async fn items_leave_with_the_connection_that_published_them() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let mut plugin = daemon.plugin().await;
    plugin
        .publish("one", json!([on(&session, &item("a"))]))
        .await
        .unwrap();
    let mut client = daemon.client().await;
    assert!(client.listed(&session).await.is_some());

    drop(plugin);

    assert_eq!(client.pushed(&session).await, None);
    assert_eq!(client.listed(&session).await, None);
}

#[tokio::test]
async fn two_plugins_items_for_one_session_are_both_kept() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let items = json!([on(&session, &item("a"))]);
    let mut second = daemon.plugin().await;
    second.publish("two", items.clone()).await.unwrap();
    let mut first = daemon.plugin().await;
    first.publish("one", items).await.unwrap();

    let mut client = daemon.client().await;
    assert_eq!(
        client.listed(&session).await,
        Some(json!([by("one", &item("a")), by("two", &item("a"))]))
    );

    drop(first);
    assert_eq!(
        client.pushed(&session).await,
        Some(json!([by("two", &item("a"))]))
    );
}

#[tokio::test]
async fn a_client_cannot_publish_items() {
    let daemon = Daemon::start().await;
    let refused = daemon.client().await.publish("one", json!([])).await;
    assert_eq!(refused.unwrap_err().code, PLUGIN_PROFILE_REQUIRED);
}

#[tokio::test]
async fn a_plugin_name_another_connection_publishes_under_is_refused() {
    let daemon = Daemon::start().await;
    let mut holder = daemon.plugin().await;
    holder.publish("one", json!([])).await.unwrap();
    let refused = daemon.plugin().await.publish("one", json!([])).await;
    assert_eq!(refused.unwrap_err().code, INVALID_PARAMS);
}

#[tokio::test]
async fn a_word_outside_the_lists_reaches_the_client_as_it_came() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let mut odd = item("a");
    odd["kind"] = json!("incident");
    odd["state"]["mark"] = json!("on_fire");
    odd["state"]["urgency"] = json!("dire");
    odd["controls"] =
        json!([{"id": "level", "type": "slider", "label": "Level", "value": {"at": 3}}]);
    let mut plugin = daemon.plugin().await;
    plugin
        .publish("one", json!([on(&session, &odd)]))
        .await
        .unwrap();

    let mut client = daemon.client().await;
    let listed = client.listed(&session).await;
    assert_eq!(listed, Some(json!([by("one", &odd)])));
}

#[tokio::test]
async fn an_item_for_a_session_not_held_is_named_back_and_the_others_are_shown() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let mut plugin = daemon.plugin().await;
    let items = json!([on("elsewhere:1", &item("a")), on(&session, &item("a"))]);

    let answer = plugin.publish("one", items).await.unwrap();

    assert_eq!(answer, json!({"unknown_sessions": ["elsewhere:1"]}));
    let mut client = daemon.client().await;
    assert!(client.listed(&session).await.is_some());
}

#[tokio::test]
async fn an_archived_session_keeps_its_items() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let archive = ClientRequest::Archive(ArchiveSessionRequest::new(session.clone()));
    handle_request(archive, &daemon.state).await.unwrap();
    let mut client = daemon.client().await;
    let mut plugin = daemon.plugin().await;

    let answer = plugin
        .publish("one", json!([on(&session, &item("a"))]))
        .await
        .unwrap();

    assert_eq!(answer, json!({"unknown_sessions": []}));
    assert_eq!(
        client.pushed(&session).await,
        Some(json!([by("one", &item("a"))]))
    );
}

fn text(chars: usize) -> Value {
    json!("é".repeat(chars))
}

/// An item with every part at its limit.
fn fullest(id: usize) -> Value {
    let facts =
        vec![json!({"label": text(MAX_WORD_CHARS), "value": text(MAX_LINE_CHARS)}); MAX_FACTS];
    let controls: Vec<Value> = (0..MAX_CONTROLS)
        .map(|n| {
            json!({"id": format!("{n:0>MAX_ID_CHARS$}"), "type": "x".repeat(MAX_WORD_CHARS),
                "label": text(MAX_LINE_CHARS), "group": text(MAX_WORD_CHARS),
                "value": "v".repeat(MAX_VALUE_BYTES - 2)})
        })
        .collect();
    json!({
        "id": format!("{id:0>MAX_ID_CHARS$}"), "kind": text(MAX_WORD_CHARS),
        "name": text(MAX_WORD_CHARS), "label": text(MAX_LINE_CHARS), "url": text(MAX_URL_CHARS),
        "state": {"word": text(MAX_WORD_CHARS), "mark": text(MAX_WORD_CHARS),
            "urgency": text(MAX_WORD_CHARS), "changed_at": 1},
        "facts": facts, "read_at": 2, "holds_for": 3, "controls": controls,
    })
}

#[tokio::test]
async fn a_publication_at_every_limit_is_kept_whole() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let full: Vec<Value> = (0..MAX_SESSION_ITEMS).map(fullest).collect();
    let mut items: Vec<Value> = full.iter().map(|item| on(&session, item)).collect();
    items.extend((MAX_SESSION_ITEMS..MAX_ITEMS).map(|n| on(&format!("other:{n}"), &item("a"))));

    let mut plugin = daemon.plugin().await;
    plugin.publish("one", json!(items)).await.unwrap();

    let kept: Vec<Value> = full.iter().map(|item| by("one", item)).collect();
    let mut client = daemon.client().await;
    assert_eq!(client.listed(&session).await, Some(json!(kept)));
}

/// `item("a")` on `session_id`, with what `path` points at replaced.
fn changed(session_id: &str, path: &str, value: Value) -> Value {
    let mut item = item("a");
    *item.pointer_mut(path).expect("a member of the item") = value;
    json!([on(session_id, &item)])
}

async fn assert_refused(daemon: &Daemon, session: &str, cases: Vec<(&str, Value)>) {
    let mut plugin = daemon.plugin().await;
    for (case, items) in cases {
        let error = plugin.publish("one", items).await.expect_err(case);
        assert_eq!(error.code, INVALID_PARAMS, "{case}: {error}");
    }
    assert_eq!(daemon.client().await.listed(session).await, None);
}

#[tokio::test]
async fn a_publication_with_too_many_of_anything_is_refused_whole() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let set = |path: &str, value: Value| changed(&session, path, value);
    let control = |n: usize| json!({"id": format!("{n}"), "type": "button", "label": "Go"});
    let controls = |count: usize| json!((0..count).map(control).collect::<Vec<_>>());
    let fact = json!({"label": "a", "value": "b"});
    let many = |count: usize, session: &dyn Fn(usize) -> String| {
        let items = (0..count).map(|n| on(&session(n), &item(&n.to_string())));
        json!(items.collect::<Vec<_>>())
    };
    let twice = json!([on(&session, &item("a")), on(&session, &item("a"))]);
    let everywhere = many(MAX_ITEMS + 1, &|n| format!("other:{n}"));
    let in_one = many(MAX_SESSION_ITEMS + 1, &|_| session.clone());
    let facts = json!(vec![fact; MAX_FACTS + 1]);
    let cases = vec![
        ("too many items", everywhere),
        ("too many for a session", in_one),
        ("an id twice", twice),
        ("too many facts", set("/facts", facts)),
        (
            "too many controls",
            set("/controls", controls(MAX_CONTROLS + 1)),
        ),
        (
            "a control twice",
            set("/controls", json!([control(1), control(1)])),
        ),
    ];
    assert_refused(&daemon, &session, cases).await;
}

#[tokio::test]
async fn a_text_or_value_out_of_bounds_is_refused_whole() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let mut cases: Vec<(&str, Value)> = [
        ("/id", MAX_ID_CHARS),
        ("/kind", MAX_WORD_CHARS),
        ("/name", MAX_WORD_CHARS),
        ("/label", MAX_LINE_CHARS),
        ("/url", MAX_URL_CHARS),
        ("/state/word", MAX_WORD_CHARS),
        ("/state/mark", MAX_WORD_CHARS),
        ("/state/urgency", MAX_WORD_CHARS),
        ("/facts/0/label", MAX_WORD_CHARS),
        ("/facts/0/value", MAX_LINE_CHARS),
        ("/controls/0/id", MAX_ID_CHARS),
        ("/controls/1/type", MAX_WORD_CHARS),
        ("/controls/0/label", MAX_LINE_CHARS),
        ("/controls/0/group", MAX_WORD_CHARS),
    ]
    .into_iter()
    .map(|(path, most)| (path, changed(&session, path, text(most + 1))))
    .collect();
    let long = "v".repeat(MAX_VALUE_BYTES - 1);
    let slider = json!({"id": "a", "type": "slider", "label": "b", "value": long});
    for (case, path, value) in [
        ("a long value", "/controls/0", slider),
        ("a switch with no boolean", "/controls/0/value", json!("on")),
        ("a button with a value", "/controls/0/type", json!("button")),
        ("an empty name", "/name", json!(" ")),
        ("a second line", "/label", json!("one\ntwo")),
        ("an escape sequence", "/state/word", json!("\u{1b}[31mred")),
    ] {
        cases.push((case, changed(&session, path, value)));
    }
    assert_refused(&daemon, &session, cases).await;
}

#[tokio::test]
async fn a_refused_publication_leaves_the_last_one() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let mut plugin = daemon.plugin().await;
    let items = json!([on(&session, &item("a"))]);
    plugin.publish("one", items).await.unwrap();
    let empty = with(item("a"), "name", json!(""));
    plugin
        .publish("one", json!([on(&session, &empty)]))
        .await
        .unwrap_err();
    let mut client = daemon.client().await;
    assert!(client.listed(&session).await.is_some());
}

#[tokio::test]
async fn a_control_reaches_the_plugin_that_published_it() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let items = json!([on(&session, &item("a"))]);
    let mut other = daemon.plugin().await;
    other.publish("one", items.clone()).await.unwrap();
    let mut plugin = daemon.plugin().await;
    plugin.publish("two", items).await.unwrap();
    let mut client = daemon.client().await;

    let params = with(using(&session, "two", "watch"), "value", json!(false));
    let id = client.ask(INVOKE_CONTROL, params).await;
    let asked = plugin.invoked().await;
    assert_eq!(
        asked["params"],
        json!({"session_id": session, "item": "a", "control": "watch", "value": false})
    );
    plugin.reply(&asked, "result", json!({})).await;
    assert_eq!(client.answer(id).await.unwrap(), json!({}));

    let button = using(&session, "two", "send");
    let id = client.ask(INVOKE_CONTROL, button).await;
    let asked = plugin.invoked().await;
    assert_eq!(asked["params"].get("value"), None);
    plugin.reply(&asked, "result", Value::Null).await;
    client.answer(id).await.unwrap();
}

#[tokio::test]
async fn a_plugins_refusal_reaches_the_client_as_its_own_sentence() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let mut plugin = daemon.plugin().await;
    let items = json!([on(&session, &item("a"))]);
    plugin.publish("one", items).await.unwrap();
    let mut client = daemon.client().await;
    let long = "é".repeat(MAX_REFUSAL_CHARS + 1);
    for (said, read) in [
        ("The session is archived.\nmore", "The session is archived."),
        (long.as_str(), &"é".repeat(MAX_REFUSAL_CHARS)),
        ("", "The plugin refused, and did not say why."),
    ] {
        let params = using(&session, "one", "send");
        let id = client.ask(INVOKE_CONTROL, params).await;
        let asked = plugin.invoked().await;
        let error = json!({"code": -32000, "message": said});
        plugin.reply(&asked, "error", error).await;
        let refused = client.answer(id).await.unwrap_err();
        assert_eq!(
            (refused.code, refused.message.as_str()),
            (CONTROL_REFUSED, read)
        );
    }
}

#[tokio::test]
async fn a_control_nothing_offers_is_unknown() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let mut plugin = daemon.plugin().await;
    let items = json!([on(&session, &item("a"))]);
    plugin.publish("one", items).await.unwrap();
    let mut client = daemon.client().await;
    let known = using(&session, "one", "send");
    for (member, value) in [
        ("session_id", "elsewhere:1"),
        ("plugin", "two"),
        ("item", "b"),
        ("control", "stop"),
    ] {
        let params = with(known.clone(), member, json!(value));
        let error = client.call(INVOKE_CONTROL, params).await.unwrap_err();
        assert_eq!(error.code, UNKNOWN_CONTROL, "{member}");
    }

    drop(plugin);
    client.pushed(&session).await;
    let error = client.call(INVOKE_CONTROL, known).await.unwrap_err();
    assert_eq!(error.code, UNKNOWN_CONTROL);
}

#[tokio::test]
async fn a_value_the_control_does_not_take_is_refused_before_the_plugin_is_asked() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let mut plugin = daemon.plugin().await;
    let items = json!([on(&session, &item("a"))]);
    plugin.publish("one", items).await.unwrap();
    let mut client = daemon.client().await;
    let watch = using(&session, "one", "watch");
    for params in [
        watch.clone(),
        with(watch, "value", json!("off")),
        with(using(&session, "one", "send"), "value", json!(true)),
    ] {
        let error = client.call(INVOKE_CONTROL, params).await.unwrap_err();
        assert_eq!(error.code, INVALID_PARAMS);
    }
}

#[tokio::test]
async fn a_plugin_that_gives_no_answer_is_told_to_stop_and_the_client_is_told() {
    let daemon = Daemon::answered_within(Duration::from_millis(50)).await;
    let session = daemon.session().await;
    let mut plugin = daemon.plugin().await;
    let items = json!([on(&session, &item("a"))]);
    plugin.publish("one", items).await.unwrap();
    let mut client = daemon.client().await;

    let params = using(&session, "one", "send");
    let error = client.call(INVOKE_CONTROL, params).await.unwrap_err();

    assert_eq!(error.code, CONTROL_UNANSWERED);
    let asked = plugin.invoked().await;
    let withdrawn = plugin
        .until(|message| message["method"] == "$/cancel_request")
        .await;
    assert_eq!(withdrawn["params"]["requestId"], asked["id"]);
}

#[tokio::test]
async fn a_plugin_that_ends_before_it_answers_leaves_the_control_unanswered() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let mut plugin = daemon.plugin().await;
    let items = json!([on(&session, &item("a"))]);
    plugin.publish("one", items).await.unwrap();
    let mut client = daemon.client().await;

    let params = using(&session, "one", "send");
    let id = client.ask(INVOKE_CONTROL, params).await;
    plugin.invoked().await;
    drop(plugin);

    let error = client.answer(id).await.unwrap_err();
    assert_eq!(error.code, CONTROL_UNANSWERED);
}

#[tokio::test]
async fn a_control_waiting_on_its_plugin_holds_no_other_request() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let mut plugin = daemon.plugin().await;
    let items = json!([on(&session, &item("a"))]);
    plugin.publish("one", items).await.unwrap();
    let mut client = daemon.client().await;

    let params = using(&session, "one", "send");
    let waiting = client.ask(INVOKE_CONTROL, params).await;
    let asked = plugin.invoked().await;

    assert!(client.listed(&session).await.is_some());
    plugin.reply(&asked, "result", json!({})).await;
    client.answer(waiting).await.unwrap();
}

#[tokio::test]
async fn a_control_the_client_cancels_is_withdrawn_from_its_plugin() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let mut plugin = daemon.plugin().await;
    let items = json!([on(&session, &item("a"))]);
    plugin.publish("one", items).await.unwrap();
    let mut client = daemon.client().await;

    let params = using(&session, "one", "send");
    let waiting = client.ask(INVOKE_CONTROL, params).await;
    let asked = plugin.invoked().await;
    client
        .send(&json!({"jsonrpc": "2.0", "method": "$/cancel_request",
            "params": {"requestId": waiting}}))
        .await;

    let withdrawn = plugin
        .until(|message| message["method"] == "$/cancel_request")
        .await;
    assert_eq!(withdrawn["params"]["requestId"], asked["id"]);
    let error = client.answer(waiting).await.unwrap_err();
    assert_eq!(error.code, REQUEST_CANCELLED);
}

async fn references(client: &mut Wire, session_id: &str) -> Value {
    let params = json!({"sessionId": session_id});
    let answer = client.call(method::REFERENCES, params).await.unwrap();
    answer["references"].clone()
}

#[tokio::test]
async fn an_item_is_a_reference_without_its_state_until_its_plugin_leaves() {
    let daemon = Daemon::start().await;
    let session = daemon.session().await;
    let transcript = Arc::clone(&daemon.state.sessions.lock().await[&session].transcript);
    let named = uniji_daemon::testing::agent_text("See https://example.com/a#notes.");
    let named =
        uniji_daemon::session_file::record_entry(&daemon.state, &session, &transcript, named).await;
    let mut client = daemon.client().await;
    let mut plugin = daemon.plugin().await;
    let items = json!([on(&session, &item("a")), on(&session, &item("b"))]);
    plugin.publish("one", items).await.unwrap();

    let listed = references(&mut client, &session).await;
    let at = &listed[0]["at"];
    assert!(at.is_u64(), "{listed}");
    assert_eq!(
        listed,
        json!([
            {"kind": "item", "label": "Task a", "uri": "https://example.com/a",
             "entryId": named, "at": at,
             "_meta": {"sh.uniji/item": {"plugin": "one", "id": "a"}}},
            {"kind": "item", "label": "Task b", "uri": "https://example.com/b",
             "_meta": {"sh.uniji/item": {"plugin": "one", "id": "b"}}},
        ])
    );

    drop(plugin);
    let deadline = Instant::now() + SOON;
    while client.listed(&session).await.is_some() {
        assert!(Instant::now() < deadline, "the items stayed");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let left = references(&mut client, &session).await;
    assert_eq!(left.as_array().map(Vec::len), Some(1), "{left}");
    assert_eq!(left[0]["kind"], "external_link");
    assert_eq!(left[0]["label"], "example.com");
}
