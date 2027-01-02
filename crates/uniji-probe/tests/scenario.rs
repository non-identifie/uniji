use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::rc::Rc;

use serde_json::{Value, json};
use uniji_probe::{Expect, Reading, Wire, cancel, reach, run, write_jsonl};

/// Answers each method from a canned result, then sends the notifications
/// scripted to follow it; a method it holds no answer for is never answered.
struct ScriptedWire {
    answers: HashMap<&'static str, Value>,
    following: HashMap<&'static str, Vec<Value>>,
    queued: VecDeque<String>,
    /// Closes the connection once nothing is queued, rather than staying silent.
    closing: bool,
    sent: Rc<RefCell<Vec<Value>>>,
}

impl ScriptedWire {
    fn new(answers: &[(&'static str, Value)]) -> Self {
        Self {
            answers: answers.iter().cloned().collect(),
            following: HashMap::new(),
            queued: VecDeque::new(),
            closing: false,
            sent: Rc::default(),
        }
    }

    fn then(mut self, method: &'static str, notifications: Vec<Value>) -> Self {
        self.following.insert(method, notifications);
        self
    }
}

impl Wire for ScriptedWire {
    fn send(&mut self, frame: String) -> impl Future<Output = anyhow::Result<()>> {
        let queued = serde_json::from_str::<Value>(&frame).map(|request| {
            let method = request["method"].as_str().unwrap_or_default();
            if let Some(result) = self.answers.get(method) {
                let reply = json!({"jsonrpc": "2.0", "id": request["id"], "result": result});
                self.queued.push_back(reply.to_string());
            }
            for notification in self.following.get(method).into_iter().flatten() {
                self.queued.push_back(notification.to_string());
            }
            self.sent.borrow_mut().push(request);
        });
        std::future::ready(queued.map_err(anyhow::Error::from))
    }

    async fn next(&mut self) -> Option<String> {
        match self.queued.pop_front() {
            Some(frame) => Some(frame),
            None if self.closing => None,
            None => std::future::pending().await,
        }
    }
}

fn initialized(version: &str) -> Value {
    json!({
        "protocolVersion": 1,
        "info": {"name": "uniji-paseo", "version": "0.1.0"},
        "capabilities": {"_meta": {
            "sh.uniji/upstream": {"name": "paseo", "version": version},
            "sh.uniji/agents": [{"name": "cassette", "command": "cassette"}],
        }},
        "_meta": {"sh.uniji/initialize": {"profile": "client", "version": "0.1.0"}},
    })
}

fn expect(version: &str) -> Expect {
    Expect {
        version: version.into(),
        adapter: Some("cassette".into()),
        cwd: None,
        unreplayed: vec!["_sh.uniji/permission".into()],
        session: None,
    }
}

async fn over(wires: &mut Vec<ScriptedWire>, expect: &Expect) -> Vec<Reading> {
    run(
        async || {
            wires
                .pop()
                .ok_or_else(|| anyhow::anyhow!("opened too often"))
        },
        expect,
    )
    .await
}

#[tokio::test(start_paused = true)]
async fn a_session_the_backend_holds_is_listed_resumed_and_opened_not_created() {
    let answers = [
        ("initialize", initialized("0.1.203")),
        (
            "session/list",
            json!({"sessions": [{"sessionId": "held"}], "seq": 0}),
        ),
        ("session/resume", json!({})),
        ("_sh.uniji/session/open", transcript(&[])),
    ];
    let wire = ScriptedWire::new(&answers);
    let sent = Rc::clone(&wire.sent);
    let expect = Expect {
        session: Some("held".into()),
        ..expect("0.1.203")
    };
    let readings = over(&mut vec![wire], &expect).await;

    assert_eq!(readings[2].case, "create");
    assert!(readings[2].ok, "{readings:#?}");
    let methods: Vec<Value> = sent.borrow().iter().map(|r| r["method"].clone()).collect();
    assert!(!methods.contains(&json!("session/new")), "{methods:?}");
    let resumed = methods.iter().position(|m| m == "session/resume");
    let prompted = methods.iter().position(|m| m == "session/prompt");
    let resumed = resumed.expect("the held session is resumed");
    assert!(Some(resumed) < prompted, "{methods:?}");
    assert_eq!(sent.borrow()[resumed]["params"]["sessionId"], json!("held"));
    assert!(
        methods.contains(&json!("_sh.uniji/session/open")),
        "{methods:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn with_no_adapter_expected_the_session_takes_the_default() {
    let mut initialized = initialized("0.1.203");
    initialized["capabilities"]["_meta"]["sh.uniji/agents"] = json!([]);
    let answers = [
        ("initialize", initialized),
        (
            "session/list",
            json!({"sessions": [{"sessionId": "s1"}], "seq": 0}),
        ),
        ("session/new", json!({"sessionId": "s1"})),
        ("_sh.uniji/session/open", transcript(&[])),
    ];
    let wire = ScriptedWire::new(&answers);
    let sent = Rc::clone(&wire.sent);
    let expect = Expect {
        adapter: None,
        ..expect("0.1.203")
    };
    let readings = over(&mut vec![wire], &expect).await;

    assert!(readings[0].ok && readings[2].ok, "{readings:#?}");
    let created = sent
        .borrow()
        .iter()
        .find(|request| request["method"] == "session/new")
        .cloned()
        .expect("session/new was sent");
    assert_eq!(created["params"], json!({}));
}

fn entry(id: u64, kind: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": "s1",
            "update": {"sessionUpdate": kind},
            "_meta": {"sh.uniji/entry": {"id": id, "op": "add", "turn": 0, "recordedAt": 0, "updatedAt": 0}},
        },
    })
}

/// A replayed history, its entries renumbered as a fresh connection numbers them.
fn transcript(kinds: &[&str]) -> Value {
    let entries: Vec<Value> = kinds
        .iter()
        .enumerate()
        .map(|(index, kind)| json!({"id": index + 1, "body": {"sessionUpdate": kind}}))
        .collect();
    json!({"sessionId": "s1", "transcript": entries})
}

const HISTORY: [&str; 4] = [
    "user_message",
    "agent_message",
    "tool_call_update",
    "_sh.uniji/turn_end",
];

/// The prompt's reply only acknowledges it; the turn runs on until its
/// `_sh.uniji/turn_end` entry, which here waits on the permission's answer.
fn a_full_turn(history: &[&str]) -> Vec<ScriptedWire> {
    let first = ScriptedWire::new(&[
        ("initialize", initialized("0.12.0-beta.1")),
        (
            "session/list",
            json!({"sessions": [{"sessionId": "s1"}], "seq": 0}),
        ),
        ("session/new", json!({"sessionId": "s1"})),
        ("_sh.uniji/session/open", transcript(&[])),
        ("session/prompt", json!({"messageId": "m1"})),
        ("_sh.uniji/permission/respond", json!({})),
    ])
    .then(
        "session/prompt",
        vec![
            entry(1, "user_message"),
            entry(2, "agent_message"),
            entry(3, "tool_call_update"),
            entry(4, "_sh.uniji/permission"),
            json!({"jsonrpc": "2.0", "method": "_sh.uniji/permission/requested", "params": {
                "sessionId": "s1",
                "permissionId": "p1",
                "title": "run it",
                "options": [
                    {"optionId": "no", "name": "Reject", "kind": "reject_once"},
                    {"optionId": "yes", "name": "Allow", "kind": "allow_once"},
                ],
            }}),
        ],
    )
    .then(
        "_sh.uniji/permission/respond",
        vec![entry(5, "_sh.uniji/turn_end")],
    );
    let second = ScriptedWire::new(&[
        ("initialize", initialized("0.12.0-beta.1")),
        ("_sh.uniji/session/open", transcript(history)),
    ]);
    vec![second, first]
}

#[tokio::test(start_paused = true)]
async fn a_history_missing_a_streamed_entry_fails_reopen() {
    let mut wires = a_full_turn(&["user_message", "agent_message", "_sh.uniji/turn_end"]);
    let readings = over(&mut wires, &expect("0.12.0-beta.1")).await;

    let reopen = readings.last().expect("readings");
    assert_eq!(reopen.case, "reopen");
    assert!(!reopen.ok);
    assert!(
        reopen.detail.contains("tool_call_update"),
        "{}",
        reopen.detail
    );
}

#[tokio::test(start_paused = true)]
async fn an_unreplayed_kind_must_be_declared() {
    let mut wires = a_full_turn(&HISTORY);
    let expect = Expect {
        unreplayed: Vec::new(),
        ..expect("0.12.0-beta.1")
    };
    let readings = over(&mut wires, &expect).await;

    let reopen = readings.last().expect("readings");
    assert!(!reopen.ok, "{readings:#?}");
    assert!(
        reopen.detail.contains("_sh.uniji/permission"),
        "{}",
        reopen.detail
    );
}

#[tokio::test(start_paused = true)]
async fn a_full_turn_passes_every_case() {
    let mut wires = a_full_turn(&HISTORY);
    let readings = over(&mut wires, &expect("0.12.0-beta.1")).await;

    let failed: Vec<&Reading> = readings.iter().filter(|reading| !reading.ok).collect();
    assert!(failed.is_empty(), "{readings:#?}");
    let cases: Vec<&str> = readings.iter().map(|reading| reading.case).collect();
    assert_eq!(cases, uniji_probe::CASES);
}

#[tokio::test(start_paused = true)]
async fn the_permission_is_answered_with_an_allow_option() {
    let mut wires = a_full_turn(&HISTORY);
    let sent = Rc::clone(&wires[1].sent);
    over(&mut wires, &expect("0.12.0-beta.1")).await;

    let answered = sent
        .borrow()
        .iter()
        .find(|request| request["method"] == "_sh.uniji/permission/respond")
        .cloned()
        .expect("_sh.uniji/permission/respond was sent");
    assert_eq!(answered["params"]["outcome"]["optionId"], "yes");
}

#[tokio::test(start_paused = true)]
async fn a_session_is_created_in_the_expected_cwd() {
    let answers = [
        ("initialize", initialized("0.12.0-beta.1")),
        (
            "session/list",
            json!({"sessions": [{"sessionId": "s1"}], "seq": 0}),
        ),
        ("session/new", json!({"sessionId": "s1"})),
        ("_sh.uniji/session/open", transcript(&[])),
    ];
    let wire = ScriptedWire::new(&answers);
    let sent = Rc::clone(&wire.sent);
    let expect = Expect {
        cwd: Some(PathBuf::from("/probe/home")),
        ..expect("0.12.0-beta.1")
    };
    let readings = over(&mut vec![wire], &expect).await;

    assert!(readings[2].ok, "{readings:?}");
    let created = sent
        .borrow()
        .iter()
        .find(|request| request["method"] == "session/new")
        .cloned()
        .expect("session/new was sent");
    assert_eq!(
        created["params"],
        json!({"cwd": "/probe/home", "_meta": {"sh.uniji/sessionNew": {"agent": "cassette"}}})
    );
}

#[tokio::test(start_paused = true)]
async fn a_wrong_upstream_version_fails_initialize_and_stops() {
    let answers = [
        ("initialize", initialized("0.11.4")),
        ("session/list", json!({"sessions": [], "seq": 0})),
    ];
    let readings = run(
        async || Ok(ScriptedWire::new(&answers)),
        &expect("0.12.0-beta.1"),
    )
    .await;

    assert_eq!(readings.len(), 1, "{readings:?}");
    assert_eq!(readings[0].case, "initialize");
    assert!(!readings[0].ok);
    assert!(
        readings[0].detail.contains("0.11.4"),
        "{}",
        readings[0].detail
    );
    assert!(
        readings[0].detail.contains("0.12.0-beta.1"),
        "{}",
        readings[0].detail
    );
}

#[tokio::test(start_paused = true)]
async fn a_case_with_no_answer_fails_naming_the_verb() {
    let answers = [("initialize", initialized("0.12.0-beta.1"))];
    let readings = run(
        async || Ok(ScriptedWire::new(&answers)),
        &expect("0.12.0-beta.1"),
    )
    .await;

    assert_eq!(readings.len(), 2, "{readings:?}");
    assert!(readings[0].ok, "{readings:?}");
    assert_eq!(readings[1].case, "list");
    assert!(!readings[1].ok);
    assert_eq!(readings[1].detail, "no answer to session/list in 10s");
}

#[test]
fn readings_serialize_one_json_object_per_line() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("readings.jsonl");
    let readings = [
        Reading {
            case: "initialize",
            ok: true,
            detail: String::new(),
        },
        Reading {
            case: "list",
            ok: false,
            detail: "no answer".into(),
        },
    ];
    write_jsonl(&path, &readings).expect("written");

    let written = std::fs::read_to_string(&path).expect("readable");
    let lines: Vec<Value> = written
        .lines()
        .map(|line| serde_json::from_str(line).expect("one object per line"))
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(
        lines[1],
        json!({"case": "list", "ok": false, "detail": "no answer"})
    );
}

#[tokio::test(start_paused = true)]
async fn a_backend_only_reached_is_asked_for_no_session() {
    let wire = ScriptedWire::new(&[
        ("initialize", initialized("1.150.0")),
        ("session/list", json!({"sessions": [], "seq": 0})),
    ]);
    let sent = Rc::clone(&wire.sent);
    let mut wire = Some(wire);

    let readings = reach(
        async || wire.take().ok_or_else(|| anyhow::anyhow!("opened twice")),
        &expect("1.150.0"),
    )
    .await;

    let cases: Vec<_> = readings.iter().map(|r| (r.case, r.ok)).collect();
    assert_eq!(cases, [("initialize", true), ("list", true)]);
    let methods: Vec<_> = sent.borrow().iter().map(|r| r["method"].clone()).collect();
    assert_eq!(methods, ["initialize", "session/list"]);
}

fn a_cancelled_turn(after_the_cancel: Vec<Value>) -> ScriptedWire {
    let mut wire = a_full_turn(&HISTORY).remove(1);
    wire.answers.remove("_sh.uniji/permission/respond");
    wire.then("session/cancel", after_the_cancel)
}

fn resolved(outcome: &Value) -> Value {
    json!({"jsonrpc": "2.0", "method": "_sh.uniji/permission/resolved", "params": {
        "sessionId": "s1", "permissionId": "p1", "outcome": outcome,
    }})
}

fn ended(stop_reason: &str) -> Value {
    let mut ended = entry(5, "_sh.uniji/turn_end");
    ended["params"]["update"]["stopReason"] = json!(stop_reason);
    ended
}

async fn cancelling(wire: ScriptedWire) -> Reading {
    let mut wire = Some(wire);
    cancel(
        async || wire.take().ok_or_else(|| anyhow::anyhow!("opened twice")),
        &expect("0.12.0-beta.1"),
    )
    .await
}

#[tokio::test(start_paused = true)]
async fn a_cancel_is_sent_with_the_permission_unanswered() {
    let wire = a_cancelled_turn(vec![
        resolved(&json!({"outcome": "cancelled"})),
        ended("cancelled"),
    ]);
    let sent = Rc::clone(&wire.sent);

    let reading = cancelling(wire).await;

    assert!(reading.ok, "{reading:?}");
    assert_eq!(reading.case, "cancel");
    let sent = sent.borrow();
    let last = sent.last().expect("frames were sent");
    assert_eq!(
        *last,
        json!({"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": "s1"}})
    );
}

#[tokio::test(start_paused = true)]
async fn a_cancel_that_changes_nothing_fails() {
    let reading = cancelling(a_cancelled_turn(Vec::new())).await;

    assert!(!reading.ok);
    assert_eq!(
        reading.detail,
        "no answer to session/cancel in 10s; permission asked: true, withdrawn: false, turn ended: false"
    );
}

#[tokio::test(start_paused = true)]
async fn a_connection_closed_by_the_cancel_is_named() {
    let mut wire = a_cancelled_turn(Vec::new());
    wire.closing = true;

    let reading = cancelling(wire).await;

    assert!(!reading.ok);
    assert!(
        reading
            .detail
            .starts_with("the connection closed before session/cancel was answered"),
        "{}",
        reading.detail
    );
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_turn_must_withdraw_its_permission_and_end_as_cancelled() {
    let withdrawn = resolved(&json!({"outcome": "cancelled"}));
    let answered = resolved(&json!({"outcome": "selected", "optionId": "yes"}));
    for (after, said) in [
        (vec![ended("cancelled")], "withdrawn: false"),
        (vec![withdrawn.clone()], "turn ended: false"),
        (vec![answered], "the permission resolved as"),
        (vec![withdrawn, ended("end_turn")], "not cancelled"),
    ] {
        let reading = cancelling(a_cancelled_turn(after)).await;

        assert!(!reading.ok, "{reading:?}");
        assert!(reading.detail.contains(said), "{}", reading.detail);
    }
}
