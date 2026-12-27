//! The Hermes translator against the recorded tape, served as `uniji hermes` serves
//! it, for a Hermes release.

use std::io::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use uniji_hermes::testing::FakeHermes;
use uniji_hermes::{Hub, Login};
use uniji_probe::{Reading, within, write_jsonl};
use uniji_protocol::initialize::InitializeRequestExt;
use uniji_protocol::session::SessionInfo;

const TAPE: &str = include_str!("../../uniji-hermes/tests/fixtures/recorded.tape.jsonl");
const RELAY_TAPE: &str =
    include_str!("../../uniji-hermes/tests/fixtures/recorded-relay.tape.jsonl");
const USERNAME: &str = "operator";
const PASSWORD: &str = "secret";

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn connected_to(tape: &str) -> (FakeHermes, Arc<Hub>) {
    let fake = FakeHermes::start(USERNAME, PASSWORD).await;
    fake.play(tape);
    let hub = Hub::connect(Login {
        url: fake.url(),
        username: USERNAME.into(),
        password: PASSWORD.into(),
    })
    .await
    .expect("connects");
    (fake, hub)
}

async fn served(hub: Arc<Hub>) -> Client {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port");
    let port = listener.local_addr().expect("bound").port();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(uniji_server::serve::connection(
                stream,
                Arc::clone(&hub),
                None,
            ));
        }
    });
    let (client, _) = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}"))
        .await
        .expect("connects");
    client
}

/// A tape, and whether it was recorded over the socket the dashboard relays to the gateway.
struct Tape {
    text: &'static str,
    relayed: bool,
}

/// A row only the dashboard's store holds, which a relayed list must add.
const STORED_ONLY: &str = "stored-only";

const CASES: [&str; 5] = ["initialize", "list", "create", "prompt", "reopen"];

const DEADLINE: Duration = Duration::from_secs(10);

fn required(var: &str) -> String {
    std::env::var(var)
        .unwrap_or_else(|_| panic!("{var} is unset; run through `just backend-check`"))
}

struct Wire {
    client: Client,
    next_id: u64,
}

impl Wire {
    async fn send(&mut self, method: &str, params: Value) -> anyhow::Result<u64> {
        self.next_id += 1;
        let request =
            json!({"jsonrpc": "2.0", "id": self.next_id, "method": method, "params": params});
        self.client.send(Message::text(request.to_string())).await?;
        Ok(self.next_id)
    }

    async fn frame(&mut self) -> anyhow::Result<Value> {
        loop {
            match self.client.next().await {
                Some(Ok(Message::Text(text))) => return Ok(serde_json::from_str(&text)?),
                Some(Ok(_)) => {}
                _ => anyhow::bail!("the translator closed the connection"),
            }
        }
    }

    async fn call(&mut self, method: &str, params: Value) -> anyhow::Result<Value> {
        let id = self.send(method, params).await?;
        loop {
            let mut frame = self.frame().await?;
            if frame["id"] == id {
                if let Some(error) = frame.get("error") {
                    anyhow::bail!("{method} answered an error: {error}");
                }
                return Ok(frame["result"].take());
            }
        }
    }

    async fn initialize(&mut self) -> anyhow::Result<Value> {
        let params =
            serde_json::to_value(uniji_protocol::initialize::InitializeRequest::uniji_client(
                uniji_protocol::initialize::Implementation::new(
                    "uniji-probe",
                    env!("CARGO_PKG_VERSION"),
                ),
            ))?;
        self.call("initialize", params).await
    }
}

fn kind(entry: &Value) -> String {
    entry["body"]["sessionUpdate"]
        .as_str()
        .unwrap_or("none")
        .to_owned()
}

/// Each streamed entry's kind, once the turn's `_sh.uniji/turn_end` has arrived.
async fn turn(wire: &mut Wire, session: &str) -> anyhow::Result<Vec<String>> {
    let params = json!({"sessionId": session, "prompt": [{"type": "text", "text": "hello"}]});
    let prompt = wire.send("session/prompt", params).await?;
    let (mut answered, mut kinds) = (false, Vec::new());
    while !(answered
        && kinds
            .last()
            .is_some_and(|kind| kind == "_sh.uniji/turn_end"))
    {
        let frame = wire.frame().await?;
        if frame["id"] == prompt {
            if let Some(error) = frame.get("error") {
                anyhow::bail!("session/prompt answered an error: {error}");
            }
            answered = true;
        } else if frame["method"] == "session/update"
            && frame["params"]["_meta"]["sh.uniji/entry"]["op"] == "add"
        {
            let entry = json!({"id": frame["params"]["_meta"]["sh.uniji/entry"]["id"], "body": frame["params"]["update"]});
            kinds.push(kind(&entry));
        }
    }
    Ok(kinds)
}

fn summary(kinds: &[String]) -> Result<String, String> {
    let count = |wanted: &str| kinds.iter().filter(|kind| *kind == wanted).count();
    let detail = format!(
        "{} entries, {} agent messages, {} tool calls",
        kinds.len(),
        count("agent_message"),
        count("tool_call_update")
    );
    if count("agent_message") > 0 && count("tool_call_update") > 0 {
        Ok(detail)
    } else {
        Err(format!("expected agent text and a tool call; got {detail}"))
    }
}

/// Runs the cases in order and stops at the first that fails, so a case that
/// never ran has no reading.
async fn scenario(readings: &mut Vec<Reading>, tape: &Tape) -> Option<()> {
    let tape_version = version_of(tape.text);
    let mut record = |case: &'static str, outcome: Result<String, String>| {
        let ok = outcome.is_ok();
        let detail = outcome.unwrap_or_else(|error| error);
        readings.push(Reading { case, ok, detail });
        ok.then_some(())
    };
    let (fake, hub) = connected_to(tape.text).await;
    // The tape's first session is its resumed one; the todo turn runs in the
    // second it created, its fourth prompt.
    fake.skip("session.create", 1);
    fake.skip("prompt.submit", 3);
    if tape.relayed {
        fake.list_rest(vec![json!({
            "id": STORED_ONLY,
            "cwd": "/Users/demo",
            "last_active": 1_793_000_000.25,
            "message_count": 4,
        })]);
    }

    let mut wire = Wire {
        client: served(hub.clone()).await,
        next_id: 0,
    };
    record(
        "initialize",
        within(DEADLINE, "initialize", wire.initialize())
            .await
            .map(|_| format!("tape recorded on Hermes {tape_version}")),
    )?;
    record(
        "list",
        within(
            DEADLINE,
            "session/list",
            wire.call("session/list", json!({})),
        )
        .await
        .and_then(|result| {
            let rows = result["sessions"]
                .as_array()
                .ok_or("session/list answered no sessions array")?;
            if tape.relayed && !rows.iter().any(|row| row["sessionId"] == STORED_ONLY) {
                return Err(format!(
                    "the relayed list left out the stored row: {rows:?}"
                ));
            }
            Ok(format!("{} sessions", rows.len()))
        }),
    )?;
    let created = within(DEADLINE, "session/new", wire.call("session/new", json!({})))
        .await
        .and_then(|result| {
            result["sessionId"]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| "session/new answered no sessionId".into())
        });
    record("create", created.clone())?;
    let session = created.ok()?;
    let streamed = within(DEADLINE, "the turn", turn(&mut wire, &session)).await;
    record("prompt", streamed.clone().and_then(|kinds| summary(&kinds)))?;
    let streamed = streamed.ok()?;

    drop(hub);
    record("reopen", reopened(&fake, &session, &streamed).await)
}

/// The session reopened through a fresh translator, which reads it back from the
/// tape's resume rather than from what it streamed.
async fn reopened(fake: &FakeHermes, session: &str, streamed: &[String]) -> Result<String, String> {
    // The tape's third resume is its plan session's.
    fake.skip("session.resume", 2);
    let opened = within(DEADLINE, "reopening the session", async {
        let hub = Hub::connect(Login {
            url: fake.url(),
            username: USERNAME.into(),
            password: PASSWORD.into(),
        })
        .await?;
        let mut fresh = Wire {
            client: served(hub).await,
            next_id: 0,
        };
        fresh.initialize().await?;
        fresh
            .call("_sh.uniji/session/open", json!({"sessionId": session}))
            .await
    })
    .await?;
    let history: Vec<String> = opened["transcript"]
        .as_array()
        .ok_or("session/open answered no transcript")?
        .iter()
        .map(kind)
        .collect();
    let projected = fake.requests().iter().any(|request| {
        request["method"] == "session.resume" && request["params"]["display_projection"] == true
    });
    if !projected {
        return Err("no resume asked for display_projection".into());
    }
    if !history.iter().any(|kind| kind == "user_message") {
        return Err(format!("history holds no prompt: {history:?}"));
    }
    // A plan read back from the store follows the reply: no stored row places it.
    let sorted = |kinds: &[String]| {
        let mut kinds = kinds.to_vec();
        kinds.sort();
        kinds
    };
    let tail = &history[history.len().saturating_sub(streamed.len())..];
    if sorted(tail) == sorted(streamed) {
        Ok(format!("{} entries in history", history.len()))
    } else {
        Err(format!(
            "history ends {tail:?}, but the turn streamed {streamed:?}"
        ))
    }
}

fn version_of(tape: &str) -> String {
    let header: Value =
        serde_json::from_str(tape.lines().next().expect("a header")).expect("a tape header");
    header["hermes"].as_str().unwrap_or("unknown").to_string()
}

/// Each case read on both tapes, the dashboard's own socket and the gateway's relayed
/// one: it passes only where both did.
fn joined(in_process: &[Reading], relayed: &[Reading]) -> Vec<Reading> {
    let read = |readings: &[Reading], case: &str| {
        readings
            .iter()
            .find(|reading| reading.case == case)
            .map_or((false, "not run".to_string()), |reading| {
                (reading.ok, reading.detail.clone())
            })
    };
    CASES
        .iter()
        .filter(|case| {
            [in_process, relayed]
                .iter()
                .any(|readings| readings.iter().any(|reading| reading.case == **case))
        })
        .map(|case| {
            let (local_ok, local) = read(in_process, case);
            let (relay_ok, relay) = read(relayed, case);
            Reading {
                case,
                ok: local_ok && relay_ok,
                detail: format!("in-process: {local}; relayed: {relay}"),
            }
        })
        .collect()
}

#[tokio::test]
#[ignore = "writes a report's readings; run through just backend-check"]
async fn hermes_upgrade_probe() {
    let results = PathBuf::from(required("UNIJI_PROBE_RESULTS"));
    let (mut in_process, mut relayed) = (Vec::new(), Vec::new());
    let local = Tape {
        text: TAPE,
        relayed: false,
    };
    let relay = Tape {
        text: RELAY_TAPE,
        relayed: true,
    };
    let _ = scenario(&mut in_process, &local).await;
    let _ = scenario(&mut relayed, &relay).await;
    let readings = joined(&in_process, &relayed);
    write_jsonl(&results, &readings).expect("results written");

    let failed: Vec<&str> = CASES
        .iter()
        .copied()
        .filter(|case| {
            !readings
                .iter()
                .any(|reading| reading.case == *case && reading.ok)
        })
        .collect();
    assert!(
        failed.is_empty(),
        "failed or absent: {failed:?}\n{readings:#?}"
    );
}

/// Ordinary sessions the live step opens, newest first, beside every bot chat.
const RECENT: usize = 5;

const LIVE_DEADLINE: Duration = Duration::from_secs(60);

/// What the live step must never send: it reads a dashboard in use.
const WRITES: [&str; 3] = ["prompt.submit", "session.create", "session.archive"];

/// One opened session's entry counts. Red when it holds tool calls and neither a prompt nor a
/// reply, which is how a relayed resume read without its rendered rows looks.
fn judged(row: &Value, bot: bool, kinds: &[String]) -> Value {
    let count = |wanted: fn(&str) -> bool| kinds.iter().filter(|kind| wanted(kind)).count();
    let user = count(|kind| kind == "user_message");
    let agent = count(|kind| kind == "agent_message");
    let tool = count(|kind| kind.starts_with("tool_call"));
    let ok = tool == 0 || user + agent > 0;
    let detail = if ok {
        String::new()
    } else {
        format!("{tool} tool calls but no prompt or reply")
    };
    json!({
        "session": row["sessionId"], "title": row["title"], "bot": bot,
        "user": user, "agent": agent, "tool": tool, "ok": ok, "detail": detail,
    })
}

fn is_bot(row: &Value) -> bool {
    serde_json::from_value::<SessionInfo>(row.clone())
        .is_ok_and(|info| uniji_server::bot::of(&info).is_some())
}

/// Lists, then opens the newest ordinary sessions and every bot chat whole, reading only.
async fn walk(hub: Arc<Hub>) -> anyhow::Result<Vec<Value>> {
    let mut wire = Wire {
        client: served(hub).await,
        next_id: 0,
    };
    wire.initialize().await?;
    let listed = wire.call("session/list", json!({})).await?;
    let rows = listed["sessions"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("session/list answered no sessions array"))?;
    let chosen = rows
        .iter()
        .filter(|row| !is_bot(row))
        .take(RECENT)
        .map(|row| (row, false))
        .chain(rows.iter().filter(|row| is_bot(row)).map(|row| (row, true)));
    let mut opened = Vec::new();
    for (row, bot) in chosen {
        let params = json!({"sessionId": row["sessionId"]});
        let transcript = within(
            LIVE_DEADLINE,
            "_sh.uniji/session/open",
            wire.call("_sh.uniji/session/open", params),
        )
        .await
        .and_then(|mut open| match open["transcript"].take() {
            Value::Array(entries) => Ok(entries),
            _ => Err("_sh.uniji/session/open answered no transcript".to_string()),
        });
        let reading = match transcript {
            Ok(entries) => {
                let kinds: Vec<String> = entries.iter().map(kind).collect();
                judged(row, bot, &kinds)
            }
            Err(error) => json!({
                "session": row["sessionId"], "title": row["title"], "bot": bot,
                "ok": false, "detail": error,
            }),
        };
        opened.push(reading);
    }
    Ok(opened)
}

#[tokio::test]
#[ignore = "reads the running dashboard; run through just backend-check"]
async fn hermes_live_probe() {
    let results = PathBuf::from(required("UNIJI_PROBE_LIVE_RESULTS"));
    let password = std::fs::read_to_string(required("UNIJI_HERMES_LIVE_PASSWORD_FILE"))
        .expect("the dashboard password file")
        .trim()
        .to_string();
    let login = Login {
        url: uniji_hermes::login::dashboard_url(&required("UNIJI_HERMES_LIVE_URL")),
        username: required("UNIJI_HERMES_LIVE_USERNAME"),
        password,
    };
    let readings = match within(LIVE_DEADLINE, "connecting", Hub::connect(login)).await {
        Ok(hub) => walk(hub)
            .await
            .unwrap_or_else(|error| vec![json!({"ok": false, "detail": format!("{error:#}")})]),
        Err(error) => vec![json!({"ok": false, "detail": error})],
    };
    let mut file = std::fs::File::create(&results).expect("results created");
    for reading in &readings {
        writeln!(file, "{reading}").expect("results written");
    }
    let red: Vec<&Value> = readings.iter().filter(|r| r["ok"] != true).collect();
    assert!(red.is_empty(), "red: {red:#?}");
}

#[tokio::test]
async fn the_live_walk_opens_sessions_and_writes_nothing() {
    let (fake, hub) = connected_to(RELAY_TAPE).await;

    let opened = walk(hub).await.expect("walked");

    assert!(
        opened
            .iter()
            .any(|reading| reading["ok"] == true && reading["user"] == 1 && reading["agent"] == 1),
        "no session opened with its transcript: {opened:#?}"
    );
    let methods: Vec<Value> = fake
        .requests()
        .iter()
        .map(|request| request["method"].clone())
        .collect();
    for write in WRITES {
        assert!(
            !methods.contains(&json!(write)),
            "sent {write}: {methods:?}"
        );
    }
    assert!(fake.patches().is_empty(), "patched {:?}", fake.patches());
    assert!(
        fake.companion_calls().is_empty(),
        "called the plugin: {:?}",
        fake.companion_calls()
    );
}

#[test]
fn tool_calls_without_a_prompt_or_reply_are_red() {
    let row = json!({"sessionId": "s", "title": "t"});
    let kinds = |list: &[&str]| list.iter().map(ToString::to_string).collect::<Vec<_>>();

    assert_eq!(
        judged(&row, false, &kinds(&["tool_call", "tool_call_update"]))["ok"],
        false
    );
    assert_eq!(
        judged(&row, false, &kinds(&["tool_call", "agent_message"]))["ok"],
        true
    );
    assert_eq!(
        judged(&row, true, &kinds(&["user_message", "tool_call"]))["ok"],
        true
    );
    assert_eq!(judged(&row, false, &kinds(&[]))["ok"], true);
}
