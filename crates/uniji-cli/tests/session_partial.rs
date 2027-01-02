//! `uniji session` verbs while a server the daemon relays has not answered yet.

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::time::Instant;

use crate::common::{self, TestDaemon, stub};

use uniji_cli::exit::code_of;
use uniji_cli::session::{self, Filters, Until, Which};
use uniji_client::{ChannelLink, Incoming, LineSink, LineSource, Link, handshake};
use uniji_daemon::testing::{Altered, SLOW, relay_daemons_altered};
use uniji_protocol::initialize::{Implementation, protocol_version};

/// What `uniji docs session list` promises a listing ends within.
const BOUND: Duration = Duration::from_secs(20);

const FIRST_ANSWER: Duration = Duration::from_secs(2);

/// A daemon holding the session `near`, relaying as `remote` one that holds `far`.
struct Relayed {
    hub: TestDaemon,
    near: String,
    far: String,
    _remote: TestDaemon,
    dir: tempfile::TempDir,
}

impl Relayed {
    /// Time is paused once the sessions are made, so a wait costs the test none.
    async fn over(altered: Altered) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let remote = common::start_daemon(stub("far", None)).await;
        let far = started(&remote, dir.path()).await;
        let hub = common::start_daemon(stub("near", None)).await;
        let near = started(&hub, dir.path()).await;
        relay_daemons_altered(
            &hub.state,
            &[("remote", None, Arc::clone(&remote.state))],
            &dir.path().join("tokens.json"),
            altered,
        );
        tokio::time::pause();
        Self {
            hub,
            near,
            far,
            _remote: remote,
            dir,
        }
    }

    async fn show(&self, id: &str) -> anyhow::Result<()> {
        let which = Which::Id(id.to_string());
        let socket = self.hub.instance.socket();
        session::show(&socket, &which, &|_| None, true, &mut Vec::new()).await
    }

    async fn wait(&self, id: &str) -> anyhow::Result<()> {
        let socket = self.hub.instance.socket();
        session::wait(&socket, id, Until::Idle, None, true, &mut Vec::new()).await
    }
}

async fn started(daemon: &TestDaemon, cwd: &Path) -> String {
    let mut out = Vec::new();
    let request = session::StartRequest {
        cwd: cwd.to_path_buf(),
        ..session::StartRequest::default()
    };
    session::start(
        &daemon.instance,
        &daemon.wanted,
        request,
        &|_| None,
        false,
        &mut out,
    )
    .await
    .expect("started");
    String::from_utf8(out).expect("UTF-8").trim().to_string()
}

/// What `session list` prints, and what it says on standard error.
async fn list(socket: &Path, json: bool) -> (String, String) {
    let (mut out, mut said) = (Vec::new(), Vec::new());
    session::list(socket, &Filters::default(), json, &mut out, &mut said)
        .await
        .expect("a list with a server left out succeeds");
    let text = |bytes| String::from_utf8(bytes).expect("UTF-8");
    (text(out), text(said))
}

#[tokio::test]
async fn a_list_holds_the_sessions_of_a_server_that_answers_after_the_first_one() {
    let relayed = Relayed::over(Altered::ListsSlow).await;

    let (out, said) = list(&relayed.hub.instance.socket(), false).await;

    assert!(out.contains(&relayed.near), "{out}");
    assert!(out.contains(&relayed.far), "{out}");
    assert_eq!(said, "");
}

#[tokio::test]
async fn a_list_ends_without_a_server_that_never_answers_and_names_it() {
    ends_without_the_server(&Relayed::over(Altered::ListsUnanswered).await).await;
}

#[tokio::test]
async fn a_list_ends_without_a_server_that_never_greets_and_names_it() {
    ends_without_the_server(&Relayed::over(Altered::Silent).await).await;
}

async fn ends_without_the_server(relayed: &Relayed) {
    for json in [false, true] {
        let asked = Instant::now();
        let (out, said) = list(&relayed.hub.instance.socket(), json).await;

        assert!(asked.elapsed() <= BOUND, "{:?}", asked.elapsed());
        assert!(out.contains(&relayed.near), "{out}");
        assert!(said.contains("remote"), "{said}");
        if json {
            let printed: serde_json::Value = serde_json::from_str(&out).expect("one document");
            let members: Vec<_> = printed.as_object().expect("an object").keys().collect();
            assert_eq!(members, ["sessions"]);
        }
    }
}

#[tokio::test]
async fn a_list_keeps_its_first_answer_when_the_next_never_comes() {
    let relayed = Relayed::over(Altered::ListedInPart).await;
    let socket = relayed.dir.path().join("front.sock");
    answering_first_lists_only(&socket, relayed.hub.instance.socket());

    let asked = Instant::now();
    let (out, said) = list(&socket, false).await;

    assert!(asked.elapsed() <= BOUND, "{:?}", asked.elapsed());
    assert!(out.contains(&relayed.near), "{out}");
    assert!(said.contains("remote"), "{said}");
}

/// A socket in front of `daemon` that loses every list asked for whole.
fn answering_first_lists_only(socket: &Path, daemon: PathBuf) {
    let listener = tokio::net::UnixListener::bind(socket).expect("binds");
    tokio::spawn(async move {
        let (client, _) = listener.accept().await.expect("a client connects");
        let upstream = tokio::net::UnixStream::connect(&daemon)
            .await
            .expect("the daemon accepts");
        let (asking, mut answered) = client.into_split();
        let (mut answering, mut asked) = upstream.into_split();
        tokio::spawn(async move { tokio::io::copy(&mut answering, &mut answered).await });
        let mut lines = BufReader::new(asking).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if !line.contains("\"reread\":true") {
                let sent = asked.write_all(format!("{line}\n").as_bytes()).await;
                sent.expect("the daemon reads");
            }
        }
    });
}

#[tokio::test]
async fn a_verb_reaches_a_session_of_a_server_that_answers_late() {
    let relayed = Relayed::over(Altered::ListsSlow).await;

    let asked = Instant::now();
    relayed.show(&relayed.far).await.expect("shown");
    assert!(asked.elapsed() >= SLOW, "{:?}", asked.elapsed());
    relayed.wait(&relayed.far).await.expect("idle");
}

#[tokio::test]
async fn a_verb_whose_session_the_first_answer_holds_does_not_wait_for_the_rest() {
    let relayed = Relayed::over(Altered::ListsUnanswered).await;

    for verb in ["show", "wait"] {
        let asked = Instant::now();
        let ran = match verb {
            "show" => relayed.show(&relayed.near).await,
            _ => relayed.wait(&relayed.near).await,
        };
        ran.expect("found");
        let took = asked.elapsed();
        assert!(
            took < FIRST_ANSWER + Duration::from_secs(1),
            "{verb}: {took:?}"
        );
    }
}

#[tokio::test]
async fn the_sessions_a_plugin_reads_do_not_wait_for_a_relayed_server() {
    let relayed = Relayed::over(Altered::ListsUnanswered).await;

    let asked = Instant::now();
    let rows = session::every(&relayed.hub.instance.socket()).await;
    let rows = rows.expect("listed");

    assert!(rows.iter().any(|row| row.id == relayed.near));
    let took = asked.elapsed();
    assert!(took < FIRST_ANSWER + Duration::from_secs(1), "{took:?}");
}

#[tokio::test]
async fn a_verb_on_a_session_nobody_lists_names_the_server_that_did_not_answer() {
    let relayed = Relayed::over(Altered::ListsUnanswered).await;

    for refused in [relayed.show("nobody").await, relayed.wait("nobody").await] {
        let refused = refused.expect_err("no such session");
        assert_eq!(code_of(&refused), 10);
        let said = format!("{refused:#}");
        assert!(said.contains("no session nobody"), "{said}");
        assert!(said.contains("remote"), "{said}");
    }
}

#[tokio::test]
async fn a_link_lost_while_the_rest_is_awaited_fails_the_list() {
    let (near, far) = ChannelLink::pair();
    tokio::spawn(serving_one_partial_list(far));
    let client = Implementation::new("test-client", "0");
    let connection = handshake(Breaking(near), &client).await.expect("greeted");

    let (mut out, mut said) = (Vec::new(), Vec::new());
    let lost = session::list_on(connection, &Filters::default(), false, &mut out, &mut said).await;

    let lost = lost.expect_err("the link is gone");
    assert_eq!(code_of(&lost), 3, "{lost:#}");
    assert!(format!("{lost:#}").contains(BROKEN), "{lost:#}");
    assert_eq!(String::from_utf8(out).expect("UTF-8"), "");
}

const BROKEN: &str = "the link broke";

/// Answers the handshake and a first list, then closes when it is asked for the whole one.
async fn serving_one_partial_list(server: ChannelLink) {
    let (mut answers, mut asked) = Link::split(Box::new(server));
    for result in [
        json!({"protocolVersion": 2, "info": {"name": "far", "version": "1"},
            "_meta": {"sh.uniji/initialize": {"profile": "client", "version": protocol_version()}}, "capabilities": {}}),
        json!({"sessions": [], "_meta": {"sh.uniji/sessionList": {"seq": 0, "partial": true}}}),
    ] {
        let Incoming::Line(line) = asked.next_incoming().await else {
            return;
        };
        let request: Value = serde_json::from_str(&line).expect("a request");
        let answer = json!({"jsonrpc": "2.0", "id": request["id"], "result": result});
        let sent = answers.send_line(&answer.to_string()).await;
        sent.expect("the client reads");
    }
    asked.next_incoming().await;
}

/// A link whose close carries a reason, as an SSH one's does.
struct Breaking(ChannelLink);

impl Link for Breaking {
    fn split(self: Box<Self>) -> (Box<dyn LineSink>, Box<dyn LineSource>) {
        let (sink, source) = Box::new(self.0).split();
        (sink, Box::new(BreakingSource(source)))
    }
}

#[derive(Debug)]
struct BreakingSource(Box<dyn LineSource>);

impl LineSource for BreakingSource {
    fn next_incoming(&mut self) -> Pin<Box<dyn Future<Output = Incoming> + Send + '_>> {
        Box::pin(async {
            match self.0.next_incoming().await {
                Incoming::Closed { .. } => Incoming::Closed {
                    reason: Some(BROKEN.to_string()),
                },
                incoming => incoming,
            }
        })
    }
}
