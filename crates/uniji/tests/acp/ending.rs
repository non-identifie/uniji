//! How the bridge ends, and what it says on stderr of what it drops.

use super::*;

/// Stands between the bridge and the fixture's daemon: it loses the daemon's lines `loses` names,
/// adds lines of its own, and hangs up when dropped.
pub(super) struct Wiretap {
    data: PathBuf,
    adds: tokio::sync::mpsc::UnboundedSender<String>,
    held: Arc<Held>,
    _relaying: JoinSet<()>,
}

/// Stops the bridge's lines at the first naming `method`, until released.
#[derive(Default)]
struct Held {
    method: std::sync::Mutex<Option<&'static str>>,
    reached: tokio::sync::Notify,
    released: tokio::sync::Notify,
}

impl Held {
    async fn pass(&self, line: &str) {
        let held = self
            .method
            .lock()
            .expect("unpoisoned")
            .take_if(|method| line.contains(&format!("\"{method}\"")));
        if held.is_some() {
            self.reached.notify_one();
            self.released.notified().await;
        }
    }
}

impl Wiretap {
    pub(super) fn hold(&self, method: &'static str) {
        *self.held.method.lock().expect("unpoisoned") = Some(method);
    }

    pub(super) async fn reached(&self) {
        tokio::time::timeout(WITHIN, self.held.reached.notified())
            .await
            .expect("the held line in time");
    }

    pub(super) fn release(&self) {
        self.held.released.notify_one();
    }

    pub(super) fn on(
        fixture: &Fixture,
        mut loses: impl FnMut(&Value) -> bool + Send + 'static,
    ) -> Self {
        let instance = uniji_config::Instance::at(fixture.home.path().join("tapped"));
        std::fs::create_dir_all(instance.data_dir()).expect("a data dir");
        let listener = UnixListener::bind(instance.socket()).expect("binds");
        let daemon = uniji_config::Instance::at(&fixture.data).socket();
        let (adds, mut added) = tokio::sync::mpsc::unbounded_channel::<String>();
        let held = Arc::new(Held::default());
        let holding = Arc::clone(&held);
        let mut relaying = JoinSet::new();
        relaying.spawn(async move {
            let (bridge, _) = listener.accept().await.expect("accepts");
            let daemon = UnixStream::connect(daemon).await.expect("dials the daemon");
            let (from_bridge, mut to_bridge) = bridge.into_split();
            let (from_daemon, mut to_daemon) = daemon.into_split();
            let mut lines = BufReader::new(from_daemon).lines();
            let requests = async {
                let mut lines = BufReader::new(from_bridge).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    holding.pass(&line).await;
                    let line = format!("{line}\n");
                    if to_daemon.write_all(line.as_bytes()).await.is_err() {
                        return;
                    }
                }
            };
            let answers = async {
                loop {
                    let line = tokio::select! {
                        line = lines.next_line() => line.expect("reads").expect("the daemon is up"),
                        Some(line) = added.recv() => line,
                    };
                    if serde_json::from_str(&line).is_ok_and(|message| loses(&message)) {
                        continue;
                    }
                    if to_bridge
                        .write_all(format!("{line}\n").as_bytes())
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            };
            tokio::select! {
                () = requests => {}
                () = answers => {}
            }
        });
        Self {
            data: instance.data_dir().to_path_buf(),
            adds,
            held,
            _relaying: relaying,
        }
    }

    pub(super) fn bridge(&self, fixture: &Fixture) -> Child {
        bridge(fixture.home.path(), &self.data)
    }

    pub(super) fn add(&self, line: impl std::fmt::Display) {
        self.adds.send(line.to_string()).expect("relaying");
    }
}

fn stderr(child: &mut Child) -> Lines<BufReader<tokio::process::ChildStderr>> {
    BufReader::new(child.stderr.take().expect("piped")).lines()
}

async fn next_error(errors: &mut Lines<BufReader<tokio::process::ChildStderr>>) -> String {
    tokio::time::timeout(WITHIN, errors.next_line())
        .await
        .expect("a line on stderr in time")
        .expect("reads")
        .expect("stderr is open")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_that_closes_ends_the_bridge_with_the_reason() {
    let fixture = Fixture::new().await;
    let tap = Wiretap::on(&fixture, |_| false);
    let mut child = tap.bridge(&fixture);
    let mut errors = stderr(&mut child);
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    new_session(&fixture, &mut editor).await;

    tap.add(json!({"jsonrpc": "2.0", "method": "_sh.uniji/server/stopping", "params": {}}));
    tap.add("{the last line");
    let said = next_error(&mut errors).await;
    assert!(said.contains("dropped a line from the daemon"), "{said}");
    drop(tap);
    let status = tokio::time::timeout(WITHIN, child.wait())
        .await
        .expect("uniji acp exits")
        .expect("waits");
    assert_eq!(status.code(), Some(3), "{status}");
    let said = next_error(&mut errors).await;
    assert!(
        said.contains("the Uniji daemon closed the connection: it is stopping"),
        "{said}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_editor_that_closes_its_end_ends_the_bridge_in_silence() {
    let fixture = Fixture::running(asking_stub_runner(
        "stub",
        PermissionLog::new(),
        StubProposal::default(),
    ))
    .await;
    let mut child = fixture.bridge();
    let mut errors = stderr(&mut child);
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    let session = new_session(&fixture, &mut editor).await;
    prompt(&mut editor, &session).await;
    editor.asked("session/request_permission").await;

    drop(editor);
    let status = tokio::time::timeout(WITHIN, child.wait())
        .await
        .expect("uniji acp exits")
        .expect("waits");
    assert!(status.success(), "{status}");
    assert_eq!(errors.next_line().await.expect("reads"), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_line_or_question_the_bridge_cannot_read_is_named_on_stderr() {
    let fixture = Fixture::new().await;
    let tap = Wiretap::on(&fixture, |_| false);
    let mut child = tap.bridge(&fixture);
    let mut errors = stderr(&mut child);
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    let session = new_session(&fixture, &mut editor).await;

    tap.add("{not json");
    let said = next_error(&mut errors).await;
    assert!(said.contains("dropped a line from the daemon"), "{said}");

    tap.add(
        json!({"jsonrpc": "2.0", "id": "ask-1", "method": "session/request_permission",
        "params": {"sessionId": session, "title": "Run it", "options": [
            {"optionId": "allow", "name": "Allow", "kind": "allow_once"}
        ]}}),
    );
    let said = next_error(&mut errors).await;
    assert!(
        said.contains("dropped a session/request_permission"),
        "{said}"
    );

    editor.call("session/list", json!({})).await;
}

/// The question stays with the daemon, which another client may still answer.
#[tokio::test(flavor = "multi_thread")]
async fn an_editors_error_to_a_question_is_named_on_stderr() {
    let log = PermissionLog::new();
    let fixture = Fixture::running(asking_stub_runner(
        "stub",
        log.clone(),
        StubProposal::default(),
    ))
    .await;
    let mut child = fixture.bridge();
    let mut errors = stderr(&mut child);
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    let session = new_session(&fixture, &mut editor).await;
    let turn = prompt(&mut editor, &session).await;
    let asked = editor.asked("session/request_permission").await;
    editor
        .write(&json!({"jsonrpc": "2.0", "id": asked["id"],
            "error": {"code": -32603, "message": "no window",
                "data": {"details": "to ask in"}}}))
        .await;
    let said = next_error(&mut errors).await;
    assert!(
        said.contains("session/request_permission")
            && said.contains("no window")
            && said.contains("to ask in"),
        "{said}"
    );

    let (_other, mut other) = another_editor(&fixture).await;
    let loading = other.send("session/load", load(&fixture, &session)).await;
    other.until(&loading).await;
    let pending = other.asked("session/request_permission").await;
    other
        .answer(
            &pending,
            json!({"outcome": {"outcome": "selected", "optionId": "allow"}}),
        )
        .await;
    let answer = loop {
        let message = editor.next().await;
        if message["id"] == turn.as_str() {
            break message;
        }
    };
    assert_eq!(answer["result"]["stopReason"], "end_turn", "{answer}");
}
