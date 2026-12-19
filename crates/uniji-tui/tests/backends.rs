//! Several backends: the local daemon and the declared ones, merged into one list.

use std::path::Path;
use std::sync::{Arc, Mutex};

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use uniji_client::backends::{Connectors, Declarations, LeftOut, Why, uniji};
use uniji_client::merge::BackendId;
use uniji_client::{WebSocketLink, handshake};
use uniji_config::{BackendKind, Credential, CredentialStore, UserConfig};
use uniji_daemon::testing::WebSocketDaemon;
use uniji_protocol::envelope::{Envelope, ResponsePayload};
use uniji_protocol::initialize::Implementation;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{NewSessionRequest, SessionId};
use uniji_tui::new_session::Field;
use uniji_tui::{Backends, Client, LOCAL, Shell};

use crate::daemon::{Daemon, PLAIN, start_daemon};
use crate::support::settle;

const DEVICE_TOKEN: &str = "device-token-for-the-test";

/// A machine's `[servers]` and the secrets kept for them.
pub(crate) struct Declared {
    source: String,
    credentials: CredentialStore,
    dialled: Arc<Mutex<Vec<String>>>,
    _dir: tempfile::TempDir,
}

impl Declared {
    pub(crate) fn new() -> Self {
        let dir = tempfile::tempdir().expect("a temp dir");
        Self {
            source: String::new(),
            credentials: CredentialStore::at(dir.path().join("credentials.json")),
            dialled: Arc::default(),
            _dir: dir,
        }
    }

    pub(crate) fn uniji(self, id: &str, daemon: &WebSocketDaemon) -> Self {
        self.backend(id, "uniji", &daemon.address(), "").paired(id)
    }

    fn backend(mut self, id: &str, kind: &str, address: &str, more: &str) -> Self {
        self.source = format!(
            "{}[servers.{id}]\nkind = \"{kind}\"\naddress = \"{address}\"\n{more}",
            self.source
        );
        self
    }

    fn paired(self, id: &str) -> Self {
        let credential = Credential {
            token: Some(DEVICE_TOKEN.to_string()),
            ..Credential::default()
        };
        self.credentials
            .set(id, credential)
            .expect("the credential is kept");
        self
    }

    /// What bare `uniji` hands in, its `uniji` connector noting each backend it dials.
    pub(crate) fn backends(&self) -> Backends {
        let config =
            UserConfig::parse(&self.source, Path::new("config.toml")).expect("the file parses");
        let dialled = Arc::clone(&self.dialled);
        Backends {
            declared: Declarations::read(&config.backends, &self.credentials).expect("reads"),
            connectors: Connectors::new().with(BackendKind::UNIJI, move |declared| {
                dialled
                    .lock()
                    .expect("the log is not poisoned")
                    .push(declared.id.0.clone());
                uniji(declared)
            }),
            ..Backends::default()
        }
    }

    fn dialled(&self) -> Vec<String> {
        let mut dialled = self
            .dialled
            .lock()
            .expect("the log is not poisoned")
            .clone();
        dialled.sort();
        dialled
    }
}

pub(crate) async fn remote() -> WebSocketDaemon {
    WebSocketDaemon::admitting(DEVICE_TOKEN)
        .await
        .expect("the daemon serves")
}

pub(crate) async fn remote_session(daemon: &WebSocketDaemon) -> SessionId {
    let socket = WebSocketLink::connect(&daemon.address(), Some(DEVICE_TOKEN))
        .await
        .expect("the daemon admits the token");
    let mut connection = handshake(socket, &Implementation::new("test", "0"))
        .await
        .expect("the handshake completes");
    let request = NewSessionRequest {
        cwd: Some(std::env::temp_dir()),
        ..NewSessionRequest::default()
    };
    let (id, _) = connection
        .writer
        .send(ClientRequest::NewSession(request))
        .await
        .expect("the request is sent");
    loop {
        let line = connection
            .lines
            .next_line()
            .await
            .expect("the link stays up")
            .expect("the daemon answers `session/new`");
        if let Ok(Envelope::Response {
            id: Some(answered),
            payload: ResponsePayload::Result(result),
        }) = serde_json::from_str(&line)
            && answered == id
        {
            return result["sessionId"]
                .as_str()
                .expect("a session id")
                .to_string();
        }
    }
}

pub(crate) async fn reaching(local: &Daemon, backends: Backends) -> Client {
    Client::reaching(&local.instance, &local.wanted, backends)
        .await
        .expect("the local daemon is reached")
}

pub(crate) fn listed(shell: &Shell) -> Vec<(String, SessionId)> {
    shell
        .reading()
        .rows()
        .iter()
        .map(|row| (row.key.backend.0.clone(), row.key.id.clone()))
        .collect()
}

fn offered(shell: &Shell) -> Vec<&str> {
    shell
        .reading()
        .backends
        .iter()
        .map(|backend| backend.id.0.as_str())
        .collect()
}

fn press(client: &mut Client, code: KeyCode) {
    client.press(KeyEvent::new(code, KeyModifiers::NONE));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_declared_uniji_backend_is_merged() {
    let local = start_daemon().await;
    let here = local.session(PLAIN, "notes").await;
    let desk = remote().await;
    let there = remote_session(&desk).await;
    let declared = Declared::new().uniji("desk", &desk);

    let mut client = reaching(
        &local,
        Backends {
            start_on: Some("desk".into()),
            ..declared.backends()
        },
    )
    .await;
    settle(&mut client, |shell| shell.reading().rows().len() == 2).await;

    let shell = client.shell();
    assert_eq!(
        listed(shell),
        [(LOCAL.to_string(), here), ("desk".to_string(), there)],
        "the local daemon leads, then the declared backends"
    );
    assert_eq!(shell.reading().down, []);
    assert_eq!(offered(shell), [LOCAL, "desk"]);
    assert_eq!(shell.left_out(), []);

    client.press(KeyEvent::new(KeyCode::Char('n'), KeyModifiers::CONTROL));
    let picker = client.shell().new_session().expect("the picker is open");
    assert_eq!(
        picker.backend(),
        Some(&BackendId::from("desk")),
        "a new session starts on `sessions.server`"
    );
    assert_eq!(picker.field(), Field::Backend);
    press(&mut client, KeyCode::Left);
    let picker = client.shell().new_session().expect("the picker is open");
    assert_eq!(picker.backend(), Some(&BackendId::from(LOCAL)));
    press(&mut client, KeyCode::Right);
    press(&mut client, KeyCode::Down);
    let typed = client
        .shell()
        .new_session()
        .map_or(0, |picker| picker.directory().chars().count());
    for _ in 0..typed {
        press(&mut client, KeyCode::Backspace);
    }
    for letter in std::env::temp_dir().display().to_string().chars() {
        press(&mut client, KeyCode::Char(letter));
    }
    press(&mut client, KeyCode::Enter);
    for code in [KeyCode::Char('g'), KeyCode::Char('o'), KeyCode::Enter] {
        press(&mut client, code);
    }
    settle(&mut client, |shell| {
        shell.starts().is_empty() && shell.open().is_some()
    })
    .await;

    let made = client.shell().open().expect("the new session is open");
    assert_eq!(made.key.backend, "desk".into());
    assert_eq!(client.shell().reading().rows().len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_off_backend_is_named_and_left_out() {
    let local = start_daemon().await;
    let desk = remote().await;
    let attic = remote().await;
    remote_session(&attic).await;
    let declared = Declared::new()
        .uniji("desk", &desk)
        .backend("attic", "uniji", &attic.address(), "off = true\n")
        .paired("attic")
        .backend("cellar", "uniji", "ws://127.0.0.1:9", "");

    let mut client = reaching(&local, declared.backends()).await;
    settle(&mut client, |shell| offered(shell) == [LOCAL, "desk"]).await;

    let shell = client.shell();
    assert_eq!(
        shell.left_out(),
        [
            LeftOut {
                id: "attic".into(),
                why: Why::Off
            },
            LeftOut {
                id: "cellar".into(),
                why: Why::NoCredential
            },
        ]
    );
    assert_eq!(
        declared.dialled(),
        ["desk"],
        "a backend left out is not dialled"
    );
    assert_eq!(listed(shell), [], "the off backend's session is not listed");
    assert_eq!(
        shell.reading().down,
        [],
        "a backend left out is no down link"
    );

    client.press(KeyEvent::new(KeyCode::Char('n'), KeyModifiers::CONTROL));
    let picker = client.shell().new_session().expect("the picker is open");
    let starts_on: Vec<&str> = picker
        .backends()
        .iter()
        .map(|backend| backend.id.0.as_str())
        .collect();
    assert_eq!(starts_on, [LOCAL, "desk"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn declared_backends_follow_the_local_daemon_by_id() {
    let local = start_daemon().await;
    let here = local.session(PLAIN, "notes").await;
    let desk = remote().await;
    let on_desk = remote_session(&desk).await;
    let den = remote().await;
    let on_den = remote_session(&den).await;
    let declared = Declared::new().uniji("desk", &desk).uniji("den", &den);

    let mut client = reaching(&local, declared.backends()).await;
    settle(&mut client, |shell| shell.reading().rows().len() == 3).await;

    assert_eq!(
        listed(client.shell()),
        [
            (LOCAL.to_string(), here),
            ("den".to_string(), on_den),
            ("desk".to_string(), on_desk),
        ],
        "the order the configuration holds them in"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_named_server_is_reached_alone() {
    let desk = remote().await;
    remote_session(&desk).await;
    let den = remote().await;
    let on_den = remote_session(&den).await;
    let declared = Declared::new().uniji("desk", &desk).uniji("den", &den);

    let mut client = only(&declared, "den").await.expect("den answers");
    settle(&mut client, |shell| !shell.reading().rows().is_empty()).await;

    let shell = client.shell();
    assert_eq!(listed(shell), [("den".to_string(), on_den)]);
    assert_eq!(offered(shell), ["den"]);
    assert_eq!(shell.reading().down, []);
    assert!(!shell.reading().unapplied);
    assert_eq!(declared.dialled(), ["den"], "no other server is dialled");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_named_server_that_does_not_answer_is_an_error_before_any_shell() {
    let declared = Declared::new()
        .backend("cellar", "gopher", "cellar.example", "")
        .paired("cellar");

    let error = only(&declared, "cellar").await.expect_err("not served");
    assert_eq!(format!("{error:#}"), "this build leaves out gopher servers");
}

/// What `uniji --server <id>` opens.
async fn only(declared: &Declared, id: &str) -> anyhow::Result<Client> {
    let Backends {
        declared,
        connectors,
        ..
    } = declared.backends();
    let server = declared
        .reached
        .into_iter()
        .find(|server| server.id.0 == id)
        .expect("declared");
    Client::reaching_only(server, connectors, &Implementation::new("test-client", "0")).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kind_without_a_connector_fails_naming_it() {
    let local = start_daemon().await;
    let here = local.session(PLAIN, "notes").await;
    let declared = Declared::new()
        .backend("cellar", "gopher", "cellar.example", "")
        .paired("cellar");

    let mut client = reaching(&local, declared.backends()).await;
    settle(&mut client, |shell| {
        !shell.reading().down.is_empty() && !shell.reading().rows().is_empty()
    })
    .await;

    let shell = client.shell();
    let [down] = shell.reading().down.as_slice() else {
        panic!("one link is down: {:?}", shell.reading().down);
    };
    assert_eq!(down.backend, "cellar".into());
    assert_eq!(
        down.reason.as_deref(),
        Some("this build leaves out gopher servers")
    );
    assert!(
        !down.reconnecting,
        "dialling it again would meet the same refusal"
    );
    assert_eq!(
        listed(shell),
        [(LOCAL.to_string(), here)],
        "the backends a connector serves are still read"
    );
    assert_eq!(offered(shell), [LOCAL]);
    assert_eq!(declared.dialled(), [] as [&str; 0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backend_declared_as_local_is_refused() {
    let local = start_daemon().await;
    let desk = remote().await;
    let declared = Declared::new().uniji(LOCAL, &desk);

    let refused = Client::reaching(&local.instance, &local.wanted, declared.backends())
        .await
        .expect_err("the name is the local daemon's");
    assert!(refused.to_string().contains("another id"), "{refused}");
    assert_eq!(declared.dialled(), [] as [&str; 0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backend_slow_to_answer_holds_back_no_other() {
    let local = start_daemon().await;
    let here = local.session(PLAIN, "notes").await;
    let desk = remote().await;
    let there = remote_session(&desk).await;
    let declared = Declared::new().uniji("desk", &desk);
    let (answer, answering) = tokio::sync::watch::channel(false);
    let held = Backends {
        connectors: Connectors::new().with(BackendKind::UNIJI, move |declared| {
            let mut answering = answering.clone();
            async move {
                answering.wait_for(|answering| *answering).await?;
                uniji(declared).await
            }
        }),
        ..declared.backends()
    };

    let mut client = reaching(&local, held).await;
    settle(&mut client, |shell| !shell.reading().rows().is_empty()).await;

    let shell = client.shell();
    assert_eq!(listed(shell), [(LOCAL.to_string(), here.clone())]);
    assert_eq!(shell.reading().down, [], "a first dial is silent");
    assert_eq!(
        offered(shell),
        [LOCAL],
        "no session starts on a backend that has not answered"
    );

    answer.send_replace(true);
    settle(&mut client, |shell| shell.reading().rows().len() == 2).await;
    assert_eq!(
        listed(client.shell()),
        [(LOCAL.to_string(), here), ("desk".to_string(), there)]
    );
    assert_eq!(offered(client.shell()), [LOCAL, "desk"]);
}
