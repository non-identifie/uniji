//! What bare `uniji` hands the terminal client: the declared backends, and the
//! connectors this build has.

use std::path::Path;

use uniji_cli::tui;
use uniji_client::backends::{LeftOut, Why};
use uniji_config::{BackendKind, Credential, CredentialStore, UserConfig};

const DECLARED: &str = "\
[sessions]
server = \"desk\"
[servers.desk]
kind = \"uniji\"
address = \"wss://desk.example\"
[servers.den]
kind = \"uniji\"
address = \"wss://den.example\"
[servers.attic]
kind = \"uniji\"
address = \"wss://attic.example\"
off = true
[servers.cellar]
kind = \"uniji\"
address = \"wss://cellar.example\"
";

fn config(source: &str) -> UserConfig {
    UserConfig::parse(source, Path::new("config.toml")).expect("the file parses")
}

fn translator() -> tui::Translator {
    tui::Translator {
        program: "/nonexistent/uniji-translator".into(),
        data_dir: "/nonexistent".into(),
        open_within: None,
    }
}

fn kinds() -> Vec<uniji_cli::ServerKind> {
    vec![
        uniji_cli::ServerKind::uniji(),
        uniji_cli::ServerKind {
            name: "translated",
            connect: Some(|translator, _| {
                let link = translator.spawn(translator.command("translated"));
                Box::pin(std::future::ready(link))
            }),
            read_address: None,
            login: None,
            translator_dir: Some("translated"),
            keys: &[],
            session_tools: None,
            recognise: None,
            present: None,
            relayed_by_default: false,
        },
        uniji_cli::ServerKind::ssh(),
    ]
}

fn paired(ids: &[&str]) -> (tempfile::TempDir, CredentialStore) {
    let dir = tempfile::tempdir().expect("a temp dir");
    let credentials = CredentialStore::at(dir.path().join("credentials.json"));
    for id in ids {
        let credential = Credential {
            token: Some("a-device-token".to_string()),
            ..Credential::default()
        };
        credentials.set(id, credential).expect("kept");
    }
    (dir, credentials)
}

#[test]
fn every_declared_backend_is_handed_in() {
    let (_dir, credentials) = paired(&["desk", "den", "attic"]);

    let backends =
        tui::backends(&config(DECLARED), &credentials, &translator(), &kinds()).expect("reads");

    let reached: Vec<&str> = backends
        .declared
        .reached
        .iter()
        .map(|backend| backend.id.0.as_str())
        .collect();
    assert_eq!(reached, ["den", "desk"]);
    assert_eq!(
        backends.declared.left_out,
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
    assert_eq!(backends.start_on, Some("desk".into()));
    assert!(backends.connectors.serves(&BackendKind::UNIJI));
}

#[test]
fn a_session_server_the_client_cannot_reach_is_refused() {
    let (_dir, credentials) = paired(&["desk", "attic"]);
    let starts_on_off = DECLARED.replace("server = \"desk\"", "server = \"attic\"");
    let error = tui::backends(
        &config(&starts_on_off),
        &credentials,
        &translator(),
        &kinds(),
    )
    .expect_err("refused");
    assert!(error.to_string().contains("server attic is off"), "{error}");
}

#[test]
fn a_named_server_is_the_declared_one_before_a_host_of_that_name() {
    let (_dir, credentials) = paired(&["desk"]);
    let named = |named: &str| tui::named_server(&config(DECLARED), named, &credentials);

    let desk = named("desk").expect("declared");
    assert_eq!(desk.id, "desk".into());
    assert_eq!(desk.backend.kind, BackendKind::UNIJI);
    assert_eq!(desk.backend.address, "wss://desk.example");
    assert_eq!(desk.credential.token.as_deref(), Some("a-device-token"));

    let off = named("attic").expect_err("off");
    assert!(off.to_string().contains("server attic is off"), "{off}");
    let unpaired = named("cellar").expect_err("no credential");
    assert!(
        unpaired.to_string().contains("uniji server add"),
        "{unpaired}"
    );
}

#[test]
fn a_named_server_that_is_not_declared_is_an_ssh_host() {
    let (_dir, credentials) = paired(&[]);
    for host in ["ssh://user@host:2222", "user@host", "server"] {
        let server = tui::named_server(&config(DECLARED), host, &credentials).expect("a host");
        assert_eq!(server.id, host.into());
        assert_eq!(server.backend.kind, BackendKind::SSH);
        assert_eq!(server.backend.address, host);
        assert_eq!(server.credential, Credential::default());
    }
}

#[test]
fn a_named_server_ssh_could_not_take_is_refused() {
    let (_dir, credentials) = paired(&[]);
    let refused = |named: &str| {
        tui::named_server(&config(DECLARED), named, &credentials)
            .expect_err("refused")
            .to_string()
    };

    for address in [
        "wss://server.example",
        "ws://127.0.0.1:8450",
        "https://server",
        "SSH://server",
    ] {
        let said = refused(address);
        assert!(said.contains("uniji server add"), "{said}");
        assert!(said.contains("ssh://"), "{said}");
    }
    for option in ["-oProxyCommand=touch /tmp/x", "", " "] {
        assert!(refused(option).contains("names no host"), "{option:?}");
    }
    assert!(refused("local").contains("this instance's own daemon"));
    let declared_local = config("[servers.local]\nkind = \"ssh\"\naddress = \"server\"\n");
    let taken = tui::named_server(&declared_local, "local", &credentials).expect_err("reserved");
    assert!(taken.to_string().contains("another id"), "{taken}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_declared_translator_backend_fails_at_connect_naming_the_translator() {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use uniji_daemon::proxy::TraceLog;
    use uniji_daemon::testing::stub_runner;

    let spawns = Arc::new(AtomicUsize::new(0));
    let daemon =
        crate::common::start_daemon(stub_runner("stub-session", None, TraceLog::new(), spawns))
            .await;
    let declared = config("[servers.desk]\nkind = \"translated\"\naddress = \"desk.example\"\n");
    let credentials = daemon.instance.credentials();
    let secret = Credential {
        password: Some("a-password".to_string()),
        ..Credential::default()
    };
    credentials.set("desk", secret).expect("kept");
    let backends = tui::backends(&declared, &credentials, &translator(), &kinds()).expect("reads");
    assert!(
        backends
            .connectors
            .serves(&BackendKind::named("translated"))
    );

    let mut client = uniji_tui::Client::reaching(&daemon.instance, &daemon.wanted, backends)
        .await
        .expect("the local daemon is reached");
    tokio::time::timeout(Duration::from_secs(10), async {
        while client.shell().reading().down.is_empty() {
            client.changed().await;
        }
    })
    .await
    .expect("the backend's connect fails");

    let [down] = client.shell().reading().down.as_slice() else {
        panic!("one link is down: {:?}", client.shell().reading().down);
    };
    assert_eq!(down.backend, "desk".into());
    let reason = down.reason.as_deref().unwrap_or_default();
    assert!(reason.contains("uniji-translator"), "{reason}");
}
