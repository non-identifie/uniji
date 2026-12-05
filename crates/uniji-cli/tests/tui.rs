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
fn every_declared_backend_is_handed_in_and_backend_narrows() {
    let (_dir, credentials) = paired(&["desk", "den", "attic"]);

    let backends = tui::backends(
        &config(DECLARED),
        Some("den"),
        &credentials,
        &translator(),
        &kinds(),
    )
    .expect("reads");

    let reached: Vec<&str> = backends
        .declared
        .reached
        .iter()
        .map(|backend| backend.id.0.as_str())
        .collect();
    assert_eq!(
        reached,
        ["den", "desk"],
        "`--server` chooses nothing about what is connected to"
    );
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
    assert_eq!(backends.narrowed_to, Some("den".into()));
    assert_eq!(backends.start_on, Some("desk".into()));
    assert!(backends.connectors.serves(&BackendKind::UNIJI));

    let unnarrowed = tui::backends(
        &config(DECLARED),
        None,
        &credentials,
        &translator(),
        &kinds(),
    )
    .expect("reads");
    assert_eq!(unnarrowed.narrowed_to, None);
}

#[test]
fn a_named_backend_the_client_cannot_reach_is_refused() {
    let (_dir, credentials) = paired(&["desk", "attic"]);
    let refused = |source: &str, flag: Option<&str>| {
        let error = tui::backends(&config(source), flag, &credentials, &translator(), &kinds())
            .expect_err("refused");
        format!("{error:#}")
    };

    let undeclared = refused(DECLARED, Some("nowhere"));
    assert!(undeclared.contains("no server nowhere"), "{undeclared}");
    let off = refused(DECLARED, Some("attic"));
    assert!(off.contains("server attic is off"), "{off}");
    let unpaired = refused(DECLARED, Some("cellar"));
    assert!(unpaired.contains("uniji server add"), "{unpaired}");

    let starts_on_off = DECLARED.replace("server = \"desk\"", "server = \"attic\"");
    let off = refused(&starts_on_off, None);
    assert!(off.contains("server attic is off"), "{off}");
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
    let backends =
        tui::backends(&declared, None, &credentials, &translator(), &kinds()).expect("reads");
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
