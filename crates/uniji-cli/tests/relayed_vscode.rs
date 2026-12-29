//! A daemon relaying this machine's VS Code, against a stand-in for its registry and its host.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tracing_subscriber::util::SubscriberInitExt as _;
use uniji_ahp::vscode::Registry;
use uniji_cli::ServerKind;
use uniji_cli::tui::{Translator, connectors};
use uniji_client::hub::Relays;
use uniji_config::{BackendKind, CredentialStore, SecretStore, UserConfig};
use uniji_daemon::testing::{ConfigOptionsStub, harness, session_options_stub_runner};
use uniji_protocol::{method, notification};

use crate::relayed_ahp::{Client, host};

const HOST_TOKEN: &str = "host-t0ken-of-this-window";

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("the log").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().expect("the log")).into_owned()
    }
}

/// Every file under `directory`, with its bytes as text.
fn files_under(directory: &Path) -> Vec<(String, String)> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(directory).expect("lists").flatten() {
        let path = entry.path();
        if path.is_dir() {
            files.extend(files_under(&path));
        } else if let Ok(bytes) = std::fs::read(&path) {
            let text = String::from_utf8_lossy(&bytes).into_owned();
            files.push((path.display().to_string(), text));
        }
    }
    files
}

fn editor(client: &Client) -> &Value {
    client
        .accepted
        .pointer("/result/capabilities/_meta/sh.uniji~1backends")
        .and_then(Value::as_array)
        .and_then(|backends| backends.iter().find(|backend| backend["id"] == "editor"))
        .unwrap_or_else(|| panic!("no editor: {}", client.accepted))
}

#[tokio::test]
async fn a_relayed_vs_code_is_down_until_it_opens_and_its_token_is_written_nowhere() {
    let log = Log::default();
    let writer = log.clone();
    let filter = tracing_subscriber::EnvFilter::new("trace");
    let _logging = uniji_cli::logging_to(filter, move || writer.clone()).set_default();
    let user_data = tempfile::tempdir().expect("a data directory");
    let home = tempfile::tempdir().expect("a home");
    let config_path = home.path().join("config.toml");
    let source = "[servers.editor]\nkind = \"vscode\"\nrelay = true\n";
    std::fs::write(&config_path, source).expect("writes");
    let config = UserConfig::load_from(&config_path).expect("loads");
    let secrets = SecretStore::at(home.path().join("secrets.json"));
    let translator = Translator {
        program: home.path().join("no-translator"),
        data_dir: home.path().join("data"),
        open_within: None,
    };
    let registry = Registry::at(user_data.path());
    let connectors = connectors(&translator, &[ServerKind::vscode()])
        .with(BackendKind::VSCODE, move |_| {
            uniji_cli::vscode::connect_in(registry.clone())
        });
    let relays = Relays::read(Arc::new(connectors), &config.backends, &secrets)
        .redialling_after(Duration::from_millis(50));
    let (state, _) = harness(vec![(
        "claude".to_string(),
        session_options_stub_runner("acp", ConfigOptionsStub::new()),
    )]);
    assert!(state.relays.relay(relays));

    let mut client = Client::to(&state).await;
    let away = editor(&client).clone();
    assert_eq!(away["link"], "down", "{away}");
    assert_eq!(away["name"], "VS Code", "{away}");
    let reason = away["reason"].as_str().unwrap_or_default();
    assert!(reason.contains("VS Code"), "{away}");

    let host = host();
    let _window = host
        .open_vscode(user_data.path(), HOST_TOKEN)
        .expect("opens");
    let live = loop {
        let changed = client.heard(notification::BACKEND_CHANGED).await;
        if changed["backend"]["link"] == "live" {
            break changed;
        }
    };
    assert_eq!(live["backend"]["id"], "editor", "{live}");
    let listed = client.call(method::LIST_SESSIONS, json!({})).await;
    assert_eq!(
        listed["result"]["sessions"].as_array().map(Vec::len),
        Some(1),
        "{listed}"
    );

    let mut printed = Vec::new();
    let credentials = CredentialStore::at(home.path().join("credentials.json"));
    for json in [false, true] {
        uniji_cli::backend::list(&config, &credentials, &secrets, json, &mut printed)
            .expect("lists");
    }
    let logged = log.text();
    assert!(logged.contains("TRACE"), "the log holds every level");
    assert!(!logged.contains(HOST_TOKEN), "{logged}");
    assert!(!String::from_utf8_lossy(&printed).contains(HOST_TOKEN));
    let written = files_under(home.path());
    assert!(
        written
            .iter()
            .any(|(path, _)| path.ends_with("config.toml")),
        "the files read include the config"
    );
    for (path, text) in written {
        assert!(!text.contains(HOST_TOKEN), "{path}");
    }
}
