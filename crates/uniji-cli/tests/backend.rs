//! `uniji server add|list|remove` and `--server`, against a real pairing endpoint.

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Result, bail};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use uniji_cli::ServerKind;
use uniji_cli::backend::{
    self, AddContext, AddRequest, Pairing, Selection, SshProbe, UreqPairing, pair_url,
};
use uniji_cli::pair::{Secret, pairing_link};
use uniji_cli::server_kind::{Asking, ReadOut};
use uniji_cli::tui::Translator;
use uniji_config::{BackendKind, Credential, CredentialStore, SecretStore, UserConfig};
use uniji_server::devices::{DEVICES_FILE, DeviceStore};

const PAIRING: &str = "https://pair.example/#offer=abc";

/// Kinds a build linking translators might register: one signing in with a username and password, one
/// with a token, one with an optional password, and one paired from a link.
fn kinds() -> Vec<ServerKind> {
    let kind = |name, login| ServerKind {
        name,
        connect: None,
        read_address: None,
        login: Some(login),
        translator_dir: None,
        keys: &[],
        session_tools: None,
        recognise: None,
        present: None,
        relayed_by_default: false,
    };
    let relayed = ServerKind {
        read_address: Some(|_, address| {
            Ok(address
                .strip_prefix("https://pair.example/#")
                .map(|rest| ReadOut {
                    address: format!("relay://{rest}"),
                    fields: BTreeMap::from([("pairing-link".into(), address.to_string())]),
                    host_names_it: false,
                }))
        }),
        ..kind("relayed", |asking| {
            Ok(Credential {
                fields: asking
                    .fields
                    .iter()
                    .map(|(name, value)| (name.clone(), value.as_str().into()))
                    .collect(),
                ..Credential::default()
            })
        })
    };
    vec![
        ServerKind::uniji(),
        kind("dashboard", |asking: &Asking<'_>| {
            if asking.username.is_none() {
                bail!("a dashboard server needs a username: pass --username");
            }
            Ok(Credential {
                password: Some(asking.required("dashboard password")?),
                ..Credential::default()
            })
        }),
        ServerKind {
            relayed_by_default: true,
            ..kind("keyed", |asking| {
                Ok(Credential {
                    token: Some(asking.required("keyed token")?),
                    ..Credential::default()
                })
            })
        },
        kind("other", |asking| {
            Ok(Credential {
                password: Some(asking.ask("other password (empty for none)")?)
                    .filter(|password| !password.is_empty()),
                ..Credential::default()
            })
        }),
        relayed,
        ServerKind::vscode(),
        ServerKind::ssh(),
    ]
}

struct Machine {
    _dir: tempfile::TempDir,
    config: PathBuf,
    credentials: CredentialStore,
    secrets: SecretStore,
    translator: Translator,
    relays_by_default: bool,
}

impl Machine {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = dir.path().join("config").join("config.toml");
        let credentials = CredentialStore::at(dir.path().join("data").join("credentials.json"));
        let dir_secrets = dir.path().join("data").join("secrets.json");
        let translator = Translator {
            program: dir.path().join("bin").join("uniji-translator"),
            data_dir: dir.path().join("data"),
            open_within: None,
        };
        Self {
            _dir: dir,
            config,
            credentials,
            secrets: SecretStore::at(dir_secrets),
            translator,
            relays_by_default: false,
        }
    }

    /// A machine in the default instance, which relays `keyed` servers unasked.
    fn default_instance() -> Self {
        Self {
            relays_by_default: true,
            ..Self::new()
        }
    }

    fn settled(&self) -> UserConfig {
        let mut config = self.config();
        config.relay_by_default(|kind| {
            self.relays_by_default && ["keyed", "vscode"].contains(&kind.as_str())
        });
        config
    }

    fn config(&self) -> UserConfig {
        UserConfig::load_from(&self.config).expect("loads")
    }

    fn add_with(&self, request: AddRequest, pairing: &dyn Pairing, answer: &str) -> Result<String> {
        let ask = |_: &str| Ok(answer.to_string());
        let mut out = Vec::new();
        backend::add(
            request,
            &AddContext {
                config_path: &self.config,
                credentials: &self.credentials,
                secrets: &self.secrets,
                pairing,
                translator: &self.translator,
                ask: &ask,
                device_name: "laptop",
                ssh: &NoSsh,
                kinds: &kinds(),
                relays_by_default: self.relays_by_default,
            },
            &mut out,
        )?;
        Ok(String::from_utf8(out).expect("utf-8"))
    }

    fn add(&self, request: AddRequest, answer: &str) -> Result<String> {
        self.add_with(request, &NoPairing, answer)
    }

    /// Adds under the AHP kind, answering each prompt from `answers` by the words it holds.
    fn add_ahp(&self, request: AddRequest, answers: &[(&str, &str)]) -> Result<String> {
        let ask = |what: &str| {
            answers
                .iter()
                .find(|(asked, _)| what.contains(asked))
                .map(|(_, answer)| (*answer).to_string())
                .ok_or_else(|| anyhow::anyhow!("unexpected prompt: {what}"))
        };
        let mut out = Vec::new();
        backend::add(
            request,
            &AddContext {
                config_path: &self.config,
                credentials: &self.credentials,
                secrets: &self.secrets,
                pairing: &NoPairing,
                translator: &self.translator,
                ask: &ask,
                device_name: "laptop",
                ssh: &NoSsh,
                kinds: &[ServerKind::ahp()],
                relays_by_default: self.relays_by_default,
            },
            &mut out,
        )?;
        Ok(String::from_utf8(out).expect("utf-8"))
    }

    fn list(&self, json: bool) -> String {
        let mut out = Vec::new();
        backend::list(
            &self.settled(),
            &self.credentials,
            &self.secrets,
            json,
            &mut out,
        )
        .expect("lists");
        String::from_utf8(out).expect("utf-8")
    }
}

fn vscode() -> AddRequest {
    AddRequest {
        kind: Some(BackendKind::VSCODE),
        ..AddRequest::default()
    }
}

#[test]
fn vs_code_is_declared_with_neither_an_address_nor_a_credential() {
    let machine = Machine::default_instance();
    let refuse_to_answer = |_: &str| -> Result<String> { bail!("nothing is asked") };
    let mut out = Vec::new();
    let kinds = kinds();
    let context = AddContext {
        config_path: &machine.config,
        credentials: &machine.credentials,
        secrets: &machine.secrets,
        pairing: &NoPairing,
        translator: &machine.translator,
        ask: &refuse_to_answer,
        device_name: "laptop",
        ssh: &NoSsh,
        kinds: &kinds,
        relays_by_default: true,
    };
    backend::add(vscode(), &context, &mut out).expect("declares it");
    backend::add(vscode(), &context, &mut out).expect("keeps it");

    let said = String::from_utf8(out).expect("utf-8");
    assert_eq!(
        said,
        "added vscode (vscode)\nrelayed by the daemon once it restarts\n\
         kept vscode (vscode)\nrelayed by the daemon once it restarts\n"
    );
    let written = std::fs::read_to_string(&machine.config).expect("reads");
    assert_eq!(written.trim(), "[servers.vscode]\nkind = \"vscode\"");
    assert!(!machine.secrets.path().exists());
    assert!(!machine.credentials.path().exists());

    let listed = machine.list(false);
    let row = listed.lines().nth(1).expect("a row");
    let cells: Vec<_> = row.split_whitespace().collect();
    assert_eq!(
        cells,
        ["vscode", "vscode", "VS", "Code", "-", "no", "yes", "no"]
    );
    let document: serde_json::Value = serde_json::from_str(&machine.list(true)).expect("JSON");
    assert!(document["servers"][0]["address"].is_null(), "{document}");
}

#[test]
fn an_address_is_asked_of_every_kind_but_vs_code_which_refuses_one() {
    let machine = Machine::new();
    let addressed = AddRequest {
        address: Some("ws://127.0.0.1:1".into()),
        ..vscode()
    };
    let refused = machine
        .add(addressed, "")
        .expect_err("looked up")
        .to_string();
    assert!(refused.contains("leave out --address"), "{refused}");
    let unaddressed = AddRequest {
        kind: Some(BackendKind::named("keyed")),
        ..AddRequest::default()
    };
    let refused = machine
        .add(unaddressed, "t")
        .expect_err("nowhere")
        .to_string();
    assert!(refused.contains("needs --address"), "{refused}");
    assert!(!machine.config.exists());
}

struct NoPairing;

impl Pairing for NoPairing {
    fn trade(&self, url: &str, _: &str, _: &str, _: Option<&str>) -> Result<String> {
        panic!("no trade expected, got one with {url}")
    }
}

struct NoSsh;

impl SshProbe for NoSsh {
    fn version(&self, address: &str, _: &str) -> Result<Option<String>> {
        panic!("no ssh expected, got one to {address}")
    }
}

/// A host that answers with `version`, or has no such command when it is `None`,
/// recording each probe as `address command`.
struct Host {
    version: Option<&'static str>,
    probes: std::sync::Mutex<Vec<String>>,
}

impl SshProbe for Host {
    fn version(&self, address: &str, command: &str) -> Result<Option<String>> {
        self.probes
            .lock()
            .expect("unpoisoned")
            .push(format!("{address} {command}"));
        Ok(self.version.map(str::to_string))
    }
}

struct Unreachable;

impl SshProbe for Unreachable {
    fn version(&self, address: &str, _: &str) -> Result<Option<String>> {
        anyhow::bail!("ssh could not log in to {address}")
    }
}

impl Machine {
    fn add_over_ssh(&self, request: AddRequest, host: &dyn SshProbe) -> Result<String> {
        let ask = |what: &str| -> Result<String> { panic!("nothing to ask, asked for {what}") };
        let mut out = Vec::new();
        backend::add(
            request,
            &AddContext {
                config_path: &self.config,
                credentials: &self.credentials,
                secrets: &self.secrets,
                pairing: &NoPairing,
                translator: &self.translator,
                ask: &ask,
                device_name: "laptop",
                ssh: host,
                kinds: &kinds(),
                relays_by_default: false,
            },
            &mut out,
        )?;
        Ok(String::from_utf8(out).expect("utf-8"))
    }
}

#[test]
fn an_ssh_address_is_declared_after_asking_the_host_for_its_uniji() {
    let machine = Machine::new();
    let host = Host {
        version: Some("uniji 0.9.0 (abc)"),
        probes: std::sync::Mutex::default(),
    };

    let out = machine
        .add_over_ssh(link("ssh://me@server.example:2222"), &host)
        .expect("adds");

    assert_eq!(
        out,
        "added server (ssh, ssh://me@server.example:2222)\nssh://me@server.example:2222 runs uniji 0.9.0 (abc)\n"
    );
    assert_eq!(
        *host.probes.lock().expect("unpoisoned"),
        ["ssh://me@server.example:2222 uniji"]
    );
    let server = &machine.config().backends["server"];
    assert_eq!(server.kind, BackendKind::SSH);
    assert_eq!(server.ssh_command(), None);
    assert_eq!(machine.credentials.get("server").expect("reads"), None);
}

#[test]
fn a_host_without_uniji_gets_the_install_line_and_no_copied_binary() {
    let machine = Machine::new();
    let host = Host {
        version: None,
        probes: std::sync::Mutex::default(),
    };

    let out = machine
        .add_over_ssh(
            AddRequest {
                kind: Some(BackendKind::SSH),
                address: Some("box".to_string()),
                command: Some("/opt/uniji/bin/uniji".to_string()),
                ..AddRequest::default()
            },
            &host,
        )
        .expect("adds");

    assert!(out.contains("curl -fsSL https://uniji.sh | sh"), "{out}");
    assert!(out.contains("--command"), "{out}");
    assert_eq!(
        *host.probes.lock().expect("unpoisoned"),
        ["box /opt/uniji/bin/uniji"]
    );
    assert_eq!(
        machine.config().backends["box"].ssh_command(),
        Some("/opt/uniji/bin/uniji")
    );
}

#[test]
fn adding_a_declared_ssh_backend_again_with_a_command_keeps_the_command() {
    let machine = Machine::new();
    let missing = Host {
        version: None,
        probes: std::sync::Mutex::default(),
    };
    machine
        .add_over_ssh(link("ssh://server"), &missing)
        .expect("adds");
    let found = Host {
        version: Some("uniji 0.9.0 (abc)"),
        probes: std::sync::Mutex::default(),
    };

    let out = machine
        .add_over_ssh(
            AddRequest {
                source: Some("server".to_string()),
                command: Some("/opt/uniji/bin/uniji".to_string()),
                ..AddRequest::default()
            },
            &found,
        )
        .expect("adds again");

    assert!(out.contains("runs uniji 0.9.0"), "{out}");
    assert_eq!(
        *found.probes.lock().expect("unpoisoned"),
        ["ssh://server /opt/uniji/bin/uniji"]
    );
    assert_eq!(
        machine.config().backends["server"].ssh_command(),
        Some("/opt/uniji/bin/uniji")
    );
}

#[test]
fn a_host_ssh_cannot_log_in_to_is_not_declared() {
    let machine = Machine::new();

    let refused = machine
        .add_over_ssh(link("ssh://server"), &Unreachable)
        .expect_err("refused");

    assert!(
        format!("{refused:#}").contains("could not log in"),
        "{refused:#}"
    );
    assert!(!machine.config.exists(), "nothing was written");
}

fn link(source: &str) -> AddRequest {
    AddRequest {
        source: Some(source.to_string()),
        ..AddRequest::default()
    }
}

fn escape(value: &str) -> String {
    utf8_percent_encode(value, NON_ALPHANUMERIC).to_string()
}

/// A daemon's listener reduced to what pairing reaches: the trade, then nothing.
async fn pairing_listener(store: Arc<DeviceStore>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("binds");
    let address = format!("ws://{}", listener.local_addr().expect("address"));
    tokio::spawn(async move {
        while let Ok((stream, peer)) = listener.accept().await {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                let _ = uniji_server::pair::upgrade_device(stream, &store, peer.ip()).await;
            });
        }
    });
    address
}

fn store(dir: &Path) -> Arc<DeviceStore> {
    Arc::new(DeviceStore::open(&dir.join(DEVICES_FILE)).expect("opens"))
}

async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(work).await.expect("joins")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_uniji_link_trades_its_code_and_keeps_only_the_token() {
    let host = tempfile::tempdir().expect("tempdir");
    let devices = store(host.path());
    let address = pairing_listener(Arc::clone(&devices)).await;
    let code = devices.mint_code().expect("mints");
    let text = format!(
        "{}&name=Home",
        pairing_link(&address, Secret::Code(&code), None)
    );

    let machine = Arc::new(Machine::new());
    let said = {
        let machine = Arc::clone(&machine);
        blocking(move || {
            machine.add_with(
                AddRequest {
                    id: Some("home".into()),
                    ..link(&text)
                },
                &UreqPairing::new(),
                "",
            )
        })
        .await
        .expect("adds")
    };
    assert!(said.contains("added home (uniji"), "{said}");
    assert!(said.contains("paired as laptop"), "{said}");

    let config = machine.config();
    let declared = &config.backends["home"];
    assert_eq!(declared.kind, BackendKind::UNIJI);
    assert_eq!(declared.address, address);
    assert_eq!(declared.name.as_deref(), Some("Home"));
    let written = std::fs::read_to_string(&machine.config).expect("reads");
    assert!(!written.contains(&code), "{written}");

    let token = machine
        .credentials
        .get("home")
        .expect("reads")
        .and_then(|credential| credential.token)
        .expect("a token");
    assert!(devices.admit(&token).is_some());
    assert!(!written.contains(&token), "{written}");
    let mode = std::fs::metadata(machine.credentials.path())
        .expect("stat")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);
    let listed = devices.list().expect("lists");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].name, "laptop");
}

#[tokio::test(flavor = "multi_thread")]
async fn adding_a_backend_that_has_a_token_re_keys_its_device() {
    let host = tempfile::tempdir().expect("tempdir");
    let devices = store(host.path());
    let address = pairing_listener(Arc::clone(&devices)).await;
    let machine = Arc::new(Machine::new());

    let mut tokens = Vec::new();
    for _ in 0..2 {
        let text = pairing_link(
            &address,
            Secret::Code(&devices.mint_code().expect("mints")),
            None,
        );
        let adding = Arc::clone(&machine);
        let said = blocking(move || {
            adding.add_with(
                AddRequest {
                    id: Some("home".into()),
                    ..link(&text)
                },
                &UreqPairing::new(),
                "",
            )
        })
        .await
        .expect("adds");
        tokens.push(
            machine
                .credentials
                .get("home")
                .expect("reads")
                .and_then(|c| c.token),
        );
        if tokens.len() == 2 {
            assert!(said.starts_with("kept home"), "{said}");
            assert!(
                said.contains("re-keyed this machine's device, laptop"),
                "{said}"
            );
        }
    }

    assert_eq!(devices.list().expect("lists").len(), 1);
    let (old, new) = (
        tokens[0].clone().expect("old"),
        tokens[1].clone().expect("new"),
    );
    assert_ne!(old, new);
    assert!(devices.admit(&old).is_none());
    assert!(devices.admit(&new).is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_code_writes_nothing() {
    let host = tempfile::tempdir().expect("tempdir");
    let devices = store(host.path());
    let address = pairing_listener(devices).await;
    let text = pairing_link(&address, Secret::Code("ABCD234567"), None);
    let machine = Arc::new(Machine::new());
    let err = {
        let machine = Arc::clone(&machine);
        blocking(move || machine.add_with(link(&text), &UreqPairing::new(), ""))
            .await
            .expect_err("refused")
    };
    assert!(err.to_string().contains("uniji pair"), "{err:#}");
    assert!(!machine.config.exists());
    assert!(!machine.credentials.path().exists());
}

#[test]
fn a_translators_token_is_kept_without_a_trade() {
    let machine = Machine::new();
    let text = pairing_link("wss://work.example.ts.net", Secret::Token("abc123"), None);
    machine.add(link(&text), "").expect("adds");
    assert_eq!(
        machine.credentials.get("work").expect("reads"),
        Some(Credential {
            token: Some("abc123".into()),
            ..Credential::default()
        })
    );
    assert!(machine.config().backends.contains_key("work"));
}

#[test]
fn a_uniji_backend_with_neither_code_nor_token_is_refused() {
    let machine = Machine::new();
    let err = machine
        .add(
            AddRequest {
                kind: Some(BackendKind::UNIJI),
                address: Some("wss://work".into()),
                ..AddRequest::default()
            },
            "",
        )
        .expect_err("refused");
    assert!(err.to_string().contains("uniji pair"), "{err}");
    assert!(!machine.config.exists());
}

#[test]
fn a_kinds_login_asks_for_its_password_and_the_username_stays_in_the_file() {
    let machine = Machine::new();
    let said = machine
        .add(
            link("uniji://server/add?kind=dashboard&address=https%3A%2F%2Fdash.example.ts.net&username=operator&password=ignored"),
            "hunter2",
        )
        .expect("adds");
    assert!(said.contains("added dash (dashboard"), "{said}");
    let declared = &machine.config().backends["dash"];
    assert_eq!(declared.username(), Some("operator"));
    assert_eq!(
        machine.credentials.get("dash").expect("reads"),
        Some(Credential {
            password: Some("hunter2".into()),
            ..Credential::default()
        })
    );
    let written = std::fs::read_to_string(&machine.config).expect("reads");
    assert!(
        !written.contains("hunter2") && !written.contains("ignored"),
        "{written}"
    );
}

#[test]
fn a_login_that_refuses_writes_nothing() {
    let machine = Machine::new();
    let err = machine
        .add(link("uniji://server/add?kind=dashboard&address=dash"), "pw")
        .expect_err("refused");
    assert!(err.to_string().contains("--username"), "{err}");
    let err = machine
        .add(
            link("uniji://server/add?kind=dashboard&address=dash&username=op"),
            "",
        )
        .expect_err("refused");
    assert!(err.to_string().contains("password"), "{err}");
    assert!(!machine.config.exists());
    assert!(!machine.credentials.path().exists());
}

#[test]
fn a_kinds_address_reader_declares_the_address_it_reads_and_keeps_the_link_secret() {
    let machine = Machine::new();
    machine
        .add(
            AddRequest {
                name: Some("Desk".into()),
                ..link(&format!(
                    "uniji://server/add?kind=relayed&address={}",
                    escape(PAIRING)
                ))
            },
            "",
        )
        .expect("adds");
    let declared = &machine.config().backends["desk"];
    assert_eq!(declared.address, "relay://offer=abc");
    let credential = machine
        .credentials
        .get("desk")
        .expect("reads")
        .expect("kept");
    assert_eq!(credential.field("pairing-link"), Some(PAIRING));
    let written = std::fs::read_to_string(&machine.config).expect("reads");
    assert!(!written.contains("pair.example"), "{written}");
}

#[test]
fn a_kinds_login_asks_for_its_token() {
    let machine = Machine::new();
    machine
        .add(
            AddRequest {
                kind: Some(BackendKind::named("keyed")),
                address: Some("desk.tail.ts.net".into()),
                ..AddRequest::default()
            },
            "a-token",
        )
        .expect("adds");
    assert_eq!(
        machine
            .credentials
            .get("desk")
            .expect("reads")
            .and_then(|c| c.token)
            .as_deref(),
        Some("a-token")
    );
}

#[test]
fn a_declared_backend_is_added_again_by_its_id_and_its_table_is_kept() {
    let machine = Machine::new();
    std::fs::create_dir_all(machine.config.parent().expect("dir")).expect("dir");
    let source = "# mine\n[servers.dash]\nkind = \"dashboard\"\naddress = \"dash\"\noff = true\n\n[servers.dash.dashboard]\nusername = \"op\"\n";
    std::fs::write(&machine.config, source).expect("writes");
    let said = machine.add(link("dash"), "pw").expect("adds");
    assert!(said.starts_with("kept dash"), "{said}");
    assert_eq!(
        std::fs::read_to_string(&machine.config).expect("reads"),
        source
    );
    assert!(machine.credentials.get("dash").expect("reads").is_some());

    let err = machine.add(link("nowhere"), "pw").expect_err("refused");
    assert!(
        err.to_string().contains("declares no server nowhere"),
        "{err}"
    );
}

#[test]
fn an_id_already_declared_elsewhere_is_refused_naming_id() {
    let machine = Machine::new();
    machine
        .add(link("uniji://server/add?kind=keyed&address=desk"), "t")
        .expect("adds");
    let err = machine
        .add(link("uniji://server/add?kind=other&address=desk.other"), "")
        .expect_err("refused");
    assert!(err.to_string().contains("--id"), "{err}");
    machine
        .add(
            AddRequest {
                id: Some("desk-other".into()),
                ..link("uniji://server/add?kind=other&address=desk.other")
            },
            "",
        )
        .expect("adds under another id");
    assert_eq!(machine.config().backends.len(), 2);
}

#[test]
fn list_prints_every_field_and_no_secret() {
    let machine = Machine::new();
    assert!(machine.list(false).contains("no servers"));
    machine
        .add(
            link("uniji://server/add?kind=dashboard&address=dash&username=op&name=Dashboard"),
            "hunter2",
        )
        .expect("adds");
    std::fs::write(
        &machine.config,
        format!(
            "{}\n[servers.work]\nkind = \"uniji\"\naddress = \"wss://work\"\noff = true\n",
            std::fs::read_to_string(&machine.config).expect("reads")
        ),
    )
    .expect("writes");

    let text = machine.list(false);
    let lines: Vec<_> = text.lines().collect();
    assert_eq!(lines.len(), 3, "{text}");
    for header in [
        "ID",
        "KIND",
        "NAME",
        "ADDRESS",
        "OFF",
        "RELAY",
        "CREDENTIAL",
    ] {
        assert!(lines[0].contains(header), "{text}");
    }
    let words = |line: &str| {
        line.split_whitespace()
            .map(str::to_string)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        words(lines[1]),
        ["dash", "dashboard", "Dashboard", "dash", "no", "no", "yes"]
    );
    assert_eq!(
        words(lines[2]),
        ["work", "uniji", "work", "wss://work", "yes", "no", "no"]
    );
    assert!(!text.contains("hunter2"));

    let json: serde_json::Value = serde_json::from_str(&machine.list(true)).expect("json");
    assert_eq!(
        json,
        serde_json::json!({"servers": [
            {"id": "dash", "kind": "dashboard", "name": "Dashboard", "address": "dash", "off": false, "relay": false, "credential": true},
            {"id": "work", "kind": "uniji", "name": "work", "address": "wss://work", "off": true, "relay": false, "credential": false},
        ]})
    );
}

#[test]
fn remove_deletes_the_table_and_credential_and_says_the_device_stays_paired() {
    let machine = Machine::new();
    machine
        .add(
            link(&pairing_link("wss://work", Secret::Token("t"), None)),
            "",
        )
        .expect("adds");
    let mut out = Vec::new();
    backend::remove(
        "work",
        &machine.config,
        &machine.credentials,
        &machine.secrets,
        &|_| {},
        &mut out,
    )
    .expect("removes");
    let said = String::from_utf8(out).expect("utf-8");
    assert!(said.contains("removed work"), "{said}");
    assert!(said.contains("not revoked on the host"), "{said}");
    assert!(said.contains("uniji device revoke"), "{said}");
    assert!(machine.config().backends.is_empty());
    assert_eq!(machine.credentials.get("work").expect("reads"), None);

    let err = backend::remove(
        "work",
        &machine.config,
        &machine.credentials,
        &machine.secrets,
        &|_| {},
        &mut Vec::new(),
    )
    .expect_err("gone");
    assert!(err.to_string().contains("no server work"), "{err}");
}

fn selecting(machine: &Machine, flag: Option<&str>) -> Result<Selection> {
    backend::select(&machine.config(), flag, &machine.credentials)
}

#[test]
fn the_flag_wins_over_sessions_backend_and_neither_is_the_local_daemon() {
    let machine = Machine::new();
    assert!(matches!(
        selecting(&machine, None).expect("local"),
        Selection::Local
    ));
    machine
        .add(
            link(&pairing_link("wss://work", Secret::Token("t"), None)),
            "",
        )
        .expect("adds");
    machine
        .add(
            link(&pairing_link("wss://desk", Secret::Token("m"), None)),
            "",
        )
        .expect("adds");
    std::fs::write(
        &machine.config,
        format!(
            "[sessions]\nserver = \"work\"\n{}",
            std::fs::read_to_string(&machine.config).expect("reads")
        ),
    )
    .expect("writes");

    let Selection::Remote(chosen) = selecting(&machine, None).expect("selects") else {
        panic!("sessions.server names work");
    };
    assert_eq!(chosen.id, "work");
    let Selection::Remote(chosen) = selecting(&machine, Some("desk")).expect("selects") else {
        panic!("--server names desk");
    };
    assert_eq!(chosen.id, "desk");
    assert_eq!(chosen.credential.token.as_deref(), Some("m"));
}

#[test]
fn a_backend_with_no_credential_fails_naming_backend_add() {
    let machine = Machine::new();
    std::fs::create_dir_all(machine.config.parent().expect("dir")).expect("dir");
    std::fs::write(
        &machine.config,
        "[servers.work]\nkind = \"uniji\"\naddress = \"wss://work\"\n\n[servers.dark]\nkind = \"other\"\naddress = \"x\"\noff = true\n",
    )
    .expect("writes");
    let err = selecting(&machine, Some("work")).expect_err("no credential");
    assert!(err.to_string().contains("uniji server add"), "{err}");
    let err = selecting(&machine, Some("dark")).expect_err("off");
    assert!(err.to_string().contains("off"), "{err}");
    let err = selecting(&machine, Some("nowhere")).expect_err("unknown");
    assert!(err.to_string().contains("uniji server list"), "{err}");
}

#[test]
fn a_pair_url_comes_from_the_address_a_link_carries() {
    assert_eq!(
        pair_url("ws://127.0.0.1:8450").expect("reads"),
        "http://127.0.0.1:8450/pair"
    );
}

struct CountingPairing(std::sync::atomic::AtomicUsize);

impl Pairing for CountingPairing {
    fn trade(&self, _: &str, _: &str, _: &str, _: Option<&str>) -> Result<String> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok("minted".into())
    }
}

/// A code is good once: spending it on an entry the file would refuse leaves a
/// device on the host whose token nobody keeps.
#[test]
fn a_locally_refused_add_makes_no_request() {
    let machine = Machine::new();
    let pairing = CountingPairing(std::sync::atomic::AtomicUsize::new(0));
    let text = pairing_link("wss://work", Secret::Code("ABCD234567"), None);
    for request in [
        AddRequest {
            id: Some(String::new()),
            ..link(&text)
        },
        AddRequest {
            name: Some(String::new()),
            ..link(&text)
        },
    ] {
        assert!(machine.add_with(request, &pairing, "").is_err());
    }
    assert_eq!(pairing.0.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(!machine.config.exists());
    assert!(!machine.credentials.path().exists());

    machine
        .add_with(link(&text), &pairing, "")
        .expect("a valid entry trades");
    assert_eq!(pairing.0.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn a_link_to_a_plain_host_over_ws_spends_no_code() {
    let machine = Machine::new();
    let pairing = CountingPairing(std::sync::atomic::AtomicUsize::new(0));
    let text = pairing_link("ws://work:8450", Secret::Code("ABCD234567"), None);

    let refused = machine
        .add_with(link(&text), &pairing, "")
        .expect_err("a cleartext trade is refused");

    assert!(format!("{refused:#}").contains("cleartext"), "{refused:#}");
    assert_eq!(pairing.0.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(!machine.config.exists());
    assert!(!machine.credentials.path().exists());
}

fn declare(machine: &Machine, source: &str) {
    std::fs::create_dir_all(machine.config.parent().expect("dir")).expect("dir");
    std::fs::write(&machine.config, source).expect("writes");
}

#[test]
fn a_declared_backend_without_a_username_gets_the_one_given() {
    let machine = Machine::new();
    declare(
        &machine,
        "[servers.dash]\nkind = \"dashboard\"\naddress = \"dash\"\n",
    );
    machine
        .add(
            AddRequest {
                username: Some("op".into()),
                ..link("dash")
            },
            "pw",
        )
        .expect("adds");
    assert_eq!(machine.config().backends["dash"].username(), Some("op"));
    assert_eq!(
        machine
            .credentials
            .get("dash")
            .expect("reads")
            .and_then(|c| c.password)
            .as_deref(),
        Some("pw")
    );
}

#[test]
fn a_username_other_than_the_declared_one_is_refused_before_any_credential_changes() {
    let machine = Machine::new();
    let source = "[servers.dash]\nkind = \"dashboard\"\naddress = \"dash\"\n\n[servers.dash.dashboard]\nusername = \"op\"\n";
    declare(&machine, source);
    let kept = Credential {
        password: Some("old".into()),
        ..Credential::default()
    };
    machine.credentials.set("dash", kept.clone()).expect("sets");
    let err = machine
        .add(
            AddRequest {
                username: Some("other".into()),
                ..link("dash")
            },
            "new",
        )
        .expect_err("refused");
    assert!(err.to_string().contains("logs in as op"), "{err}");
    assert_eq!(machine.credentials.get("dash").expect("reads"), Some(kept));
    assert_eq!(
        std::fs::read_to_string(&machine.config).expect("reads"),
        source
    );
}

#[test]
fn a_declared_username_is_carried_when_none_is_given() {
    let machine = Machine::new();
    let source = "[servers.dash]\nkind = \"dashboard\"\naddress = \"dash\"\n\n[servers.dash.dashboard]\nusername = \"op\"\n";
    declare(&machine, source);
    let said = machine
        .add(link("uniji://server/add?kind=dashboard&address=dash"), "pw")
        .expect("adds with the declared login");
    assert!(said.starts_with("kept dash"), "{said}");
    assert_eq!(
        std::fs::read_to_string(&machine.config).expect("reads"),
        source
    );
    assert_eq!(
        machine
            .credentials
            .get("dash")
            .expect("reads")
            .and_then(|c| c.password)
            .as_deref(),
        Some("pw")
    );
}

/// The prompt can sit for minutes: the file is read again once the secret is in hand.
#[test]
fn an_edit_made_while_the_password_is_asked_survives() {
    let machine = Machine::new();
    declare(&machine, "# mine\n");
    let ask = |_: &str| {
        let edited = format!(
            "{}[files]\nroots = [\"/srv\"]\n",
            std::fs::read_to_string(&machine.config).expect("reads")
        );
        std::fs::write(&machine.config, edited).expect("writes");
        Ok("pw".to_string())
    };
    backend::add(
        link("uniji://server/add?kind=dashboard&address=dash&username=op"),
        &AddContext {
            config_path: &machine.config,
            credentials: &machine.credentials,
            secrets: &machine.secrets,
            pairing: &NoPairing,
            translator: &machine.translator,
            ask: &ask,
            device_name: "laptop",
            ssh: &NoSsh,
            kinds: &kinds(),
            relays_by_default: false,
        },
        &mut Vec::new(),
    )
    .expect("adds");
    let config = machine.config();
    assert_eq!(config.files.roots, [PathBuf::from("/srv")]);
    assert_eq!(config.backends["dash"].username(), Some("op"));
    assert!(
        std::fs::read_to_string(&machine.config)
            .expect("reads")
            .starts_with("# mine\n")
    );
}

#[test]
fn an_id_beside_a_declared_backend_is_refused_before_any_prompt() {
    let machine = Machine::new();
    let source = "[servers.dash]\nkind = \"dashboard\"\naddress = \"dash\"\n\n[servers.dash.dashboard]\nusername = \"op\"\n";
    declare(&machine, source);
    let ask = |_: &str| -> Result<String> { panic!("no prompt expected") };
    let err = backend::add(
        AddRequest {
            id: Some("other".into()),
            ..link("dash")
        },
        &AddContext {
            config_path: &machine.config,
            credentials: &machine.credentials,
            secrets: &machine.secrets,
            pairing: &NoPairing,
            translator: &machine.translator,
            ask: &ask,
            device_name: "laptop",
            ssh: &NoSsh,
            kinds: &kinds(),
            relays_by_default: false,
        },
        &mut Vec::new(),
    )
    .expect_err("refused");
    assert!(err.to_string().contains("--id"), "{err}");
    assert_eq!(machine.credentials.get("dash").expect("reads"), None);
    assert_eq!(
        std::fs::read_to_string(&machine.config).expect("reads"),
        source
    );
}

#[test]
fn an_address_edited_while_the_password_is_asked_leaves_the_credential_as_it_was() {
    let machine = Machine::new();
    declare(
        &machine,
        "[servers.dash]\nkind = \"dashboard\"\naddress = \"dash\"\n\n[servers.dash.dashboard]\nusername = \"op\"\n",
    );
    let kept = Credential {
        password: Some("old".into()),
        ..Credential::default()
    };
    machine.credentials.set("dash", kept.clone()).expect("sets");
    let ask = |_: &str| {
        std::fs::write(
            &machine.config,
            "[servers.dash]\nkind = \"dashboard\"\naddress = \"elsewhere\"\n\n[servers.dash.dashboard]\nusername = \"op\"\n",
        )
        .expect("writes");
        Ok("new".to_string())
    };
    let err = backend::add(
        link("dash"),
        &AddContext {
            config_path: &machine.config,
            credentials: &machine.credentials,
            secrets: &machine.secrets,
            pairing: &NoPairing,
            translator: &machine.translator,
            ask: &ask,
            device_name: "laptop",
            ssh: &NoSsh,
            kinds: &kinds(),
            relays_by_default: false,
        },
        &mut Vec::new(),
    )
    .expect_err("the entry changed under the prompt");
    assert!(err.to_string().contains("already declares"), "{err}");
    assert_eq!(machine.credentials.get("dash").expect("reads"), Some(kept));
}

/// A pairing whose trade succeeds and then breaks the file it will be declared in.
struct TradeThenBreak<'a>(&'a Path);

impl Pairing for TradeThenBreak<'_> {
    fn trade(&self, _: &str, _: &str, _: &str, _: Option<&str>) -> Result<String> {
        std::fs::write(self.0, "not = [toml").expect("writes");
        Ok("rekeyed".into())
    }
}

/// A re-key revokes the old token on the host, so the new one must outlive a
/// config write that fails after the trade.
#[test]
fn a_config_failure_after_the_trade_keeps_the_token_and_says_how_to_finish() {
    let machine = Machine::new();
    declare(&machine, "# mine\n");
    let text = pairing_link("wss://work", Secret::Code("ABCD234567"), None);
    let err = machine
        .add_with(link(&text), &TradeThenBreak(&machine.config), "")
        .expect_err("the file is broken");
    let message = format!("{err:#}");
    assert!(message.contains("credential is kept"), "{message}");
    assert!(
        message.contains("uniji server add --kind uniji --address wss://work --id work"),
        "{message}"
    );
    assert_eq!(
        machine
            .credentials
            .get("work")
            .expect("reads")
            .and_then(|c| c.token)
            .as_deref(),
        Some("rekeyed")
    );

    std::fs::write(&machine.config, "# mine\n").expect("fixes");
    let said = machine
        .add(
            AddRequest {
                kind: Some(BackendKind::UNIJI),
                address: Some("wss://work".into()),
                id: Some("work".into()),
                ..AddRequest::default()
            },
            "",
        )
        .expect("finishes with the kept token, no trade");
    assert!(said.starts_with("added work"), "{said}");
    assert!(machine.config().backends.contains_key("work"));
    assert_eq!(
        machine
            .credentials
            .get("work")
            .expect("reads")
            .and_then(|c| c.token)
            .as_deref(),
        Some("rekeyed")
    );
}

/// `[servers]` keys layer like every other key: `<id>` stands for any one segment.
#[test]
fn a_backend_declared_under_config_resolves_and_is_selected() {
    use uniji_config::layers::{Layered, Layers, Origin, Setting};

    let machine = Machine::new();
    machine
        .credentials
        .set(
            "work",
            Credential {
                token: Some("t".into()),
                ..Credential::default()
            },
        )
        .expect("sets");
    let settings: Vec<_> = [
        "servers.work.kind=uniji",
        "servers.work.address=wss://work.example.ts.net",
        "servers.desk.kind=other",
        "servers.desk.address=desk",
        "servers.desk.off=true",
        "sessions.server=work",
    ]
    .into_iter()
    .map(|arg| Setting::parse(arg).unwrap_or_else(|err| panic!("{arg}: {err}")))
    .collect();
    let layered = Layered::resolve(
        "",
        &machine.config,
        Layers {
            command_line: &settings,
            ..Layers::default()
        },
    )
    .expect("resolves");
    let work = &layered.config.backends["work"];
    assert_eq!(work.kind, BackendKind::UNIJI);
    assert_eq!(work.address, "wss://work.example.ts.net");
    assert!(layered.config.backends["desk"].off);
    assert!(
        layered
            .changed()
            .iter()
            .any(|changed| changed.key.to_string() == "servers.work.address"
                && changed.origin == Origin::CommandLine),
        "{:?}",
        layered.changed()
    );
    let Selection::Remote(chosen) =
        backend::select(&layered.config, None, &machine.credentials).expect("selects")
    else {
        panic!("--config sessions.server names work");
    };
    assert_eq!(chosen.id, "work");
    assert!(Setting::parse("servers.work.password=x").is_err());
}

#[test]
fn the_public_build_refuses_a_kind_it_leaves_out_before_any_prompt() {
    let machine = Machine::new();
    let ask = |_: &str| -> Result<String> { panic!("no prompt expected") };
    let add = |request| {
        backend::add(
            request,
            &AddContext {
                config_path: &machine.config,
                credentials: &machine.credentials,
                secrets: &machine.secrets,
                pairing: &NoPairing,
                translator: &machine.translator,
                ask: &ask,
                device_name: "laptop",
                ssh: &NoSsh,
                kinds: &[ServerKind::uniji(), ServerKind::ssh()],
                relays_by_default: false,
            },
            &mut Vec::new(),
        )
    };
    for request in [
        AddRequest {
            kind: Some(BackendKind::named("keyed")),
            address: Some("desk".into()),
            ..AddRequest::default()
        },
        link("uniji://server/add?kind=dashboard&address=dash&username=op"),
        link(&format!(
            "uniji://server/add?kind=relayed&address={}",
            utf8_percent_encode(PAIRING, NON_ALPHANUMERIC)
        )),
    ] {
        let err = add(request).expect_err("refused");
        assert!(
            err.to_string()
                .starts_with("this uniji connects to uniji and ssh servers only, not "),
            "{err}"
        );
    }
    assert!(!machine.config.exists());
    assert_eq!(machine.credentials.get("desk").expect("reads"), None);
}

fn relaying(source: &str) -> AddRequest {
    AddRequest {
        relay: Some(true),
        ..link(source)
    }
}

#[test]
fn a_relayed_server_keeps_its_credential_in_the_daemons_secrets_alone() {
    let machine = Machine::new();
    let said = machine
        .add(
            relaying("uniji://server/add?kind=keyed&address=desk"),
            "a-token",
        )
        .expect("adds");
    assert!(said.contains("relayed by the daemon"), "{said}");
    assert!(!said.contains("a-token"), "{said}");
    assert!(machine.config().backends["desk"].relays());
    assert_eq!(
        machine.secrets.servers().expect("reads")["desk"]
            .token
            .as_deref(),
        Some("a-token")
    );
    assert!(!machine.credentials.path().exists());
    let row = machine.list(true);
    let row: serde_json::Value = serde_json::from_str(&row).expect("json");
    assert_eq!(row["servers"][0]["relay"], true, "{row}");
    assert_eq!(row["servers"][0]["credential"], true, "{row}");
}

#[test]
fn relaying_a_declared_server_moves_its_credential_without_asking_again() {
    let machine = Machine::new();
    declare(
        &machine,
        "# mine\n[servers.desk]\nkind = \"other\"\naddress = \"desk\"\n",
    );
    let held = Credential {
        password: Some("p".into()),
        fields: BTreeMap::from([("client-id".into(), "kept".into())]),
        ..Credential::default()
    };
    machine.credentials.set("desk", held.clone()).expect("sets");
    let said = machine
        .add(relaying("desk"), "not asked for")
        .expect("adds");
    assert!(said.starts_with("kept desk"), "{said}");
    assert_eq!(machine.secrets.servers().expect("reads")["desk"], held);
    assert_eq!(machine.credentials.get("desk").expect("reads"), None);
    let written = std::fs::read_to_string(&machine.config).expect("reads");
    assert!(written.starts_with("# mine\n"), "{written}");
    assert!(machine.config().backends["desk"].relays());
}

#[test]
fn a_secret_handed_over_wins_over_the_one_held_when_relaying() {
    let machine = Machine::new();
    let add = |request, answer| machine.add(request, answer).expect("adds");
    add(link("uniji://server/add?kind=keyed&address=desk"), "old");
    add(
        AddRequest {
            secret_given: true,
            ..relaying("desk")
        },
        "new",
    );
    assert_eq!(
        machine.secrets.servers().expect("reads")["desk"]
            .token
            .as_deref(),
        Some("new")
    );
    assert!(machine.credentials.all().expect("reads").is_empty());
}

#[test]
fn a_relayed_server_added_again_stays_relayed_and_takes_the_new_credential() {
    let machine = Machine::new();
    let add = |request, answer| machine.add(request, answer).expect("adds");
    add(
        relaying("uniji://server/add?kind=keyed&address=desk"),
        "old",
    );
    add(link("desk"), "new");
    assert!(machine.config().backends["desk"].relays());
    assert_eq!(
        machine.secrets.servers().expect("reads")["desk"]
            .token
            .as_deref(),
        Some("new")
    );
    assert!(!machine.credentials.path().exists());
}

#[test]
fn the_default_instance_relays_a_server_unasked_and_writes_no_relay_key() {
    let machine = Machine::default_instance();
    let said = machine
        .add(link("uniji://server/add?kind=keyed&address=desk"), "t")
        .expect("adds");
    assert!(said.contains("relayed by the daemon"), "{said}");
    assert_eq!(machine.config().backends["desk"].relay, None);
    assert!(machine.settled().backends["desk"].relays());
    assert_eq!(
        machine.secrets.servers().expect("reads")["desk"]
            .token
            .as_deref(),
        Some("t")
    );
    assert!(!machine.credentials.path().exists());
}

#[test]
fn no_relay_writes_relay_false_and_keeps_the_credential_for_clients() {
    let machine = Machine::default_instance();
    let request = AddRequest {
        relay: Some(false),
        ..link("uniji://server/add?kind=keyed&address=desk")
    };
    machine.add(request, "t").expect("adds");
    assert_eq!(machine.config().backends["desk"].relay, Some(false));
    assert_eq!(
        machine
            .credentials
            .get("desk")
            .expect("reads")
            .and_then(|held| held.token),
        Some("t".into())
    );
    assert!(!machine.secrets.path().exists());
}

#[test]
fn no_relay_on_a_relayed_server_moves_its_credential_back_without_asking() {
    let machine = Machine::default_instance();
    machine
        .add(link("uniji://server/add?kind=keyed&address=desk"), "t")
        .expect("adds");
    let request = AddRequest {
        relay: Some(false),
        ..link("desk")
    };
    machine.add(request, "").expect("adds");
    assert_eq!(machine.config().backends["desk"].relay, Some(false));
    assert_eq!(
        machine
            .credentials
            .get("desk")
            .expect("reads")
            .and_then(|held| held.token),
        Some("t".into())
    );
    assert!(machine.secrets.servers().expect("reads").is_empty());
}

#[test]
fn another_instance_relays_only_a_server_marked_relay() {
    let machine = Machine::new();
    machine
        .add(link("uniji://server/add?kind=keyed&address=desk"), "t")
        .expect("adds");
    assert!(!machine.settled().backends["desk"].relays());
    assert!(machine.credentials.get("desk").expect("reads").is_some());
    machine
        .add(relaying("uniji://server/add?kind=keyed&address=attic"), "t")
        .expect("adds");
    assert!(machine.settled().backends["attic"].relays());
    assert!(
        machine
            .secrets
            .servers()
            .expect("reads")
            .contains_key("attic")
    );
}

#[test]
fn a_server_added_before_relaying_was_the_default_says_how_to_move_its_credential() {
    let machine = Machine::default_instance();
    declare(
        &machine,
        "[servers.desk]\nkind = \"keyed\"\naddress = \"desk\"\n",
    );
    let held = Credential {
        token: Some("t".into()),
        ..Credential::default()
    };
    machine.credentials.set("desk", held.clone()).expect("sets");
    let listed = machine.list(false);
    assert!(
        listed.contains("desk: its credential is kept for clients, not the daemon: `uniji server add desk` moves it"),
        "{listed}"
    );
    machine.add(link("desk"), "not asked for").expect("adds");
    assert_eq!(machine.secrets.servers().expect("reads")["desk"], held);
    assert_eq!(machine.credentials.get("desk").expect("reads"), None);
    assert!(!machine.list(false).contains("moves it"));
}

#[test]
fn a_kind_the_daemon_cannot_relay_is_refused_before_anything_is_written() {
    let machine = Machine::new();
    let err = machine
        .add(relaying("ssh://me@box"), "")
        .expect_err("refused");
    assert!(format!("{err:#}").contains("does not relay"), "{err:#}");
    assert!(!machine.config.exists());
    assert!(!machine.secrets.path().exists());
}

#[test]
fn a_daemon_relayed_from_its_pairing_code_keeps_its_device_token_in_the_daemons_secrets() {
    let machine = Machine::new();
    let pairing = CountingPairing(std::sync::atomic::AtomicUsize::new(0));
    let text = pairing_link(
        "wss://desk.example.ts.net",
        Secret::Code("ABCD234567"),
        None,
    );

    let said = machine
        .add_with(relaying(&text), &pairing, "")
        .expect("adds");

    assert_eq!(pairing.0.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(said.contains("relayed by the daemon"), "{said}");
    assert!(machine.config().backends["desk"].is_relayed());
    assert_eq!(
        machine.secrets.servers().expect("reads")["desk"]
            .token
            .as_deref(),
        Some("minted")
    );
    assert!(!machine.credentials.path().exists());
}

#[test]
fn removing_a_relayed_server_drops_its_credential_and_keeps_named_secrets() {
    let machine = Machine::new();
    machine.secrets.set("github", "g".into()).expect("sets");
    machine
        .add(relaying("uniji://server/add?kind=keyed&address=desk"), "t")
        .expect("adds");
    let mut said = Vec::new();
    backend::remove(
        "desk",
        &machine.config,
        &machine.credentials,
        &machine.secrets,
        &|_| {},
        &mut said,
    )
    .expect("removes");
    let said = String::from_utf8(said).expect("utf-8");
    assert!(said.contains("until it restarts"), "{said}");
    assert!(machine.secrets.servers().expect("reads").is_empty());
    assert_eq!(
        machine.secrets.get("github").expect("reads").as_deref(),
        Some("g")
    );
}

#[test]
fn a_client_told_to_connect_to_a_relayed_server_is_sent_to_the_daemon() {
    let machine = Machine::new();
    machine
        .add(relaying("uniji://server/add?kind=keyed&address=desk"), "t")
        .expect("adds");
    let err = backend::select(&machine.config(), Some("desk"), &machine.credentials)
        .expect_err("refused");
    assert!(err.to_string().contains("relayed by the daemon"), "{err}");
}

#[test]
fn a_command_given_for_a_server_that_is_not_ssh_is_refused() {
    let machine = Machine::new();
    let commanding = |source: &str| AddRequest {
        command: Some("/opt/uniji".into()),
        ..link(source)
    };
    let new = "uniji://server/add?kind=keyed&address=desk";
    let err = machine.add(commanding(new), "t").expect_err("refused");
    assert!(format!("{err:#}").contains("kind ssh"), "{err:#}");
    assert!(!machine.config.exists());

    machine.add(link(new), "t").expect("adds");
    let written = std::fs::read_to_string(&machine.config).expect("reads");
    machine.add(commanding("desk"), "t").expect_err("refused");
    assert_eq!(
        std::fs::read_to_string(&machine.config).expect("reads"),
        written
    );
}

#[test]
fn an_ahp_server_keeps_the_hosts_token_and_the_agents_sign_in_in_its_credential() {
    let machine = Machine::new();
    let request = AddRequest {
        kind: Some(BackendKind::named("ahp")),
        address: Some("ws://desk:8765".into()),
        ..AddRequest::default()
    };

    machine
        .add_ahp(
            request,
            &[
                ("host token", "host-secret"),
                ("agents' sign-in", "ghp_agent"),
            ],
        )
        .expect("adds");

    let kept = machine
        .credentials
        .get("desk")
        .expect("reads")
        .expect("kept");
    assert_eq!(kept.token.as_deref(), Some("host-secret"));
    assert_eq!(kept.field("resource-token"), Some("ghp_agent"));
    let written = std::fs::read_to_string(&machine.config).expect("reads");
    assert!(!written.contains("ghp_agent"), "{written}");
}

const AHP_ADDRESS: &str = "ws%3A%2F%2Fdesk%3A8765";

fn prompted_ahp(machine: &Machine, host_token: &str, agent_token: &str) {
    let request = AddRequest {
        kind: Some(BackendKind::named("ahp")),
        address: Some("ws://desk:8765".into()),
        ..AddRequest::default()
    };
    machine
        .add_ahp(
            request,
            &[("host token", host_token), ("agents' sign-in", agent_token)],
        )
        .expect("adds");
}

#[test]
fn an_ahp_link_carries_no_agent_token() {
    let machine = Machine::new();

    machine
        .add_ahp(
            link(&format!(
                "uniji://server/add?kind=ahp&address={AHP_ADDRESS}&token=t&resource-token=ghp_agent"
            )),
            &[],
        )
        .expect("adds");

    let kept = machine
        .credentials
        .get("desk")
        .expect("reads")
        .expect("kept");
    assert_eq!(kept.token.as_deref(), Some("t"));
    assert_eq!(kept.field("resource-token"), None);
}

#[test]
fn an_ahp_server_declared_again_keeps_the_sign_in_it_holds() {
    let machine = Machine::new();
    prompted_ahp(&machine, "t", "ghp_agent");

    machine
        .add_ahp(link("desk"), &[])
        .expect("kept without a prompt");

    let kept = machine
        .credentials
        .get("desk")
        .expect("reads")
        .expect("kept");
    assert_eq!(kept.token.as_deref(), Some("t"));
    assert_eq!(kept.field("resource-token"), Some("ghp_agent"));
}

#[test]
fn an_ahp_link_rotating_the_host_token_keeps_the_agent_token_the_server_holds() {
    let machine = Machine::new();
    prompted_ahp(&machine, "t1", "ghp_1");

    machine
        .add_ahp(
            link(&format!(
                "uniji://server/add?kind=ahp&address={AHP_ADDRESS}&token=t2&resource-token=ghp_2"
            )),
            &[],
        )
        .expect("rotates the host's token");

    let kept = machine
        .credentials
        .get("desk")
        .expect("reads")
        .expect("kept");
    assert_eq!(kept.token.as_deref(), Some("t2"));
    assert_eq!(kept.field("resource-token"), Some("ghp_1"));
}

#[test]
fn an_ahp_host_that_prints_no_token_still_takes_a_sign_in() {
    let machine = Machine::new();
    let request = AddRequest {
        kind: Some(BackendKind::named("ahp")),
        address: Some("ws://desk:8765".into()),
        ..AddRequest::default()
    };

    machine
        .add_ahp(
            request,
            &[("host token", ""), ("agents' sign-in", "ghp_agent")],
        )
        .expect("adds");

    let kept = machine
        .credentials
        .get("desk")
        .expect("reads")
        .expect("kept");
    assert_eq!(kept.token, None);
    assert_eq!(kept.field("resource-token"), Some("ghp_agent"));
}

#[test]
fn an_ahp_link_with_only_an_agent_token_changes_nothing_the_server_holds() {
    let machine = Machine::new();
    prompted_ahp(&machine, "t1", "ghp_1");

    machine
        .add_ahp(
            link(&format!(
                "uniji://server/add?kind=ahp&address={AHP_ADDRESS}&resource-token=ghp_2"
            )),
            &[],
        )
        .expect("kept without a prompt");

    let kept = machine
        .credentials
        .get("desk")
        .expect("reads")
        .expect("kept");
    assert_eq!(kept.token.as_deref(), Some("t1"));
    assert_eq!(kept.field("resource-token"), Some("ghp_1"));
}
