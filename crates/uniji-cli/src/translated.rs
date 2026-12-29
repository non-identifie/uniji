//! The server kinds reached through `uniji-translator`: Paseo, hydra-acp, Hermes,
//! `OpenCode` and Orca.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow, bail};
use uniji_client::backends::{Declared, Linking};
use uniji_client::link::Link;
use uniji_config::Credential;
use uniji_daemon::relay_callers::ToolCaller;

use crate::discover::{Answer, Recognise, Recognised};
use crate::server_kind::{Asking, ReadOut, ServerKind};
use crate::tui::Translator;

/// The link a Paseo relay or Orca pairing came from, which admits whoever holds it.
pub const PAIRING_LINK: &str = "pairing-link";
/// The id this client presents to Paseo.
pub const CLIENT_ID: &str = "client-id";
const OFFER_FRAGMENT: &str = "#offer=";
const RELAY_SCHEME: &str = "paseo-relay://";
const ORCA_LINK: &str = "orca://";
const ORCA_SCHEME: &str = "orca+ws://";

const OPENCODE_CONNECT: &str = "/auth/connect/";

/// Where the Hermes plugin's session tools name their session, in each call's `_meta`; the
/// MCP calls Hermes makes itself name none.
pub const HERMES_SESSION_META: &str = "sh.uniji/sessionId";

/// Where the hydra extension names the calling session. `uniji-translator`'s tests hold it and
/// [`OPENCODE_SESSION_META`] to the crates this one does not link.
const HYDRA_SESSION_META: &str = "sh.uniji/sessionId";

/// Where `OpenCode` names the session of an MCP call.
const OPENCODE_SESSION_META: &str = "ai.opencode/sessionID";

/// `paseo`, `hydra-acp`, `hermes`, `opencode` and `orca`, in the order `uniji server add --kind` lists them.
#[must_use]
pub fn kinds() -> Vec<ServerKind> {
    vec![paseo(), hydra(), hermes(), opencode(), orca()]
}

fn paseo() -> ServerKind {
    ServerKind {
        name: "paseo",
        connect: Some(|translator, declared| ready(connect_paseo(translator, &declared))),
        read_address: Some(read_pairing_link),
        login: Some(paseo_login),
        translator_dir: Some("paseo"),
        keys: &[],
        session_tools: None,
        recognise: Some(Recognise {
            process: |process| process.mentions("paseo"),
            probe: "/api/health",
            answers: |answer| {
                let ok =
                    answer.status == 200 && answer.json()?.get("status")?.as_str() == Some("ok");
                ok.then(Recognised::default)
            },
            address: str::to_string,
            credential_file: None,
            pairs_by: None,
        }),
        present: None,
        relayed_by_default: true,
    }
}

fn hydra() -> ServerKind {
    ServerKind {
        name: "hydra-acp",
        connect: Some(|translator, declared| {
            ready(connect_with_token(
                translator,
                &declared,
                "--hydra",
                "HYDRA_ACP_TOKEN",
            ))
        }),
        read_address: None,
        login: Some(|asking| {
            Ok(Credential {
                token: Some(asking.required("hydra-acp token")?),
                ..Credential::default()
            })
        }),
        translator_dir: None,
        keys: &[],
        session_tools: Some(ToolCaller::Named(HYDRA_SESSION_META)),
        recognise: Some(Recognise {
            process: |process| process.mentions("hydra-acp"),
            probe: "/",
            answers: |answer| {
                (answer.status == 401 && answer.body.contains("Missing bearer token"))
                    .then(Recognised::default)
            },
            address: |at| format!("ws://{at}"),
            credential_file: Some(".hydra-acp/auth-token"),
            pairs_by: None,
        }),
        present: None,
        relayed_by_default: true,
    }
}

fn hermes() -> ServerKind {
    ServerKind {
        name: "hermes",
        connect: Some(|translator, declared| ready(connect_hermes(translator, &declared))),
        read_address: None,
        login: Some(hermes_login),
        translator_dir: Some("hermes"),
        keys: &[("username", "The dashboard login. Required.")],
        session_tools: Some(ToolCaller::Optional(HERMES_SESSION_META)),
        recognise: Some(Recognise {
            process: |process| process.mentions("hermes"),
            probe: "/api/status",
            answers: hermes_status,
            address: str::to_string,
            credential_file: None,
            pairs_by: None,
        }),
        present: None,
        relayed_by_default: true,
    }
}

fn opencode() -> ServerKind {
    ServerKind {
        name: "opencode",
        connect: Some(|translator, declared| {
            ready(connect_with_token(
                translator,
                &declared,
                "--opencode",
                "OPENCODE_TOKEN",
            ))
        }),
        read_address: Some(|_, address| Ok(read_opencode_link(address))),
        login: Some(|asking| {
            let token = match asking.fields.get(PAIRING_LINK) {
                Some(link) => redeem_opencode_link(link)?,
                None => asking.required("OpenCode token")?,
            };
            Ok(Credential {
                token: Some(token),
                ..Credential::default()
            })
        }),
        translator_dir: None,
        keys: &[],
        session_tools: Some(ToolCaller::Named(OPENCODE_SESSION_META)),
        recognise: Some(Recognise {
            process: |process| process.mentions("opencode"),
            probe: "/auth/connect/uniji-discover",
            answers: |answer| {
                let refused = answer.status == 401
                    && answer.json()?.get("_tag")?.as_str() == Some("UnauthorizedError");
                refused.then(Recognised::default)
            },
            address: |at| format!("http://{at}"),
            credential_file: None,
            pairs_by: Some(
                "Run `opencode pair` and paste the link it prints, or leave it empty to type a token:",
            ),
        }),
        present: None,
        relayed_by_default: true,
    }
}

fn orca() -> ServerKind {
    ServerKind {
        name: "orca",
        connect: Some(|translator, declared| ready(connect_orca(translator, &declared))),
        read_address: Some(read_orca_link),
        login: Some(|asking| {
            let link = match asking.fields.get(PAIRING_LINK) {
                Some(link) => link.clone(),
                None => typed_orca_link(asking)?,
            };
            Ok(Credential {
                fields: [(PAIRING_LINK.to_string(), link.into())].into(),
                ..Credential::default()
            })
        }),
        translator_dir: None,
        keys: &[],
        // Orca passes an agent's MCP call on without naming the chat it came from.
        session_tools: None,
        recognise: None,
        present: None,
        relayed_by_default: true,
    }
}

/// The dashboard's status, which names its version, as no other server's does.
fn hermes_status(answer: &Answer) -> Option<Recognised> {
    if answer.status != 200 {
        return None;
    }
    let status = answer.json()?;
    status.get("config_version")?;
    Some(Recognised {
        version: Some(status.get("version")?.as_str()?.to_string()),
    })
}

fn ready(link: Result<Box<dyn Link>>) -> Linking {
    Box::pin(std::future::ready(link))
}

/// Paseo resumes one session per client id, so two machines must not present one.
pub fn paseo_client_id(declared: &Declared, host: &str) -> String {
    declared.credential.field(CLIENT_ID).map_or_else(
        || format!("uniji-cli-{host}-{}", declared.id.0),
        str::to_string,
    )
}

fn connect_paseo(translator: &Translator, declared: &Declared) -> Result<Box<dyn Link>> {
    let mut command = translator.command("paseo");
    let client_id = paseo_client_id(declared, &crate::device_name());
    if declared.backend.relays() {
        command.arg("--side-by-side");
    }
    command
        .args([
            "--paseo",
            &declared.backend.address,
            "--client-id",
            &client_id,
        ])
        .env_remove("PASEO_PASSWORD")
        .env_remove("PASEO_PAIRING_LINK");
    if let Some(password) = &declared.credential.password {
        command.env("PASEO_PASSWORD", password);
    }
    if let Some(link) = declared.credential.field(PAIRING_LINK) {
        command.env("PASEO_PAIRING_LINK", link);
    }
    translator.spawn(command)
}

fn connect_hermes(translator: &Translator, declared: &Declared) -> Result<Box<dyn Link>> {
    let username = declared
        .backend
        .username()
        .context("a hermes server needs a username: pass --username")?;
    let mut command = translator.command("hermes");
    command
        .args([
            "--hermes",
            &declared.backend.address,
            "--username",
            username,
        ])
        .env_remove("HERMES_DASHBOARD_BASIC_AUTH_PASSWORD");
    if let Some(password) = &declared.credential.password {
        command.env("HERMES_DASHBOARD_BASIC_AUTH_PASSWORD", password);
    }
    translator.spawn(command)
}

/// The link names the host as well as admitting to it, so it is all the translator is given.
fn connect_orca(translator: &Translator, declared: &Declared) -> Result<Box<dyn Link>> {
    let link = declared
        .credential
        .field(PAIRING_LINK)
        .with_context(|| format!("{} has no pairing link: add it again", declared.id))?;
    let mut command = translator.command("orca");
    command.env("ORCA_PAIRING_LINK", link);
    translator.spawn(command)
}

/// The token goes in the environment, since a process list shows arguments.
fn connect_with_token(
    translator: &Translator,
    declared: &Declared,
    address_flag: &str,
    token_variable: &str,
) -> Result<Box<dyn Link>> {
    let token = declared
        .credential
        .token
        .as_deref()
        .with_context(|| format!("{} has no token: add it again", declared.id))?;
    let mut command = translator.command(declared.backend.kind.as_str());
    command
        .args([address_flag, &declared.backend.address])
        .env(token_variable, token);
    translator.spawn(command)
}

/// Keeps the link `opencode pair` prints for the login to trade: its code works once, so it
/// is spent only after the entry passed the checks the file gets.
fn read_opencode_link(address: &str) -> Option<ReadOut> {
    address
        .split_once(OPENCODE_CONNECT)
        .map(|(origin, _)| ReadOut {
            address: origin.to_string(),
            fields: [(PAIRING_LINK.to_string(), address.to_string())].into(),
            host_names_it: true,
        })
}

/// Trades the link `opencode pair` prints for the server's token.
fn redeem_opencode_link(link: &str) -> Result<String> {
    let origin = link.split(OPENCODE_CONNECT).next().unwrap_or_default();
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(10)))
        .http_status_as_error(false)
        .build()
        .into();
    let mut response = agent
        .get(link)
        .header("Accept", "application/json")
        .call()
        .map_err(|_| anyhow!("{origin} did not answer the pairing link"))?;
    match response.status().as_u16() {
        200 => serde_json::from_str::<serde_json::Value>(&response.body_mut().read_to_string()?)
            .ok()
            .and_then(|answer| answer.get("token")?.as_str().map(str::to_string))
            .filter(|token| !token.is_empty())
            .with_context(|| format!("{origin} answered without a token")),
        401 => bail!(
            "{origin} refused the pairing link: it is used or past its five minutes, so run `opencode pair` again"
        ),
        status => bail!("{origin} answered HTTP {status} to the pairing link"),
    }
}

fn paseo_login(asking: &Asking<'_>) -> Result<Credential> {
    let mut credential = Credential {
        password: Some(asking.ask("Paseo password (empty for none)")?)
            .filter(|password| !password.is_empty()),
        ..Credential::default()
    };
    for field in [PAIRING_LINK, CLIENT_ID] {
        if let Some(value) = asking
            .fields
            .get(field)
            .map(String::as_str)
            .or(asking.held.field(field))
        {
            credential.fields.insert(field.into(), value.into());
        }
    }
    Ok(credential)
}

fn hermes_login(asking: &Asking<'_>) -> Result<Credential> {
    if asking.username.is_none() {
        bail!("a hermes server needs a username: pass --username");
    }
    Ok(Credential {
        password: Some(asking.required("Hermes dashboard password")?),
        ..Credential::default()
    })
}

/// The kind whose pairing link `text` is, for one that must not be read as anything else: it lasts,
/// so an error or the configuration file must not hold it.
pub(crate) fn pairing_link_kind(text: &str) -> Option<&'static str> {
    is_orca_link(text.trim()).then_some("orca")
}

fn is_orca_link(text: &str) -> bool {
    text.get(..ORCA_LINK.len())
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case(ORCA_LINK))
}

/// Asks for the link of the host already named, and refuses another's.
fn typed_orca_link(asking: &Asking<'_>) -> Result<String> {
    let link = asking.required("Orca pairing link, which `orca pair --address` prints")?;
    let link = link.trim();
    let named = pairing_address(&asking.translator.program, link, ORCA_SCHEME)?;
    if named != asking.address {
        bail!("that link pairs {named}, not {}", asking.address);
    }
    Ok(link.to_string())
}

/// An Orca pairing link names its host, which `uniji-translator pairing-address` reads since it
/// links the Orca crate this binary does not.
fn read_orca_link(translator: &Translator, address: &str) -> Result<Option<ReadOut>> {
    let address = address.trim();
    if !is_orca_link(address) {
        if address.starts_with(ORCA_SCHEME) {
            return Ok(None);
        }
        bail!("an orca server is added by the link `orca pair --address` prints");
    }
    Ok(Some(ReadOut {
        address: pairing_address(&translator.program, address, ORCA_SCHEME)?,
        fields: [(PAIRING_LINK.to_string(), address.to_string())].into(),
        host_names_it: true,
    }))
}

/// A Paseo pairing link names its relay address, which `uniji-translator pairing-address`
/// reads since it links the Paseo crate this binary does not.
fn read_pairing_link(translator: &Translator, address: &str) -> Result<Option<ReadOut>> {
    if address.starts_with(RELAY_SCHEME) {
        return Ok(Some(ReadOut {
            address: address.to_string(),
            fields: BTreeMap::new(),
            host_names_it: false,
        }));
    }
    if !address.contains(OFFER_FRAGMENT) {
        return Ok(None);
    }
    Ok(Some(ReadOut {
        address: pairing_address(&translator.program, address, RELAY_SCHEME)?,
        fields: [(PAIRING_LINK.to_string(), address.to_string())].into(),
        host_names_it: false,
    }))
}

/// What `uniji-translator pairing-address` reads `link` as, an address of `scheme`.
///
/// # Errors
///
/// When the translator cannot start, refuses the link, or answers with something else.
pub fn pairing_address(program: &std::path::Path, link: &str, scheme: &str) -> Result<String> {
    use std::process::{Command, Stdio};
    let name = crate::translator::PROGRAM;
    let mut child = Command::new(program)
        .arg("pairing-address")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| {
            anyhow!(
                "reading a pairing link needs {name} beside this binary or on PATH ({error}): \
                 install it"
            )
        })?;
    child
        .stdin
        .take()
        .context("the translator's stdin")?
        .write_all(link.as_bytes())
        .with_context(|| format!("handing the pairing link to {name}"))?;
    let output = child
        .wait_with_output()
        .with_context(|| format!("waiting for {name}"))?;
    if !output.status.success() {
        let said = String::from_utf8_lossy(&output.stderr);
        let said = said.trim();
        bail!("{}", said.strip_prefix("uniji: ").unwrap_or(said));
    }
    let address = String::from_utf8(output.stdout)
        .with_context(|| format!("{name} answered with an address that is not UTF-8"))?;
    let address = address.trim();
    if !address.starts_with(scheme) {
        bail!("{name} answered `{address}`, not a {scheme} address");
    }
    Ok(address.to_string())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::os::unix::fs::PermissionsExt as _;
    use std::path::PathBuf;

    use crate::backend::{self, AddContext, AddRequest, Pairing, SshProbe};
    use uniji_client::merge::BackendId;
    use uniji_config::{BackendKind, CredentialStore, SecretStore, UserConfig};

    use super::*;

    const OFFER: &str = "https://app.paseo.sh/#offer=eyJ2IjoyLCJzZXJ2ZXJJZCI6InNydl9hYmMiLCJkYWVtb25QdWJsaWNLZXlCNjQiOiJBQUVDQXdRRkJnY0lDUW9MREEwT0R4QVJFaE1VRlJZWEdCa2FHeHdkSGg4PSIsInJlbGF5Ijp7ImVuZHBvaW50IjoicmVsYXkucGFzZW8uc2g6NDQzIiwidXNlVGxzIjp0cnVlfX0";

    struct Machine {
        _dir: tempfile::TempDir,
        config: PathBuf,
        credentials: CredentialStore,
        secrets: SecretStore,
        translator: Translator,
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

    fn every_kind() -> Vec<ServerKind> {
        crate::server_kind::every(&[])
    }

    #[test]
    fn every_build_offers_vs_code_and_the_translated_kinds_and_relays_each_by_default() {
        let offered: Vec<&str> = every_kind().iter().map(|kind| kind.name).collect();
        assert_eq!(
            offered,
            [
                "uniji",
                "ahp",
                "vscode",
                "paseo",
                "hydra-acp",
                "hermes",
                "opencode",
                "orca",
                "ssh"
            ]
        );
        let relayed: Vec<&str> = every_kind()
            .iter()
            .filter(|kind| kind.relayed_by_default)
            .map(|kind| kind.name)
            .collect();
        assert_eq!(
            relayed,
            ["vscode", "paseo", "hydra-acp", "hermes", "opencode", "orca"]
        );
    }

    fn link(text: &str) -> AddRequest {
        AddRequest {
            source: Some(text.into()),
            ..AddRequest::default()
        }
    }

    fn escaped(text: &str) -> String {
        text.replace(':', "%3A")
            .replace('/', "%2F")
            .replace('#', "%23")
            .replace('=', "%3D")
    }

    impl Machine {
        fn new() -> Self {
            let dir = tempfile::tempdir().expect("tempdir");
            let config = dir.path().join("config").join("config.toml");
            let credentials = CredentialStore::at(dir.path().join("data").join("credentials.json"));
            let secrets = SecretStore::at(dir.path().join("data").join("secrets.json"));
            let translator = Translator {
                program: dir.path().join("bin").join("uniji-translator"),
                data_dir: dir.path().join("data"),
                open_within: None,
            };
            Self {
                _dir: dir,
                config,
                credentials,
                secrets,
                translator,
            }
        }

        fn config(&self) -> UserConfig {
            UserConfig::load_from(&self.config).expect("loads")
        }

        fn add(&self, request: AddRequest, answer: &str) -> Result<String> {
            let ask = |_: &str| Ok(answer.to_string());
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
                    kinds: &every_kind(),
                    relays_by_default: false,
                },
                &mut out,
            )?;
            Ok(String::from_utf8(out).expect("utf-8"))
        }

        /// A `uniji-translator` that keeps the link it is handed on stdin, then runs `then`.
        fn translator_running(&self, then: &str) -> PathBuf {
            let program = &self.translator.program;
            std::fs::create_dir_all(program.parent().expect("dir")).expect("dir");
            let handed = program.with_extension("stdin");
            std::fs::write(
                program,
                format!("#!/bin/sh\ncat > '{}'\n{then}\n", handed.display()),
            )
            .expect("writes");
            std::fs::set_permissions(program, std::fs::Permissions::from_mode(0o755))
                .expect("chmod");
            handed
        }

        fn add_offer(&self) -> Result<String> {
            self.add(
                AddRequest {
                    name: Some("Desk".into()),
                    ..link(&format!(
                        "uniji://server/add?kind=paseo&address={}",
                        escaped(OFFER)
                    ))
                },
                "",
            )
        }
    }

    #[test]
    fn a_hermes_backend_asks_for_its_password_and_keeps_its_username_in_the_file() {
        let machine = Machine::new();
        let said = machine
            .add(
                link("uniji://server/add?kind=hermes&address=https%3A%2F%2Fdash.example.ts.net&username=operator"),
                "hunter2",
            )
            .expect("adds");
        assert!(said.contains("added dash (hermes"), "{said}");
        assert_eq!(
            machine.config().backends["dash"].username(),
            Some("operator")
        );
        assert_eq!(
            machine.credentials.get("dash").expect("reads"),
            Some(Credential {
                password: Some("hunter2".into()),
                ..Credential::default()
            })
        );
    }

    #[test]
    fn a_hermes_backend_without_a_username_or_password_writes_nothing() {
        let machine = Machine::new();
        let err = machine
            .add(link("uniji://server/add?kind=hermes&address=dash"), "pw")
            .expect_err("refused");
        assert!(err.to_string().contains("--username"), "{err}");
        let err = machine
            .add(
                link("uniji://server/add?kind=hermes&address=dash&username=op"),
                "",
            )
            .expect_err("refused");
        assert!(err.to_string().contains("password"), "{err}");
        assert!(!machine.config.exists());
        assert!(!machine.credentials.path().exists());
    }

    #[test]
    fn a_paseo_pairing_link_is_read_by_the_translator_and_the_file_holds_its_relay_form() {
        let machine = Machine::new();
        let handed = machine.translator_running("echo paseo-relay://srv_abc@relay.paseo.sh:443");
        machine.add_offer().expect("adds");
        assert_eq!(std::fs::read_to_string(handed).expect("handed"), OFFER);
        assert_eq!(
            machine.config().backends["desk"].address,
            "paseo-relay://srv_abc@relay.paseo.sh:443"
        );
        let credential = machine
            .credentials
            .get("desk")
            .expect("reads")
            .expect("kept");
        assert_eq!(credential.field(PAIRING_LINK), Some(OFFER));
        assert_eq!(credential.password, None);
        let written = std::fs::read_to_string(&machine.config).expect("reads");
        assert!(!written.contains("offer"), "{written}");
    }

    #[test]
    fn a_paseo_pairing_link_without_the_translator_names_it_and_nothing_is_written() {
        let machine = Machine::new();
        let message = format!("{:#}", machine.add_offer().expect_err("refused"));
        assert!(message.contains("uniji-translator"), "{message}");
        assert!(!machine.config.exists());
        assert!(!machine.credentials.path().exists());
    }

    #[test]
    fn a_pairing_link_the_translator_refuses_says_why_and_nothing_is_written() {
        let machine = Machine::new();
        machine.translator_running("echo 'uniji: the pairing link is unreadable' >&2; exit 1");
        let error = machine.add_offer().expect_err("refused");
        assert_eq!(format!("{error:#}"), "the pairing link is unreadable");
        assert!(!machine.config.exists());
        assert!(!machine.credentials.path().exists());
    }

    #[test]
    fn a_paseo_backend_added_again_keeps_its_client_id() {
        let machine = Machine::new();
        let held = Credential {
            fields: [(CLIENT_ID.to_string(), "kept".into())].into(),
            ..Credential::default()
        };
        machine.credentials.set("desk", held).expect("sets");
        machine
            .add(
                link("uniji://server/add?kind=paseo&address=desk.example"),
                "pw",
            )
            .expect("adds");
        let credential = machine
            .credentials
            .get("desk")
            .expect("reads")
            .expect("kept");
        assert_eq!(credential.field(CLIENT_ID), Some("kept"));
        assert_eq!(credential.password.as_deref(), Some("pw"));
    }

    #[test]
    fn a_paseo_backend_declared_by_its_relay_address_is_named_by_its_name_then_its_kind() {
        let machine = Machine::new();
        let relay = |id: Option<&str>| AddRequest {
            kind: Some(BackendKind::named("paseo")),
            address: Some("paseo-relay://srv@relay.paseo.sh:443".into()),
            id: id.map(Into::into),
            ..AddRequest::default()
        };
        machine.add(relay(None), "").expect("adds");
        machine
            .add(
                AddRequest {
                    name: Some("Desk".into()),
                    ..relay(None)
                },
                "",
            )
            .expect("adds");
        let backends = machine.config().backends;
        assert!(backends.contains_key("paseo"), "{backends:?}");
        assert!(backends.contains_key("desk"), "{backends:?}");
    }

    #[test]
    fn hydra_acp_asks_for_its_token() {
        let machine = Machine::new();
        machine
            .add(
                AddRequest {
                    kind: Some(BackendKind::named("hydra-acp")),
                    address: Some("desk.tail.ts.net".into()),
                    ..AddRequest::default()
                },
                "hydra-token",
            )
            .expect("adds");
        assert_eq!(
            machine
                .credentials
                .get("desk")
                .expect("reads")
                .and_then(|c| c.token)
                .as_deref(),
            Some("hydra-token")
        );
    }

    #[test]
    fn each_machine_presents_its_own_paseo_client_id() {
        let mut declared = Declared {
            id: BackendId("desk".into()),
            backend: UserConfig::parse(
                "[servers.desk]\nkind = \"paseo\"\naddress = \"desk:6767\"\n",
                std::path::Path::new("config.toml"),
            )
            .unwrap()
            .backends["desk"]
                .clone(),
            credential: Credential::default(),
        };
        let laptop = paseo_client_id(&declared, "laptop");
        let studio = paseo_client_id(&declared, "studio");
        assert_ne!(laptop, studio);
        assert!(
            laptop.contains("laptop") && laptop.contains("desk"),
            "{laptop}"
        );

        declared
            .credential
            .fields
            .insert(CLIENT_ID.into(), "kept".into());
        assert_eq!(paseo_client_id(&declared, "laptop"), "kept");
    }

    #[tokio::test]
    async fn every_translated_kind_is_reached_and_one_without_its_token_says_so() {
        let translator = Translator {
            program: "/nonexistent/uniji-translator".into(),
            data_dir: "/nonexistent".into(),
            open_within: None,
        };
        let connectors = crate::tui::connectors(&translator, &every_kind());
        for kind in kinds() {
            assert!(connectors.serves(&kind.kind()), "{}", kind.name);
        }
        for kind in ["hydra-acp", "opencode"] {
            let source = format!("[servers.h]\nkind = \"{kind}\"\naddress = \"h\"\n");
            let config = UserConfig::parse(&source, std::path::Path::new("config.toml")).unwrap();
            let declared = Declared {
                id: BackendId("h".into()),
                backend: config.backends["h"].clone(),
                credential: Credential::default(),
            };
            let Err(refused) = connectors.link(declared).await else {
                panic!("{kind} was started without a token");
            };
            assert_eq!(refused.to_string(), "h has no token: add it again");
        }
    }

    /// Answers one request with `status` and `body`, and returns what it heard.
    fn answering(status: &str, body: &str) -> (String, std::thread::JoinHandle<String>) {
        use std::io::{BufRead as _, BufReader, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let answer = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let heard = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut heard = String::new();
            let mut lines = BufReader::new(stream.try_clone().unwrap());
            while lines.read_line(&mut heard).unwrap() > 2 {}
            stream.write_all(answer.as_bytes()).unwrap();
            heard
        });
        (origin, heard)
    }

    #[test]
    fn an_opencode_pairing_link_is_traded_for_its_token() {
        let machine = Machine::new();
        let (origin, heard) = answering("200 OK", r#"{"token": "redeemed"}"#);
        let said = machine
            .add(
                AddRequest {
                    kind: Some(BackendKind::named("opencode")),
                    address: Some(format!("{origin}/auth/connect/abc")),
                    id: Some("code".into()),
                    ..AddRequest::default()
                },
                "not asked for",
            )
            .expect("adds");
        assert!(heard.join().unwrap().starts_with("GET /auth/connect/abc "));
        assert!(!said.contains("redeemed"), "{said}");
        assert_eq!(machine.config().backends["code"].address, origin);
        let kept = machine.credentials.get("code").expect("reads");
        assert_eq!(
            kept.and_then(|kept| kept.token).as_deref(),
            Some("redeemed")
        );
    }

    const ORCA_PAIRING: &str = "orca://pair?code=c2VjcmV0";

    fn orca_request(address: &str) -> AddRequest {
        AddRequest {
            kind: Some(BackendKind::named("orca")),
            address: Some(address.into()),
            id: Some("desk".into()),
            ..AddRequest::default()
        }
    }

    #[test]
    fn an_orca_pairing_link_is_kept_as_a_credential_alone() {
        let machine = Machine::new();
        let handed = machine.translator_running("echo orca+ws://100.64.0.1:6768");
        let said = machine
            .add(orca_request(ORCA_PAIRING), "not asked for")
            .expect("adds");
        assert_eq!(
            std::fs::read_to_string(handed).expect("handed"),
            ORCA_PAIRING
        );
        assert!(!said.contains("c2VjcmV0"), "{said}");
        let written = std::fs::read_to_string(&machine.config).expect("reads");
        assert!(
            written.contains("orca+ws://100.64.0.1:6768") && !written.contains("c2VjcmV0"),
            "{written}"
        );
        let kept = machine.credentials.get("desk").expect("reads");
        assert_eq!(kept.expect("kept").field(PAIRING_LINK), Some(ORCA_PAIRING));
    }

    #[test]
    fn an_orca_server_named_by_its_address_asks_for_the_link_and_any_other_address_is_refused() {
        let machine = Machine::new();
        machine.translator_running("echo orca+ws://desk:6768");
        machine
            .add(orca_request("orca+ws://desk:6768"), ORCA_PAIRING)
            .expect("adds");
        let kept = machine.credentials.get("desk").expect("reads");
        assert_eq!(kept.expect("kept").field(PAIRING_LINK), Some(ORCA_PAIRING));

        let refused = machine
            .add(orca_request("ws://other:6768"), "")
            .expect_err("no link");
        assert!(refused.to_string().contains("orca pair"), "{refused}");
    }

    #[test]
    fn a_link_typed_for_another_orca_host_is_refused_and_nothing_is_written() {
        let machine = Machine::new();
        machine.translator_running("echo orca+ws://other:6768");
        let refused = machine
            .add(orca_request("orca+ws://desk:6768"), ORCA_PAIRING)
            .expect_err("another host");
        assert_eq!(
            refused.to_string(),
            "that link pairs orca+ws://other:6768, not orca+ws://desk:6768"
        );
        assert!(!machine.config.exists());
        assert!(!machine.credentials.path().exists());
    }

    #[test]
    fn an_orca_pairing_link_given_as_anything_else_is_neither_echoed_nor_kept() {
        let machine = Machine::new();
        let as_kind = |kind: &'static str| AddRequest {
            kind: Some(BackendKind::named(kind)),
            ..orca_request(ORCA_PAIRING)
        };
        for request in [link(ORCA_PAIRING), as_kind("paseo"), as_kind("hydra-acp")] {
            let refused = format!("{:#}", machine.add(request, "pw").expect_err("refused"));
            assert!(refused.contains("--kind orca"), "{refused}");
            assert!(!refused.contains("c2VjcmV0"), "{refused}");
        }
        assert!(!machine.config.exists());
        assert!(!machine.credentials.path().exists());
    }

    #[tokio::test]
    async fn the_orca_translator_is_given_the_link_in_its_environment_and_never_as_an_argument() {
        let machine = Machine::new();
        let program = &machine.translator.program;
        machine.translator_running("");
        let told = program.with_extension("told");
        std::fs::write(
            program,
            format!(
                "#!/bin/sh\nprintf '%s\\n%s' \"$*\" \"$ORCA_PAIRING_LINK\" > '{0}.part'\nmv '{0}.part' '{0}'\n",
                told.display()
            ),
        )
        .expect("writes");
        let config = UserConfig::parse(
            "[servers.desk]\nkind = \"orca\"\naddress = \"orca+ws://desk:6768\"\n",
            std::path::Path::new("config.toml"),
        )
        .unwrap();
        let declared = Declared {
            id: BackendId("desk".into()),
            backend: config.backends["desk"].clone(),
            credential: Credential {
                fields: [(PAIRING_LINK.to_string(), ORCA_PAIRING.into())].into(),
                ..Credential::default()
            },
        };
        let _link = connect_orca(&machine.translator, &declared).expect("starts");
        let said = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Ok(said) = std::fs::read_to_string(&told) {
                    return said;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the translator ran");
        let (arguments, link) = said.split_once('\n').expect("two lines");
        assert!(arguments.ends_with("run orca"), "{arguments}");
        assert!(!arguments.contains("c2VjcmV0"), "{arguments}");
        assert_eq!(link, ORCA_PAIRING);
    }

    #[test]
    fn a_used_opencode_pairing_link_says_to_pair_again_and_writes_nothing() {
        let machine = Machine::new();
        let (origin, _heard) = answering("401 Unauthorized", "");
        let error = machine
            .add(
                AddRequest {
                    kind: Some(BackendKind::named("opencode")),
                    address: Some(format!("{origin}/auth/connect/abc")),
                    ..AddRequest::default()
                },
                "",
            )
            .expect_err("refused");
        assert!(error.to_string().contains("opencode pair"), "{error}");
        assert!(!machine.config.exists());
    }

    #[test]
    fn a_refused_entry_leaves_the_opencode_pairing_link_unspent() {
        let machine = Machine::new();
        machine
            .add(link("uniji://server/add?kind=hydra-acp&address=desk"), "t")
            .expect("adds");
        let error = machine
            .add(
                AddRequest {
                    kind: Some(BackendKind::named("opencode")),
                    address: Some("http://desk/auth/connect/abc".into()),
                    ..AddRequest::default()
                },
                "",
            )
            .expect_err("the id is taken");
        assert!(error.to_string().contains("--id"), "{error}");
    }

    mod discovering {
        use std::cell::RefCell;
        use std::collections::VecDeque;
        use std::io::Read as _;
        use std::net::{IpAddr, TcpListener};
        use std::time::Instant;

        use crate::discover::{
            self, FIRST_LAUNCH_LOOK, Found, Listener, Listeners, Person, Process,
        };

        use super::*;

        struct Table(Vec<Listener>);

        impl Listeners for Table {
            fn listening(&self, _: Instant) -> Result<Vec<Listener>> {
                Ok(self.0.clone())
            }
        }

        fn held_by(command: &str, port: u16) -> Listener {
            Listener {
                ip: IpAddr::from([127, 0, 0, 1]),
                port,
                pid: 1,
                process: Process {
                    command: command.into(),
                    args: command.into(),
                },
            }
        }

        /// Answers every request on a loopback port with `status` and `body`.
        fn serving(status: &str, body: &str) -> u16 {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let answer = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(mut stream) = stream else { continue };
                    let mut heard = [0; 4096];
                    let _ = stream.read(&mut heard);
                    let _ = stream.write_all(answer.as_bytes());
                }
            });
            port
        }

        fn never_answering() -> u16 {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            std::thread::spawn(move || {
                let mut held = Vec::new();
                for stream in listener.incoming() {
                    held.push(stream);
                }
            });
            port
        }

        const HERMES_STATUS: &str =
            r#"{"version":"1.0.7","config_version":59,"gateway_state":"running"}"#;
        const HYDRA_REFUSAL: &str = r#"{"error":"Missing bearer token"}"#;

        /// Every kind of this build, but this machine's VS Code, which a test cannot place.
        fn every_kind() -> Vec<ServerKind> {
            let mut kinds = super::every_kind();
            kinds.retain(|kind| kind.present.is_none());
            kinds
        }

        /// The kind of this machine's VS Code, there or not.
        fn vscode(present: fn() -> bool) -> ServerKind {
            ServerKind {
                present: Some(present),
                ..ServerKind::vscode()
            }
        }

        fn looking_for(kind: ServerKind, declared: &UserConfig) -> Vec<Found> {
            let nothing_listens = Table(Vec::new());
            let within = discover::LOOK;
            discover::discover(&[kind], &nothing_listens, &declared.backends, None, within)
                .expect("looks")
        }

        #[test]
        fn vs_code_is_found_without_a_port_while_it_is_there_and_named_by_its_declaration() {
            let none = UserConfig::default();
            assert!(looking_for(vscode(|| false), &none).is_empty());

            let found = looking_for(vscode(|| true), &none);
            assert_eq!(found.len(), 1);
            assert_eq!((found[0].address(), &found[0].declared_as), (None, &None));
            let printed = |json| {
                let mut out = Vec::new();
                discover::print(&found, json, &mut out).unwrap();
                String::from_utf8(out).unwrap()
            };
            assert!(
                printed(false).contains("vscode  -        -        no"),
                "{}",
                printed(false)
            );
            let document: serde_json::Value = serde_json::from_str(&printed(true)).unwrap();
            let server = &document["servers"][0];
            assert_eq!(server["kind"], "vscode", "{document}");
            assert!(
                server["address"].is_null() && server["port"].is_null(),
                "{document}"
            );

            let declared = UserConfig::parse(
                "[servers.editor]\nkind = \"vscode\"\n",
                std::path::Path::new("config.toml"),
            )
            .unwrap();
            let found = looking_for(vscode(|| true), &declared);
            assert_eq!(found[0].declared_as.as_deref(), Some("editor"));
        }

        #[test]
        fn the_daemon_offers_vs_code_with_a_command_that_names_no_address() {
            let offered = discover::undeclared(
                &[vscode(|| true)],
                &Table(Vec::new()),
                &BTreeMap::new(),
                discover::LOOK,
            );
            assert_eq!(
                offered,
                [uniji_protocol::daemon::DiscoveredServer {
                    kind: "vscode".into(),
                    address: None,
                    command: "uniji server add --kind vscode --relay".into(),
                }]
            );
        }

        #[test]
        fn a_yes_to_vs_code_declares_it_asking_for_nothing_else() {
            let found = looking_for(vscode(|| true), &UserConfig::default());
            let machine = Machine::new();
            let script = Script {
                confirms: RefCell::new([true].into()),
                ..Script::default()
            };
            offering_among(&super::every_kind(), &machine, &found, &script);
            assert_eq!(
                *script.asked.borrow(),
                ["Add this machine's vscode server?"]
            );
            let written = std::fs::read_to_string(&machine.config).unwrap();
            assert_eq!(written.trim(), "[servers.vscode]\nkind = \"vscode\"");
            assert!(machine.secrets.servers().unwrap().is_empty());
        }

        fn found(listeners: Vec<Listener>) -> Vec<Found> {
            discover::discover(
                &every_kind(),
                &Table(listeners),
                &BTreeMap::new(),
                None,
                discover::LOOK,
            )
            .expect("looks")
        }

        #[test]
        fn each_kind_is_found_by_its_process_and_its_answer() {
            let hermes = serving("200 OK", HERMES_STATUS);
            let hydra = serving("401 Unauthorized", HYDRA_REFUSAL);
            let paseo = serving("200 OK", r#"{"status":"ok","timestamp":"now"}"#);
            let opencode = serving(
                "401 Unauthorized",
                r#"{"_tag":"UnauthorizedError","message":"Pairing link expired or already used"}"#,
            );
            let found = found(vec![
                held_by("/home/demo/.hermes/tools/python3", hermes),
                held_by("hydra-acp-daemon", hydra),
                held_by("Paseo Daemon", paseo),
                held_by("/opt/opencode/opencode-cli serve", opencode),
            ]);
            let read: Vec<_> = found
                .iter()
                .map(|found| {
                    (
                        found.kind.name,
                        found.address().unwrap_or_default().to_string(),
                        found.version.clone(),
                    )
                })
                .collect();
            assert_eq!(
                read,
                [
                    (
                        "hermes",
                        format!("127.0.0.1:{hermes}"),
                        Some("1.0.7".into())
                    ),
                    ("hydra-acp", format!("ws://127.0.0.1:{hydra}"), None),
                    ("opencode", format!("http://127.0.0.1:{opencode}"), None),
                    ("paseo", format!("127.0.0.1:{paseo}"), None),
                ]
            );
        }

        #[test]
        fn a_server_on_a_port_other_than_its_usual_one_is_found_and_read_as_declared() {
            let port = serving("401 Unauthorized", HYDRA_REFUSAL);
            assert_ne!(port, 55514);
            let listeners = vec![held_by("hydra-acp-daemon", port)];
            let found = found(listeners.clone());
            assert_eq!(found.len(), 1, "{found:?}");
            assert_eq!(found[0].declared_as, None);

            let config = UserConfig::parse(
                &format!(
                    "[servers.desk]\nkind = \"hydra-acp\"\naddress = \"ws://localhost:{port}\"\n"
                ),
                std::path::Path::new("config.toml"),
            )
            .unwrap();
            let found = discover::discover(
                &every_kind(),
                &Table(listeners),
                &config.backends,
                None,
                discover::LOOK,
            )
            .unwrap();
            assert_eq!(found[0].declared_as.as_deref(), Some("desk"));
        }

        #[test]
        fn the_daemon_offers_only_the_servers_its_configuration_does_not_declare() {
            let declared_port = serving("401 Unauthorized", HYDRA_REFUSAL);
            let free_port = serving("401 Unauthorized", HYDRA_REFUSAL);
            let config = UserConfig::parse(
                &format!(
                    "[servers.desk]\nkind = \"hydra-acp\"\naddress = \"ws://localhost:{declared_port}\"\n"
                ),
                std::path::Path::new("config.toml"),
            )
            .unwrap();
            let offered = discover::undeclared(
                &every_kind(),
                &Table(vec![
                    held_by("hydra-acp-daemon", declared_port),
                    held_by("hydra-acp-daemon", free_port),
                ]),
                &config.backends,
                discover::LOOK,
            );
            assert_eq!(
                offered,
                [uniji_protocol::daemon::DiscoveredServer {
                    kind: "hydra-acp".into(),
                    address: Some(format!("ws://127.0.0.1:{free_port}")),
                    command: format!(
                        "uniji server add --kind hydra-acp --address ws://127.0.0.1:{free_port} --relay"
                    ),
                }]
            );
        }

        #[test]
        fn a_stranger_is_not_offered_on_a_usual_port_or_answering_as_a_kind_does() {
            let answering_as_hermes = serving("200 OK", HERMES_STATUS);
            let found = found(vec![
                held_by("python3 -m http.server", 9119),
                held_by("python3 -m http.server", answering_as_hermes),
                held_by("hermes", serving("404 Not Found", "{}")),
                held_by("hydra-acp-daemon", answering_as_hermes),
            ]);
            assert!(found.is_empty(), "{found:?}");
        }

        #[test]
        fn the_first_launch_waits_on_the_look_no_longer_than_its_bound() {
            assert!(FIRST_LAUNCH_LOOK <= Duration::from_secs(2));
            let started = Instant::now();
            let found = discover::look_at_launch(
                &every_kind(),
                &Table(vec![held_by("hydra-acp-daemon", never_answering())]),
                None,
            )
            .expect("looks");
            let waited = started.elapsed();
            assert!(found.is_empty(), "{found:?}");
            assert!(
                waited < FIRST_LAUNCH_LOOK + Duration::from_millis(500),
                "{waited:?}"
            );
        }

        #[derive(Default)]
        struct Script {
            confirms: RefCell<VecDeque<bool>>,
            lines: RefCell<VecDeque<String>>,
            asked: RefCell<Vec<String>>,
        }

        impl Person for Script {
            fn confirm(&self, question: &str) -> Result<bool> {
                self.asked.borrow_mut().push(question.into());
                Ok(self.confirms.borrow_mut().pop_front().unwrap_or(false))
            }
            fn line(&self, question: &str) -> Result<String> {
                self.asked.borrow_mut().push(question.into());
                Ok(self.lines.borrow_mut().pop_front().unwrap_or_default())
            }
            fn secret(&self, question: &str) -> Result<String> {
                self.asked.borrow_mut().push(question.into());
                Ok("typed".into())
            }
        }

        fn hydra_found(home: &std::path::Path) -> Vec<Found> {
            discover::discover(
                &every_kind(),
                &Table(vec![held_by(
                    "hydra-acp-daemon",
                    serving("401 Unauthorized", HYDRA_REFUSAL),
                )]),
                &BTreeMap::new(),
                Some(home),
                discover::LOOK,
            )
            .unwrap()
        }

        fn offering(machine: &Machine, found: &[Found], script: &Script) {
            offering_among(&every_kind(), machine, found, script);
        }

        fn offering_among(
            kinds: &[ServerKind],
            machine: &Machine,
            found: &[Found],
            script: &Script,
        ) {
            let mut out = Vec::new();
            discover::offer(
                found,
                &std::collections::BTreeSet::new(),
                script,
                &mut |request, ask, mut out| {
                    backend::add(
                        request,
                        &AddContext {
                            config_path: &machine.config,
                            credentials: &machine.credentials,
                            secrets: &machine.secrets,
                            pairing: &NoPairing,
                            translator: &machine.translator,
                            ask,
                            device_name: "laptop",
                            ssh: &NoSsh,
                            kinds,
                            relays_by_default: true,
                        },
                        &mut out,
                    )
                },
                &mut out,
            )
            .unwrap();
        }

        #[test]
        fn a_credential_found_on_disk_is_used_only_after_a_yes_and_the_server_is_relayed() {
            let home = tempfile::tempdir().unwrap();
            std::fs::create_dir_all(home.path().join(".hydra-acp")).unwrap();
            std::fs::write(home.path().join(".hydra-acp/auth-token"), "on-disk\n").unwrap();
            let found = hydra_found(home.path());
            assert!(found[0].credential_file.is_some());

            let machine = Machine::new();
            let script = Script {
                confirms: RefCell::new([true, true].into()),
                ..Script::default()
            };
            offering(&machine, &found, &script);
            assert_eq!(machine.config().backends["hydra-acp"].relay, None);
            let kept = machine.secrets.servers().unwrap().remove("hydra-acp");
            assert_eq!(kept.and_then(|kept| kept.token).as_deref(), Some("on-disk"));

            let machine = Machine::new();
            let script = Script {
                confirms: RefCell::new([true, false].into()),
                ..Script::default()
            };
            offering(&machine, &found, &script);
            let kept = machine.secrets.servers().unwrap().remove("hydra-acp");
            assert_eq!(kept.and_then(|kept| kept.token).as_deref(), Some("typed"));
        }

        #[test]
        fn two_servers_of_one_kind_are_both_added() {
            let home = tempfile::tempdir().unwrap();
            let second = serving("401 Unauthorized", HYDRA_REFUSAL);
            let found = discover::discover(
                &every_kind(),
                &Table(vec![
                    held_by(
                        "hydra-acp-daemon",
                        serving("401 Unauthorized", HYDRA_REFUSAL),
                    ),
                    held_by("hydra-acp-daemon", second),
                ]),
                &BTreeMap::new(),
                Some(home.path()),
                discover::LOOK,
            )
            .unwrap();
            let machine = Machine::new();
            let script = Script {
                confirms: RefCell::new([true, true].into()),
                ..Script::default()
            };
            offering(&machine, &found, &script);
            let backends = machine.config().backends;
            assert_eq!(backends.len(), 2, "{backends:?}");
            let port = found[1].listens.as_ref().unwrap().port;
            assert!(backends.contains_key(&format!("hydra-acp-{port}")));
        }

        #[test]
        fn a_no_adds_nothing_and_a_declared_server_is_not_offered() {
            let home = tempfile::tempdir().unwrap();
            let mut found = hydra_found(home.path());
            let machine = Machine::new();
            let script = Script::default();
            offering(&machine, &found, &script);
            assert!(!machine.config.exists());
            assert_eq!(script.asked.borrow().len(), 1);

            found[0].declared_as = Some("desk".into());
            let script = Script::default();
            offering(&machine, &found, &script);
            assert!(script.asked.borrow().is_empty());
        }
    }
}
