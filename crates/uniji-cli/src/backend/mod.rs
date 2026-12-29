//! `uniji server`: the servers this machine's clients connect to, declared in
//! `config.toml` with their secrets in `credentials.json`.

pub(crate) mod command;
pub(crate) mod config_edit;
#[doc(hidden)]
pub mod link;

use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use uniji_config::{
    BackendKind, Credential, CredentialStore, SecretStore, UserBackend, UserConfig,
};

use crate::adapter::config_edit::{ConfigLock, lock_config, write_config};
use crate::server_kind::{Asking, ServerKind};
use crate::tui::Translator;
use config_edit::{NewBackend, insert_backend, remove_backend, set_kind_key, set_relay};
use link::BackendLink;

/// The backend kind a `uniji://server/add` link declares, or why it cannot be read;
/// `None` for text that is not a link at all.
pub fn link_kind(text: &str) -> Option<Result<BackendKind, String>> {
    link::read(text).map(|read| {
        read.map(|link| link.kind)
            .map_err(|error| error.to_string())
    })
}

/// Trades a `uniji pair` code for a device token.
pub trait Pairing {
    /// `replacing` is the token this machine already holds, so the daemon re-keys it.
    ///
    /// # Errors
    ///
    /// When the daemon cannot be reached, refuses the code, or answers without a token.
    fn trade(&self, url: &str, code: &str, name: &str, replacing: Option<&str>) -> Result<String>;
}

/// [`Pairing`] over HTTP.
#[derive(Debug)]
pub struct UreqPairing {
    agent: ureq::Agent,
}

impl UreqPairing {
    #[must_use]
    /// A client that gives up on a trade after ten seconds.
    pub fn new() -> Self {
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(10)))
            .http_status_as_error(false)
            .build()
            .into();
        Self { agent }
    }
}

impl Default for UreqPairing {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(serde::Serialize)]
struct Trade<'a> {
    code: &'a str,
    name: &'a str,
}

#[derive(serde::Deserialize)]
struct Traded {
    token: String,
}

impl Pairing for UreqPairing {
    fn trade(&self, url: &str, code: &str, name: &str, replacing: Option<&str>) -> Result<String> {
        let mut request = self
            .agent
            .post(url)
            .header("Accept", "application/json")
            .header("Content-Type", "application/json");
        if let Some(token) = replacing {
            request = request.header("Authorization", &format!("Bearer {token}"));
        }
        let mut response = request
            .send(&serde_json::to_vec(&Trade { code, name })?)
            .with_context(|| format!("reaching {url}"))?;
        match response.status().as_u16() {
            200 => {
                let body = response.body_mut().read_to_string()?;
                let traded: Traded = serde_json::from_str(&body)
                    .with_context(|| format!("{url} answered without a token"))?;
                if traded.token.is_empty() {
                    bail!("{url} answered without a token");
                }
                Ok(traded.token)
            }
            401 => bail!(
                "the daemon refused the code: it is used or past its five minutes, so run `uniji pair` on the host again"
            ),
            status => bail!("{url} answered HTTP {status}"),
        }
    }
}

/// Where a `ws://` or `wss://` address trades a pairing code: its path becomes `/pair`.
///
/// # Errors
///
/// When `address` is not a `ws://` or `wss://` address with a host, or is a `ws://` one to a
/// host that is not loopback, on a tailnet or private: the code, and the token it trades for,
/// would cross in cleartext.
pub fn pair_url(address: &str) -> Result<String> {
    let (scheme, rest) = address
        .split_once("://")
        .ok_or_else(|| anyhow!("{address} is not a ws:// or wss:// address"))?;
    let scheme = match scheme.to_ascii_lowercase().as_str() {
        "ws" => "http",
        "wss" => "https",
        _ => bail!("{address} is not a ws:// or wss:// address"),
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if authority.is_empty() {
        bail!("{address} names no host");
    }
    uniji_protocol::credential::refuse_cleartext(scheme == "https", crate::pair::host_of(rest))?;
    Ok(format!(
        "{scheme}://{authority}{}",
        uniji_server::pair::PAIR_PATH
    ))
}

/// What the person typed after `uniji server add`.
#[derive(Debug, Default)]
pub struct AddRequest {
    /// A `uniji://server/add` link, an `ssh://` address, or the id of a backend
    /// already declared.
    pub source: Option<String>,
    /// `--kind`.
    pub kind: Option<BackendKind>,
    /// `--address`.
    pub address: Option<String>,
    /// `--id`: the backend's id in the configuration file.
    pub id: Option<String>,
    /// `--name`: what a client shows the backend as.
    pub name: Option<String>,
    /// `--username`, for a backend that signs in with a password.
    pub username: Option<String>,
    /// `--command`: the `uniji` binary on an `ssh` backend's host.
    pub command: Option<String>,
    /// `--relay` or `--no-relay`: whether the daemon connects to it and serves its sessions.
    /// Neither keeps what a declared server's table says, else the instance's default.
    pub relay: Option<bool>,
    /// `--password-stdin`: a secret was handed over, so none held is moved in its place.
    pub secret_given: bool,
}

/// What [`add`] reaches outside the request: the files, the daemon a code is traded
/// with, and the person.
pub struct AddContext<'a> {
    /// The configuration file the backend is declared in.
    pub config_path: &'a Path,
    /// Where the backend's secret is kept.
    pub credentials: &'a CredentialStore,
    /// Where the secret of a backend the daemon relays is kept.
    pub secrets: &'a SecretStore,
    /// Trades a pairing code for a device token.
    pub pairing: &'a dyn Pairing,
    /// What a kind's address reader starts.
    pub translator: &'a Translator,
    /// Asks for a password or token: the terminal, or `--password-stdin`.
    pub ask: &'a dyn Fn(&str) -> Result<String>,
    /// What the daemon lists this machine as.
    pub device_name: &'a str,
    /// Asks an `ssh` backend's host which Uniji it has.
    pub ssh: &'a dyn SshProbe,
    /// The kinds this build connects to; any other is refused.
    pub kinds: &'a [ServerKind],
    /// Whether this instance relays a kind registered as relayed by default when `relay` is
    /// unset: [`uniji_config::Instance::relays_by_default`].
    pub relays_by_default: bool,
}

impl std::fmt::Debug for AddContext<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AddContext")
            .field("config_path", &self.config_path)
            .field("device_name", &self.device_name)
            .finish_non_exhaustive()
    }
}

struct Draft {
    kind: BackendKind,
    address: String,
    name: Option<String>,
    username: Option<String>,
    code: Option<String>,
    token: Option<String>,
    fields: BTreeMap<String, String>,
    host_names_it: bool,
    command: Option<String>,
    /// The `relay` to write: `None` writes none.
    relay: Option<bool>,
    secret_given: bool,
}

/// The program an `ssh` backend runs on its host when its table names none.
pub const DEFAULT_SSH_COMMAND: &str = "uniji";

/// The line the setup page installs Uniji on a host with.
const INSTALL_LINE: &str = "curl -fsSL https://uniji.sh | sh";

/// Runs one command on an `ssh` backend's host.
pub trait SshProbe {
    /// What `<command> --version` prints on the host at `address`, or `None`
    /// when the host has no such command.
    ///
    /// # Errors
    ///
    /// When SSH cannot log in, or the command fails for another reason.
    fn version(&self, address: &str, command: &str) -> Result<Option<String>>;
}

/// [`SshProbe`] through the OpenSSH client, attended: a new host key or a
/// passphrase is asked for on the terminal, so the person settles it once here
/// rather than under the terminal client, which allows no prompt.
#[derive(Debug)]
pub struct OpenSsh;

/// What a POSIX shell exits with when it finds no such command.
const COMMAND_NOT_FOUND: i32 = 127;
/// What `ssh` exits with when it fails itself, rather than the remote command.
const SSH_FAILED: i32 = 255;

impl SshProbe for OpenSsh {
    fn version(&self, address: &str, command: &str) -> Result<Option<String>> {
        use std::process::{Command, Stdio};
        let output = Command::new("ssh")
            .arg("-T")
            .arg(address)
            .arg(format!("{command} --version"))
            .stdin(Stdio::inherit())
            .stderr(Stdio::inherit())
            .output()
            .context("starting ssh: install the OpenSSH client")?;
        match output.status.code() {
            Some(0) => Ok(Some(
                String::from_utf8_lossy(&output.stdout).trim().to_string(),
            )),
            Some(COMMAND_NOT_FOUND) => Ok(None),
            Some(SSH_FAILED) => {
                bail!("ssh could not log in to {address}: fix the login above, then run this again")
            }
            _ => bail!(
                "`{command} --version` failed on {address} ({})",
                output.status
            ),
        }
    }
}

/// What the host answered, or how to install Uniji there.
fn probed(draft: &Draft, context: &AddContext<'_>) -> Result<String> {
    let command = draft.command.as_deref().unwrap_or(DEFAULT_SSH_COMMAND);
    Ok(match context.ssh.version(&draft.address, command)? {
        Some(version) => format!("{} runs {version}", draft.address),
        None => format!(
            "{} has no `{command}` on the PATH a non-interactive login gets: install Uniji there \
             with `{INSTALL_LINE}`, or pass --command with the binary's full path",
            draft.address
        ),
    })
}

/// `uniji server add`: declares a backend and keeps its secret.
///
/// # Errors
///
/// When the request names no usable backend, a code cannot be traded, a secret cannot be
/// read, or a file cannot be read or written.
pub fn add(request: AddRequest, context: &AddContext<'_>, out: &mut impl Write) -> Result<()> {
    let path = context.config_path;
    let source = read_source(path)?;
    let config = UserConfig::parse(&source, path)?;
    let (id, mut draft, registered) = draft(request, &config, path, context)?;
    let declared = config.backends.get(&id);
    if draft.username.is_none() {
        draft.username = declared.and_then(|declared| declared.username().map(str::to_string));
    }
    let relayed = uniji_config::settled_relay(
        draft.relay.or(declared.and_then(|declared| declared.relay)),
        context.relays_by_default && registered.relayed_by_default,
    );
    plan(&config, &id, &draft)?.apply(&source, &id, &draft, path)?;
    if !draft.kind.needs_credential() {
        let said = if draft.kind == BackendKind::SSH {
            Some(probed(&draft, context)?)
        } else {
            relayed.then(|| "relayed by the daemon once it restarts".to_string())
        };
        let _lock = lock(path)?;
        let added = prepare(&id, &draft, path)?.write(path)?;
        return added_line(out, added, &id, &draft, said);
    }
    if relayed {
        return add_relayed(&id, &draft, declared.is_some(), registered, context, out);
    }
    let held = context.credentials.get(&id)?;
    let relayed_before = match &held {
        None if declared.is_some() => context.secrets.servers()?.remove(&id),
        _ => None,
    };
    let moved = relayed_before.is_some();
    let (credential, said, traded) = match relayed_before {
        Some(kept) if draft.fields.is_empty() && !draft.secret_given => (kept, None, false),
        kept => secret(&draft, held.or(kept), registered, context)?,
    };
    let kept = |err: anyhow::Error| {
        err.context(format!(
            "the credential is kept in {} under {id}; once the file is fixed, run `uniji server add --kind {} --address {} --id {id}` to declare it",
            context.credentials.path().display(),
            draft.kind,
            draft.address
        ))
    };
    let locked = lock(path);
    // A trade revokes the old token and spends the code, so the new token is kept before anything else can fail.
    if traded {
        context.credentials.set(&id, credential.clone())?;
    }
    let _lock = if traded {
        locked.map_err(kept)?
    } else {
        locked?
    };
    let prepared = prepare(&id, &draft, path);
    let prepared = if traded {
        prepared.map_err(kept)?
    } else {
        let prepared = prepared?;
        context.credentials.set(&id, credential)?;
        prepared
    };
    let added = prepared.write(path).map_err(kept)?;
    if moved {
        context.secrets.remove_server(&id)?;
    }
    added_line(out, added, &id, &draft, said)
}

/// Declares a backend the daemon relays. A credential a client held for it moves to the
/// daemon's secrets as it is, so it is asked for only when neither store has one to move.
fn add_relayed(
    id: &str,
    draft: &Draft,
    declared: bool,
    registered: &ServerKind,
    context: &AddContext<'_>,
    out: &mut impl Write,
) -> Result<()> {
    let secrets = context.secrets;
    let kept = secrets.servers()?.remove(id);
    let clients = context.credentials.get(id)?;
    let credential = match &clients {
        Some(held)
            if declared && kept.is_none() && draft.fields.is_empty() && !draft.secret_given =>
        {
            held.clone()
        }
        _ => secret(draft, kept.or_else(|| clients.clone()), registered, context)?.0,
    };
    let _lock = lock(context.config_path)?;
    let prepared = prepare(id, draft, context.config_path)?;
    secrets.set_server(id, credential)?;
    let added = prepared.write(context.config_path).with_context(|| {
        format!(
            "the credential is kept in {} under {id}; once the file is fixed, run this again",
            secrets.path().display()
        )
    })?;
    if clients.is_some() {
        context.credentials.remove(id)?;
    }
    added_line(
        out,
        added,
        id,
        draft,
        Some(format!(
            "relayed by the daemon once it restarts, with the credential in {}",
            secrets.path().display()
        )),
    )
}

fn added_line(
    out: &mut impl Write,
    added: bool,
    id: &str,
    draft: &Draft,
    said: Option<String>,
) -> Result<()> {
    let verb = if added { "added" } else { "kept" };
    if draft.kind.needs_address() {
        writeln!(out, "{verb} {id} ({}, {})", draft.kind, draft.address)?;
    } else {
        writeln!(out, "{verb} {id} ({})", draft.kind)?;
    }
    if let Some(said) = said {
        writeln!(out, "{said}")?;
    }
    Ok(())
}

/// The edit `add` will make, planned on a fresh reading of the file, since a
/// prompt or a trade can sit for minutes.
struct Prepared {
    edit: Edit,
    written: Option<String>,
}

fn prepare(id: &str, draft: &Draft, path: &Path) -> Result<Prepared> {
    let fresh = read_source(path)?;
    let edit = plan(&UserConfig::parse(&fresh, path)?, id, draft)?;
    let written = edit.apply(&fresh, id, draft, path)?;
    Ok(Prepared { edit, written })
}

impl Prepared {
    /// Whether the table is new.
    fn write(self, path: &Path) -> Result<bool> {
        if let Some(written) = &self.written {
            write_config(path, written).with_context(|| format!("writing {}", path.display()))?;
        }
        Ok(matches!(self.edit, Edit::Insert))
    }
}

/// What `add` changes in the file, decided against one reading of it.
enum Edit {
    Insert,
    SetUsername,
    SetCommand,
    Keep,
}

fn plan(config: &UserConfig, id: &str, draft: &Draft) -> Result<Edit> {
    let Some(declared) = config.backends.get(id) else {
        return Ok(Edit::Insert);
    };
    if declared.kind != draft.kind || declared.address != draft.address {
        let at = if declared.kind.needs_address() {
            format!(" at {}", declared.address)
        } else {
            String::new()
        };
        bail!(
            "servers.{id} already declares a {} server{at}: pass --id to add this one under another id, or `uniji server remove {id}` first",
            declared.kind,
        );
    }
    if draft.command.is_some() && declared.ssh_command() != draft.command.as_deref() {
        return Ok(Edit::SetCommand);
    }
    match (declared.username(), draft.username.as_deref()) {
        (None, Some(_)) => Ok(Edit::SetUsername),
        (Some(kept), Some(given)) if kept != given => bail!(
            "servers.{id} logs in as {kept}: `uniji server remove {id}` first to add it as {given}"
        ),
        _ => Ok(Edit::Keep),
    }
}

impl Edit {
    /// The file with the edit made and checked; `None` when nothing changes.
    fn apply(&self, source: &str, id: &str, draft: &Draft, path: &Path) -> Result<Option<String>> {
        let username = draft.username.as_deref();
        let edited = match self {
            Self::Insert => Some(insert_backend(
                source,
                &NewBackend {
                    id,
                    kind: &draft.kind,
                    address: &draft.address,
                    name: draft.name.as_deref(),
                    username,
                    command: draft.command.as_deref(),
                },
                path,
            )?),
            Self::SetUsername => Some(set_kind_key(
                source,
                id,
                &draft.kind,
                "username",
                username.unwrap_or_default(),
                path,
            )?),
            Self::SetCommand => Some(set_kind_key(
                source,
                id,
                &BackendKind::SSH,
                "command",
                draft.command.as_deref().unwrap_or_default(),
                path,
            )?),
            Self::Keep => None,
        };
        let Some(relay) = draft.relay else {
            return Ok(edited);
        };
        let relayed = set_relay(edited.as_deref().unwrap_or(source), id, relay, path)?;
        Ok((relayed != source).then_some(relayed))
    }
}

fn lock(path: &Path) -> Result<ConfigLock> {
    lock_config(path).with_context(|| format!("locking {}", path.display()))
}

fn read_source(path: &Path) -> Result<String> {
    match std::fs::read_to_string(path) {
        Ok(source) => Ok(source),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        Err(err) => Err(err).with_context(|| format!("reading {}", path.display())),
    }
}

/// The id to declare it under, what to declare, and its kind's registration.
fn draft<'a>(
    request: AddRequest,
    config: &UserConfig,
    path: &Path,
    context: &AddContext<'a>,
) -> Result<(String, Draft, &'a ServerKind)> {
    let given = request.source.as_deref().or(request.address.as_deref());
    if let Some(paired) = given.and_then(crate::translated::pairing_link_kind)
        && request.kind.as_ref().map(BackendKind::as_str) != Some(paired)
    {
        bail!("that is an {paired} pairing link: pass it as --kind {paired} --address <link>");
    }
    let link = request.source.as_deref().and_then(link::read).transpose()?;
    let (id, mut draft) = match (link, request.source) {
        (Some(link), _) => (request.id, from_link(link)),
        (None, Some(address)) if is_ssh_address(&address) => {
            (request.id, blank(BackendKind::SSH, address))
        }
        (None, Some(id)) => {
            if request.id.is_some() {
                bail!(
                    "{id} is declared already, so --id has nothing to name: drop it, or pass --kind and --address to add another server"
                );
            }
            let backend = config.backends.get(&id).ok_or_else(|| {
                anyhow!(
                    "{} declares no server {id}: pass a uniji://server/add link, or --kind and --address",
                    path.display()
                )
            })?;
            (Some(id), from_declared(backend))
        }
        (None, None) => {
            let Some(kind) = request.kind else {
                bail!(
                    "name a uniji://server/add link, a declared server's id, or --kind and --address"
                );
            };
            let address = match request.address {
                Some(_) if !kind.needs_address() => {
                    bail!("a {kind} server is looked up on this machine: leave out --address")
                }
                None if kind.needs_address() => {
                    crate::kinds::registered(&kind, context.kinds)?;
                    bail!("a {kind} server needs --address: where it answers")
                }
                address => address.unwrap_or_default(),
            };
            (request.id, blank(kind, address))
        }
    };
    let registered = crate::kinds::registered(&draft.kind, context.kinds)?;
    draft.relay = request.relay;
    draft.secret_given = request.secret_given;
    if let Some(name) = request.name {
        draft.name = Some(name);
    }
    if let Some(username) = request.username {
        draft.username = Some(username);
    }
    if let Some(command) = request.command {
        draft.command = Some(command);
    }
    if let Some(read_address) = registered.read_address
        && let Some(read) = read_address(context.translator, &draft.address)?
    {
        draft.address = read.address;
        draft.fields = read.fields;
        draft.host_names_it = read.host_names_it;
    }
    let id = id.unwrap_or_else(|| derived_id(&draft, draft.name.as_deref()));
    Ok((id, draft, registered))
}

fn blank(kind: BackendKind, address: String) -> Draft {
    Draft {
        kind,
        address,
        name: None,
        username: None,
        code: None,
        token: None,
        fields: BTreeMap::new(),
        host_names_it: true,
        command: None,
        relay: None,
        secret_given: false,
    }
}

fn is_ssh_address(text: &str) -> bool {
    text.get(..6)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("ssh://"))
}

fn from_link(link: BackendLink) -> Draft {
    Draft {
        name: link.name,
        username: link.username,
        code: link.code,
        token: link.token,
        ..blank(link.kind, link.address)
    }
}

fn from_declared(backend: &UserBackend) -> Draft {
    Draft {
        name: backend.name.clone(),
        username: backend.username().map(str::to_string),
        command: backend.ssh_command().map(str::to_string),
        ..blank(backend.kind.clone(), backend.address.clone())
    }
}

/// The address's first host label, else the name, else the kind: `wss://work.example.ts.net` is `work`.
fn derived_id(draft: &Draft, name: Option<&str>) -> String {
    let slug = |text: &str| -> String {
        text.chars()
            .map(|c| c.to_ascii_lowercase())
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
            .collect()
    };
    let address = draft.address.as_str();
    let host = draft
        .host_names_it
        .then(|| {
            let rest = address.split_once("://").map_or(address, |(_, rest)| rest);
            let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
            let host = authority.rsplit('@').next().unwrap_or_default();
            slug(host.split(['.', ':']).next().unwrap_or_default())
        })
        .filter(|host| !host.is_empty() && host.parse::<u8>().is_err());
    host.or_else(|| name.map(slug).filter(|name| !name.is_empty()))
        .unwrap_or_else(|| draft.kind.as_str().to_string())
}

/// The credential to keep, a line about it worth printing, and whether a trade produced it.
fn secret(
    draft: &Draft,
    held: Option<Credential>,
    registered: &ServerKind,
    context: &AddContext<'_>,
) -> Result<(Credential, Option<String>, bool)> {
    let held = held.unwrap_or_default();
    if draft.kind == BackendKind::UNIJI {
        return uniji_secret(draft, &held, context);
    }
    if let Some(token) = &draft.token {
        let mut credential = Credential {
            token: Some(token.clone()),
            fields: held.fields.clone(),
            ..Credential::default()
        };
        credential.fields.extend(
            draft
                .fields
                .iter()
                .map(|(name, value)| (name.clone(), value.clone().into())),
        );
        return Ok((credential, None, false));
    }
    let Some(login) = registered.login else {
        return Ok((Credential::default(), None, false));
    };
    let credential = login(&Asking {
        address: &draft.address,
        translator: context.translator,
        username: draft.username.as_deref(),
        held: &held,
        fields: &draft.fields,
        ask: context.ask,
    })?;
    Ok((credential, None, false))
}

fn uniji_secret(
    draft: &Draft,
    held: &Credential,
    context: &AddContext<'_>,
) -> Result<(Credential, Option<String>, bool)> {
    let (token, said, traded) = match (&draft.code, &draft.token) {
        (Some(code), _) => {
            let url = pair_url(&draft.address)?;
            let replacing = held.token.as_deref();
            let token = context
                .pairing
                .trade(&url, code, context.device_name, replacing)?;
            let said = if replacing.is_some() {
                format!("re-keyed this machine's device, {}", context.device_name)
            } else {
                format!("paired as {}", context.device_name)
            };
            (token, Some(said), true)
        }
        (None, Some(token)) => (token.clone(), None, false),
        (None, None) if held.token.is_some() => {
            (held.token.clone().unwrap_or_default(), None, false)
        }
        (None, None) => bail!(
            "a uniji server pairs with a link: run `uniji pair <address>` on its host, or the pairing command of the translator in front of it, and add the link it prints"
        ),
    };
    Ok((
        Credential {
            token: Some(token),
            ..Credential::default()
        },
        said,
        traded,
    ))
}

struct Listed<'a> {
    id: &'a str,
    kind: &'a BackendKind,
    name: &'a str,
    address: Option<&'a str>,
    off: bool,
    relay: bool,
    credential: bool,
}

/// `uniji server list`, as text or as one JSON document.
///
/// # Errors
///
/// When a credentials or secrets file cannot be read or `out` cannot be written.
pub fn list(
    config: &UserConfig,
    credentials: &CredentialStore,
    secrets: &SecretStore,
    json: bool,
    out: &mut impl Write,
) -> Result<()> {
    let held = credentials.all()?;
    let relayed = if config.backends.values().any(UserBackend::relays) {
        secrets.servers()?
    } else {
        BTreeMap::new()
    };
    let listed: Vec<_> = config
        .backends
        .iter()
        .map(|(id, backend)| Listed {
            id,
            kind: &backend.kind,
            name: backend.name_or(id),
            address: Some(backend.address.as_str()).filter(|address| !address.is_empty()),
            off: backend.off,
            relay: backend.relays(),
            credential: if backend.relays() { &relayed } else { &held }.contains_key(id),
        })
        .collect();
    if json {
        return crate::document::emit(
            &crate::document::BackendList {
                backends: listed
                    .iter()
                    .map(|row| crate::document::Backend {
                        id: row.id.to_string(),
                        kind: row.kind.clone(),
                        name: row.name.to_string(),
                        address: row.address.map(str::to_string),
                        off: row.off,
                        relay: row.relay,
                        credential: row.credential,
                    })
                    .collect(),
            },
            out,
        );
    }
    if listed.is_empty() {
        writeln!(out, "no servers: `uniji server add <link>` declares one")?;
        return Ok(());
    }
    let width = |header: &str, cell: &dyn Fn(&Listed<'_>) -> usize| {
        listed.iter().map(cell).max().unwrap_or(0).max(header.len())
    };
    let id = width("ID", &|row| row.id.chars().count());
    let kind = width("KIND", &|row| row.kind.as_str().len());
    let name = width("NAME", &|row| row.name.chars().count());
    let address = width("ADDRESS", &|row| row.address.unwrap_or("-").chars().count());
    writeln!(
        out,
        "{:<id$}  {:<kind$}  {:<name$}  {:<address$}  {:<3}  {:<5}  CREDENTIAL",
        "ID", "KIND", "NAME", "ADDRESS", "OFF", "RELAY"
    )?;
    let yes = |flag: bool| if flag { "yes" } else { "no" };
    for row in &listed {
        writeln!(
            out,
            "{:<id$}  {:<kind$}  {:<name$}  {:<address$}  {:<3}  {:<5}  {}",
            row.id,
            row.kind.as_str(),
            row.name,
            row.address.unwrap_or("-"),
            yes(row.off),
            yes(row.relay),
            yes(row.credential)
        )?;
    }
    for row in listed
        .iter()
        .filter(|row| row.relay && !row.credential && held.contains_key(row.id))
    {
        writeln!(
            out,
            "{0}: its credential is kept for clients, not the daemon: `uniji server add {0}` moves it",
            row.id
        )?;
    }
    Ok(())
}

/// `uniji server remove`: drops the backend's table and its secret.
///
/// # Errors
///
/// When neither is there, a file cannot be read or written, or `out` cannot be written.
pub fn remove(
    id: &str,
    config_path: &Path,
    credentials: &CredentialStore,
    secrets: &SecretStore,
    settle: &dyn Fn(&mut UserConfig),
    out: &mut impl Write,
) -> Result<()> {
    let lock = lock(config_path)?;
    let source = read_source(config_path)?;
    let mut config = UserConfig::parse(&source, config_path)?;
    settle(&mut config);
    let kind = config
        .backends
        .get(id)
        .map(|backend| (backend.kind.clone(), backend.relays()));
    let (written, removed) = remove_backend(&source, id, config_path)?;
    if written != source {
        write_config(config_path, &written)
            .with_context(|| format!("writing {}", config_path.display()))?;
    }
    let credential = credentials.remove(id)? | secrets.remove_server(id)?;
    drop(lock);
    if !removed.table && !credential {
        bail!("no server {id}: `uniji server list` shows the declared ones");
    }
    writeln!(out, "removed {id}")?;
    if removed.default {
        writeln!(out, "sessions.server named it, so it is removed too")?;
    }
    let (kind, relayed) = kind.unzip();
    if relayed == Some(true) {
        writeln!(out, "the daemon relays it until it restarts")?;
    }
    if kind == Some(BackendKind::UNIJI) {
        writeln!(
            out,
            "the device is not revoked on the host: run `uniji device revoke` there"
        )?;
    }
    Ok(())
}

/// Which server a client connects to.
#[derive(Debug)]
#[non_exhaustive]
pub enum Selection {
    /// This instance's own daemon, started when nothing listens.
    Local,
    /// A declared backend.
    Remote(Box<Remote>),
}

#[derive(Debug)]
/// A declared backend and the secret it connects with.
pub struct Remote {
    /// Its id in the configuration file.
    pub id: String,
    /// Its table in the configuration file.
    pub backend: UserBackend,
    /// Its secret.
    pub credential: Credential,
}

/// `--server` wins over `sessions.server`; with neither, the local daemon.
///
/// # Errors
///
/// When the backend named is not declared, is off, or has no credential.
pub fn select(
    config: &UserConfig,
    flag: Option<&str>,
    credentials: &CredentialStore,
) -> Result<Selection> {
    let Some(id) = flag.or(config.sessions.backend.as_deref()) else {
        return Ok(Selection::Local);
    };
    let remote = declared(config, id, credentials)?;
    Ok(Selection::Remote(Box::new(remote)))
}

pub(crate) fn declared(
    config: &UserConfig,
    id: &str,
    credentials: &CredentialStore,
) -> Result<Remote> {
    let backend = config
        .backends
        .get(id)
        .ok_or_else(|| anyhow!("no server {id}: `uniji server list` shows the declared ones"))?;
    if backend.off {
        bail!("server {id} is off: set `off = false` under [servers.{id}] to connect to it");
    }
    if backend.relays() {
        bail!(
            "server {id} is relayed by the daemon: its sessions are in this instance's own list, so leave out --server and sessions.server"
        );
    }
    let credential = match credentials.get(id)? {
        Some(credential) => credential,
        None if !backend.kind.needs_credential() => Credential::default(),
        None => bail!("server {id} has no credential: add it with `uniji server add`"),
    };
    Ok(Remote {
        id: id.to_string(),
        backend: backend.clone(),
        credential,
    })
}

/// Prints the token the daemon keeps in `file` for relayed server `id`.
pub(crate) fn relay_token(id: &str, file: &Path, out: &mut dyn Write) -> Result<()> {
    let kept: BTreeMap<String, String> = match std::fs::read(file) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .with_context(|| format!("{} is not readable", file.display()))?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => BTreeMap::default(),
        Err(error) => return Err(error).with_context(|| format!("reading {}", file.display())),
    };
    let Some(token) = kept.get(id) else {
        bail!(
            "the daemon holds no token for {id}: declare it with `uniji server add` as a \
             server whose kind takes the session tools, then restart the daemon"
        );
    };
    writeln!(out, "{token}")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_daemons_address_trades_its_code_at_pair() {
        assert_eq!(
            pair_url("wss://work.example.ts.net").expect("reads"),
            "https://work.example.ts.net/pair"
        );
        assert_eq!(
            pair_url("ws://127.0.0.1:8450/ws?x=1").expect("reads"),
            "http://127.0.0.1:8450/pair"
        );
        assert_eq!(pair_url("WSS://work").expect("reads"), "https://work/pair");
        assert!(pair_url("https://work").is_err());
        assert!(pair_url("ws://").is_err());
    }

    #[test]
    fn a_code_is_never_traded_in_cleartext_with_a_host_that_is_not_near() {
        for address in [
            "ws://work:8450",
            "ws://work.local:8450",
            "ws://example.com",
            "ws://203.0.113.7:8450",
            "ws://user@work:8450/ws",
        ] {
            let refused = pair_url(address).expect_err(address);
            assert!(
                refused
                    .downcast_ref::<uniji_protocol::credential::CleartextCredential>()
                    .is_some(),
                "{address}: {refused:#}"
            );
        }
        for address in [
            "ws://localhost:8450",
            "ws://100.64.0.7:8450",
            "ws://[::1]:8450",
            "ws://[fd7a:115c:a1e0::1]:8450/ws",
            "ws://work.example.ts.net:8450",
            "wss://work:8450",
        ] {
            assert!(pair_url(address).is_ok(), "{address}");
        }
    }

    #[test]
    fn an_id_comes_from_the_host_then_the_name_then_the_kind() {
        let id = |kind: &'static str, address: &str, name: Option<&str>, host_names_it| {
            let draft = Draft {
                host_names_it,
                ..blank(BackendKind::named(kind), address.into())
            };
            derived_id(&draft, name)
        };
        assert_eq!(id("uniji", "wss://work.example.ts.net", None, true), "work");
        assert_eq!(id("other", "desk.tail.ts.net:6767", None, true), "desk");
        assert_eq!(id("other", "other+wss://Desk", None, true), "desk");
        assert_eq!(
            id("uniji", "ws://127.0.0.1:8450", Some("Home Box"), true),
            "homebox"
        );
        assert_eq!(
            id("other", "relay://srv@relay.example:443", None, false),
            "other"
        );
    }
}
