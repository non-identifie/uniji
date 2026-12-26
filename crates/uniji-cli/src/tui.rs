//! What the terminal client reaches beside this instance's daemon: every backend
//! the configuration file declares, through the connectors this build has.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow, bail};
use tokio::process::Command;
use toml_edit::{DocumentMut, value};

use uniji_client::backends::{Connectors, Declarations, Declared};
use uniji_client::link::Link;
use uniji_client::{ChildLink, HANDSHAKE_TIMEOUT, InitializeRefused, Refused, Unanswered};
use uniji_config::{
    BackendKind, Credential, CredentialStore, SessionList, UserBackend, UserConfig,
};
use uniji_protocol::initialize::Implementation;
use uniji_tui::{Backends, Client};

use crate::adapter::config_edit::{lock_config, table_at, write_config};
use crate::backend;
use crate::exit::{ExitKind, classify, usage};
use crate::server_kind::ServerKind;

/// The program a translator backend is reached through, started as a child
/// process that serves one client on its stdin and stdout.
#[derive(Debug, Clone)]
pub struct Translator {
    /// `uniji-translator`, which runs `run <kind>`: [`crate::translator::program`].
    pub program: PathBuf,
    /// The instance's data directory, handed to the child as `--data-dir`.
    pub data_dir: PathBuf,
    /// How long the child waits for its backend before giving up, as `--open-within`; `None`
    /// leaves the child's own, which falls inside a client's handshake deadline.
    pub open_within: Option<std::time::Duration>,
}

impl Translator {
    /// `<program> --data-dir <dir> run <kind>`, for the caller to add the kind's flags to.
    #[must_use]
    pub fn command(&self, kind: &str) -> Command {
        let mut command = Command::new(&self.program);
        command.arg("--data-dir").arg(&self.data_dir);
        if let Some(within) = self.open_within {
            command
                .arg("--open-within")
                .arg(within.as_secs().to_string());
        }
        command.args(["run", kind]);
        command
    }

    /// Starts `command` as a child serving one client on its stdin and stdout.
    ///
    /// # Errors
    ///
    /// When the program cannot be started.
    pub fn spawn(&self, command: Command) -> Result<Box<dyn Link>> {
        let link = ChildLink::spawn(command)
            .with_context(|| format!("starting the translator {}", self.program.display()))?
            .refusing_with(i32::from(ExitKind::Refused.code()));
        Ok(Box::new(link))
    }
}

/// A kind without a connector stays declared, and fails naming itself when dialled.
pub fn connectors(translator: &Translator, kinds: &[ServerKind]) -> Connectors {
    kinds
        .iter()
        .filter_map(|kind| kind.connect.map(|connect| (kind.kind(), connect)))
        .fold(Connectors::new(), |connectors, (kind, connect)| {
            let translator = translator.clone();
            connectors.with(kind, move |declared| connect(&translator, declared))
        })
}

/// `source` with `terminal.session-list` set to `list`, keeping every other byte.
///
/// # Errors
///
/// When `source` is not TOML, `[terminal]` is not a table, or the file would be
/// refused after the change.
pub fn with_list(source: &str, list: SessionList, path: &Path) -> Result<String> {
    let shown = path.display().to_string();
    let mut document: DocumentMut = source
        .parse()
        .with_context(|| format!("{shown} is not valid TOML"))?;
    let (terminal, _) = table_at(document.as_table_mut(), false, "terminal", &shown)?;
    terminal.insert("session-list", value(list.as_str()));
    let written = document.to_string();
    UserConfig::parse(&written, path)
        .context("the file would be refused after the change, so nothing was written")?;
    Ok(written)
}

/// Keeps `list` as `terminal.session-list` in the configuration file.
///
/// # Errors
///
/// When the file cannot be read, edited or written.
pub fn keep_list(list: SessionList) -> Result<()> {
    let path = crate::config::config_file()?;
    let _lock = lock_config(&path).with_context(|| format!("locking {}", path.display()))?;
    let source = match std::fs::read_to_string(&path) {
        Ok(source) => source,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(error).with_context(|| format!("reading {}", path.display())),
    };
    let written = with_list(&source, list, &path)?;
    write_config(&path, &written).with_context(|| format!("writing {}", path.display()))
}

/// `BatchMode` turns a password, passphrase or host-key prompt into a
/// failure: one would draw over the terminal client.
fn ssh_command(declared: &Declared) -> Command {
    let backend = &declared.backend;
    let mut command = Command::new("ssh");
    command
        .args(["-T", "-o", "BatchMode=yes"])
        .arg(&backend.address)
        .arg(
            backend
                .ssh_command()
                .unwrap_or(crate::backend::DEFAULT_SSH_COMMAND),
        )
        .arg("connect");
    if let Some(instance) = backend.ssh_instance() {
        command.args(["--instance", instance]);
    }
    command
}

pub(crate) fn ssh(declared: &Declared) -> Result<Box<dyn Link>> {
    let link = ChildLink::spawn(ssh_command(declared))
        .context("starting ssh: install the OpenSSH client")?;
    Ok(Box::new(link))
}

/// The declared backends the terminal client connects to and leaves out,
/// starting new sessions on `sessions.server`.
///
/// # Errors
///
/// When `sessions.server` names a backend that is not declared, is off or has
/// no credential, or the credentials cannot be read.
pub fn backends(
    config: &UserConfig,
    credentials: &CredentialStore,
    translator: &Translator,
    kinds: &[ServerKind],
) -> Result<Backends> {
    let start_on = config.sessions.backend.as_deref();
    if let Some(named) = start_on {
        backend::declared(config, named, credentials)?;
    }
    Ok(Backends {
        declared: Declarations::read(&config.backends, credentials)?,
        connectors: connectors(translator, kinds),
        start_on: start_on.map(Into::into),
    })
}

/// The one server `--server` names: the declared one of that id, else a host
/// `ssh` logs in to, which needs nothing declared.
///
/// # Errors
///
/// When the server declared is off or has no credential, or when `named` is
/// neither declared nor something `ssh` takes as a host.
pub fn named_server(
    config: &UserConfig,
    named: &str,
    credentials: &CredentialStore,
) -> Result<Declared> {
    if config.backends.contains_key(named) {
        if named == uniji_tui::LOCAL {
            bail!(
                "a server is declared as `{named}`, the name of this instance's own daemon: \
                 declare it under another id"
            );
        }
        let remote = backend::declared(config, named, credentials)?;
        return Ok(Declared {
            id: remote.id.as_str().into(),
            backend: remote.backend,
            credential: remote.credential,
        });
    }
    refuse_no_host(named)?;
    Ok(Declared {
        id: named.into(),
        backend: UserBackend::ssh(named),
        credential: Credential::default(),
    })
}

fn refuse_no_host(named: &str) -> Result<()> {
    if named == uniji_tui::LOCAL {
        return Err(usage(format!(
            "`{named}` is this instance's own daemon: run `uniji` without --server, or name a \
             host called that as ssh://{named}"
        )));
    }
    // `ssh` would read a leading dash as an option, and some options run a command.
    if named.trim().is_empty() || named.starts_with('-') {
        return Err(usage(format!("--server {named:?} names no host")));
    }
    match named.split_once("://") {
        Some((scheme, _)) if scheme != "ssh" => Err(usage(format!(
            "no server is declared as {named}, and only a host is reached undeclared: name it as \
             ssh://user@host, or pair with its listener through `uniji server add`"
        ))),
        _ => Ok(()),
    }
}

/// Connects to `server` alone.
///
/// # Errors
///
/// When it is not reached, saying why: [`crate::exit::report`] then exits as
/// refused, or as having no server to talk to.
pub async fn reach(
    server: Declared,
    connectors: Connectors,
    client: &Implementation,
    declared: bool,
) -> Result<Client> {
    let named = server.clone();
    Client::reaching_only(server, connectors, client)
        .await
        .map_err(|error| unreached(&named, declared, error))
}

fn unreached(server: &Declared, declared: bool, error: anyhow::Error) -> anyhow::Error {
    let kind = if Refused::within(&error) || error.is::<InitializeRefused>() {
        ExitKind::Refused
    } else {
        ExitKind::NoDaemon
    };
    let error = match error.downcast_ref::<Unanswered>() {
        Some(unanswered) if server.backend.kind == BackendKind::SSH => {
            let (waited, address) = (HANDSHAKE_TIMEOUT.as_secs(), &server.backend.address);
            match &unanswered.last_said {
                Some(said) => anyhow!(
                    "ssh did not connect within {waited}s: try `ssh {address}`. It last said: {said}"
                ),
                None => anyhow!(
                    "ssh said nothing within {waited}s, so the host may not resolve or answer: \
                     try `ssh {address}`"
                ),
            }
        }
        _ => error,
    };
    let id = &server.id;
    let reaching = if declared {
        format!("reaching server {id}")
    } else {
        format!("reaching {id} over SSH, as `uniji server list` shows no server by that name")
    };
    classify(kind, error.context(reaching))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use uniji_client::merge::BackendId;

    fn arguments(translator: &Translator) -> Vec<String> {
        translator
            .command("example")
            .as_std()
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect()
    }

    #[test]
    fn a_translator_is_told_how_long_to_wait_only_when_its_starter_says() {
        let mut translator = Translator {
            program: "/nonexistent/uniji-translator".into(),
            data_dir: "/data".into(),
            open_within: None,
        };
        assert_eq!(
            arguments(&translator),
            ["--data-dir", "/data", "run", "example"]
        );

        translator.open_within = Some(std::time::Duration::from_secs(60));
        assert_eq!(
            arguments(&translator),
            [
                "--data-dir",
                "/data",
                "--open-within",
                "60",
                "run",
                "example"
            ]
        );
    }

    #[tokio::test]
    async fn connectors_serve_the_kinds_that_connect_and_leave_out_the_rest() {
        let translator = Translator {
            program: "/nonexistent/uniji".into(),
            data_dir: "/nonexistent".into(),
            open_within: None,
        };
        let declared_only = ServerKind {
            name: "declared-only",
            connect: None,
            ..ServerKind::uniji()
        };
        let kinds = crate::server_kind::every(&[declared_only]);
        let connectors = connectors(&translator, &kinds);
        assert!(connectors.serves(&uniji_config::BackendKind::UNIJI));
        assert!(connectors.serves(&uniji_config::BackendKind::SSH));
        let config = UserConfig::parse(
            "[servers.h]\nkind = \"declared-only\"\naddress = \"ws://h:55514/acp\"\n",
            std::path::Path::new("config.toml"),
        )
        .unwrap();
        let declared = Declared {
            id: BackendId("h".into()),
            backend: config.backends["h"].clone(),
            credential: Credential::default(),
        };
        let Err(refused) = connectors.link(declared).await else {
            panic!("no connector serves declared-only");
        };
        assert_eq!(
            refused.to_string(),
            "this build leaves out declared-only servers"
        );
    }

    #[test]
    fn a_silent_ssh_is_not_blamed_on_the_daemon() {
        let said = |server: &Declared, declared| {
            let silent = Unanswered { last_said: None };
            format!("{:#}", unreached(server, declared, silent.into()))
        };
        let host = Declared {
            id: "server".into(),
            backend: UserBackend::ssh("me@server"),
            credential: Credential::default(),
        };
        assert_eq!(
            said(&host, true),
            "reaching server server: ssh said nothing within 10s, so the host may not resolve or \
             answer: try `ssh me@server`"
        );
        assert!(said(&host, false).contains("uniji server list"));
        let talked = Unanswered {
            last_said: Some("Warning: Permanently added 'server'".to_string()),
        };
        assert_eq!(
            format!("{:#}", unreached(&host, true, talked.into())),
            "reaching server server: ssh did not connect within 10s: try `ssh me@server`. It last \
             said: Warning: Permanently added 'server'"
        );
        let mut listener = host;
        listener.backend.kind = BackendKind::UNIJI;
        assert!(said(&listener, true).contains("did not answer `initialize`"));
    }

    #[test]
    fn a_server_that_refuses_exits_apart_from_one_not_reached() {
        let server = Declared {
            id: "server".into(),
            backend: UserBackend::ssh("server"),
            credential: Credential::default(),
        };
        let code = |error| crate::exit::code_of(&unreached(&server, true, error));
        assert_eq!(code(InitializeRefused("not you".to_string()).into()), 9);
        assert_eq!(code(Refused("a revoked token".to_string()).into()), 9);
        assert_eq!(code(anyhow!("connection refused")), 3);
    }

    #[test]
    fn an_ssh_backend_runs_connect_on_its_host_allowing_no_prompt() {
        let declared = |table: &str| Declared {
            id: BackendId("server".into()),
            backend: UserConfig::parse(
                &format!("[servers.server]\nkind = \"ssh\"\n{table}"),
                Path::new("config.toml"),
            )
            .unwrap()
            .backends["server"]
                .clone(),
            credential: Credential::default(),
        };
        let argv = |declared: &Declared| {
            let command = ssh_command(declared);
            let command = command.as_std();
            let mut argv = vec![command.get_program().to_string_lossy().into_owned()];
            argv.extend(
                command
                    .get_args()
                    .map(|arg| arg.to_string_lossy().into_owned()),
            );
            argv
        };

        assert_eq!(
            argv(&declared("address = \"server\"\n")),
            [
                "ssh",
                "-T",
                "-o",
                "BatchMode=yes",
                "server",
                "uniji",
                "connect"
            ]
        );
        assert_eq!(
            argv(&declared(
                "address = \"ssh://me@server:2222\"\n[servers.server.ssh]\ncommand = \"~/.local/bin/uniji\"\ninstance = \"work\"\n"
            )),
            [
                "ssh",
                "-T",
                "-o",
                "BatchMode=yes",
                "ssh://me@server:2222",
                "~/.local/bin/uniji",
                "connect",
                "--instance",
                "work"
            ]
        );
    }

    #[test]
    fn the_pin_is_written_in_place_keeping_the_rest_of_the_file() {
        let path = Path::new("config.toml");
        assert_eq!(
            with_list("", SessionList::Pinned, path).expect("written"),
            "[terminal]\nsession-list = \"pinned\"\n"
        );
        let source =
            "# mine\n[terminal]\nglyphs = \"plain\" # kept\n\n[sessions]\nserver = \"desk\"\n";
        let written = with_list(source, SessionList::Pinned, path).expect("written");
        assert_eq!(
            written,
            "# mine\n[terminal]\nglyphs = \"plain\" # kept\nsession-list = \"pinned\"\n\n[sessions]\nserver = \"desk\"\n"
        );
        assert_eq!(
            with_list(&written, SessionList::Drawer, path).expect("written"),
            source.replace("# kept\n", "# kept\nsession-list = \"drawer\"\n")
        );
        assert!(with_list("terminal = 1\n", SessionList::Pinned, path).is_err());
    }
}
