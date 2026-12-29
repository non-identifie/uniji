//! `uniji server discover`: the servers already running on this machine, each told from a
//! stranger by the process holding its port and by what the port answers, and the offer to
//! declare the ones not yet declared. Each kind says how it is recognised, on
//! [`ServerKind::recognise`], or whether it is here at all, on [`ServerKind::present`].

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, IsTerminal as _, Read as _, Write};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result, anyhow, bail};
use uniji_config::{BackendKind, UserBackend};

use crate::backend::AddRequest;
use crate::server_kind::ServerKind;

/// How long `uniji server discover` looks.
pub const LOOK: Duration = Duration::from_secs(5);

/// How long the first launch of bare `uniji` may wait on the look before the client opens.
pub const FIRST_LAUNCH_LOOK: Duration = Duration::from_secs(2);

const OFFERED_FILE: &str = "discover-offered";

const ANSWER_LIMIT: u64 = 64 * 1024;

/// How a kind's server is told from a stranger listening on its port.
#[derive(Debug, Clone, Copy)]
pub struct Recognise {
    /// Whether the process holding a port could be this kind's server.
    pub process: fn(&Process) -> bool,
    /// The path asked of that port, over plain HTTP.
    pub probe: &'static str,
    /// Whether the answer is this kind's.
    pub answers: fn(&Answer) -> Option<Recognised>,
    /// What `[servers.<id>] address` reads for it, from the `host:port` it listens at.
    pub address: fn(&str) -> String,
    /// Where its credential sits on this machine, under the home directory. Only whether it
    /// exists is read while looking.
    pub credential_file: Option<&'static str>,
    /// The question asked for a link the server prints, which then stands for its address
    /// and its credential. An empty answer falls back to asking for the credential.
    pub pairs_by: Option<&'static str>,
}

/// The process holding a listening port, as `ps` names it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Process {
    /// The executable, or the title the process gave itself.
    pub command: String,
    /// Its whole command line, arguments included.
    pub args: String,
}

impl Process {
    /// Whether the command or the command line names `word`, in any case.
    #[must_use]
    pub fn mentions(&self, word: &str) -> bool {
        let word = word.to_ascii_lowercase();
        self.command.to_ascii_lowercase().contains(&word)
            || self.args.to_ascii_lowercase().contains(&word)
    }
}

/// What a port answered to [`Recognise::probe`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    /// The HTTP status.
    pub status: u16,
    /// At most 64 KiB; a longer one is no answer.
    pub body: String,
}

impl Answer {
    /// The body as a JSON object, when it is one.
    #[must_use]
    pub fn json(&self) -> Option<serde_json::Map<String, serde_json::Value>> {
        match serde_json::from_str(&self.body).ok()? {
            serde_json::Value::Object(object) => Some(object),
            _ => None,
        }
    }
}

/// An answer [`Recognise::answers`] took as its kind's.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Recognised {
    /// What it says it runs, when it says.
    pub version: Option<String>,
}

/// One listening TCP socket on this machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listener {
    /// The address it is bound to: unspecified when bound to every interface.
    pub ip: IpAddr,
    /// The TCP port.
    pub port: u16,
    /// The process holding it.
    pub pid: u32,
    /// What that process is.
    pub process: Process,
}

/// Reads this machine's listening sockets.
pub trait Listeners {
    /// Every listening TCP socket, read by `until`.
    ///
    /// # Errors
    ///
    /// When the table cannot be read in time.
    fn listening(&self, until: Instant) -> Result<Vec<Listener>>;
}

/// [`Listeners`] through `lsof` and `ps`.
#[derive(Debug)]
pub struct Lsof;

impl Listeners for Lsof {
    fn listening(&self, until: Instant) -> Result<Vec<Listener>> {
        let table = output_until(
            Command::new("lsof").args(["-nP", "-w", "-iTCP", "-sTCP:LISTEN", "-Fpn"]),
            until,
        )
        .context("reading the listening ports needs lsof")?;
        let sockets = sockets_in(&table);
        let pids: BTreeSet<u32> = sockets.iter().map(|(pid, _, _)| *pid).collect();
        if pids.is_empty() {
            return Ok(Vec::new());
        }
        let pids = pids
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let column = |field: &str| -> Result<BTreeMap<u32, String>> {
            Ok(by_pid(&output_until(
                Command::new("ps").args(["-ww", "-o", field, "-p", &pids]),
                until,
            )?))
        };
        let commands = column("pid=,comm=")?;
        let args = column("pid=,args=")?;
        Ok(sockets
            .into_iter()
            .map(|(pid, ip, port)| Listener {
                ip,
                port,
                pid,
                process: Process {
                    command: commands.get(&pid).cloned().unwrap_or_default(),
                    args: args.get(&pid).cloned().unwrap_or_default(),
                },
            })
            .collect())
    }
}

/// A program's standard output, or an error once `until` passes, the program killed.
fn output_until(command: &mut Command, until: Instant) -> Result<String> {
    let name = command.get_program().to_string_lossy().into_owned();
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .with_context(|| format!("starting {name}"))?;
    let mut stdout = child.stdout.take().context("the program's output")?;
    let reading = std::thread::spawn(move || {
        let mut text = String::new();
        stdout.read_to_string(&mut text).map(|_| text)
    });
    while child.try_wait()?.is_none() {
        if Instant::now() >= until {
            let _ = child.kill();
            let _ = child.wait();
            bail!("{name} did not finish in time");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    reading
        .join()
        .map_err(|_| anyhow!("reading {name}"))?
        .with_context(|| format!("reading {name}"))
}

/// `lsof -F pn`'s records: a `p` line names the process, each `n` line after it a socket.
fn sockets_in(table: &str) -> Vec<(u32, IpAddr, u16)> {
    let mut pid = None;
    let mut sockets = Vec::new();
    for line in table.lines() {
        if let Some(number) = line.strip_prefix('p') {
            pid = number.parse().ok();
        } else if let (Some(name), Some(pid)) = (line.strip_prefix('n'), pid)
            && let Some((host, port)) = name.rsplit_once(':')
            && let Ok(port) = port.parse()
        {
            let host = host.trim_start_matches('[').trim_end_matches(']');
            let ip = if host == "*" {
                Some(IpAddr::from([0, 0, 0, 0]))
            } else {
                host.parse().ok()
            };
            if let Some(ip) = ip {
                sockets.push((pid, ip, port));
            }
        }
    }
    sockets
}

/// `ps -o pid=,<field>=`'s lines, by pid.
fn by_pid(table: &str) -> BTreeMap<u32, String> {
    table
        .lines()
        .filter_map(|line| {
            let (pid, rest) = line.trim_start().split_once(char::is_whitespace)?;
            Some((pid.parse().ok()?, rest.trim().to_string()))
        })
        .collect()
}

/// A server found on this machine.
#[derive(Debug, Clone)]
pub struct Found {
    /// Its kind.
    pub kind: ServerKind,
    /// Where it listens; `None` for a kind that is looked up instead.
    pub listens: Option<Listens>,
    /// What it says it runs, when it says.
    pub version: Option<String>,
    /// The id of the server declared at this machine on that port, when one is.
    pub declared_as: Option<String>,
    /// Where a credential for it sits, which exists; never read while looking.
    pub credential_file: Option<PathBuf>,
}

/// Where a found server listens.
#[derive(Debug, Clone)]
pub struct Listens {
    /// What `[servers.<id>] address` would read.
    pub address: String,
    /// The TCP port, the usual one or not.
    pub port: u16,
    /// How its kind is recognised, and so what adding it asks for.
    pub recognise: Recognise,
}

impl Found {
    /// What `[servers.<id>] address` would read; `None` for a kind that takes none.
    #[must_use]
    pub fn address(&self) -> Option<&str> {
        self.listens
            .as_ref()
            .map(|listens| listens.address.as_str())
    }

    fn port(&self) -> Option<u16> {
        self.listens.as_ref().map(|listens| listens.port)
    }

    fn offered_as(&self) -> String {
        let name = self.kind.name;
        match self.address() {
            Some(address) => format!("the {name} server at {address}"),
            None => format!("this machine's {name} server"),
        }
    }
}

/// The servers `kinds` recognise among `listeners`, each one a process of its kind whose port
/// answers as its kind does, and those that are looked up and are here. Whatever has not
/// answered by `within` is left out.
///
/// # Errors
///
/// When the listening ports cannot be read.
pub fn discover(
    kinds: &[ServerKind],
    listeners: &dyn Listeners,
    declared: &BTreeMap<String, UserBackend>,
    home: Option<&Path>,
    within: Duration,
) -> Result<Vec<Found>> {
    let until = Instant::now() + within;
    let mut found: Vec<_> = kinds
        .iter()
        .filter(|kind| kind.present.is_some_and(|present| present()))
        .map(|kind| Found {
            kind: *kind,
            listens: None,
            version: None,
            declared_as: declared
                .iter()
                .find(|(_, backend)| backend.kind == kind.kind())
                .map(|(id, _)| id.clone()),
            credential_file: None,
        })
        .collect();
    let recognising: Vec<_> = kinds
        .iter()
        .filter_map(|kind| kind.recognise.map(|recognise| (*kind, recognise)))
        .collect();
    if recognising.is_empty() {
        return Ok(found);
    }
    let mut seen = BTreeSet::new();
    let mut candidates = Vec::new();
    for listener in listeners.listening(until)? {
        for (kind, recognise) in &recognising {
            if (recognise.process)(&listener.process) && seen.insert((kind.name, listener.port)) {
                let at = reached_at(listener.ip, listener.port);
                candidates.push((*kind, *recognise, listener.port, at));
            }
        }
    }
    let (told, answers) = mpsc::channel();
    for (index, (_, recognise, _, at)) in candidates.iter().enumerate() {
        let url = format!("http://{at}{}", recognise.probe);
        let told = told.clone();
        let within = until.saturating_duration_since(Instant::now());
        std::thread::spawn(move || {
            let _ = told.send((index, ask(&url, within)));
        });
    }
    drop(told);
    let mut heard = BTreeMap::new();
    while heard.len() < candidates.len() {
        let left = until.saturating_duration_since(Instant::now());
        let Ok((index, answer)) = answers.recv_timeout(left) else {
            break;
        };
        heard.insert(index, answer);
    }
    for (index, answer) in heard {
        let (kind, recognise, port, at) = &candidates[index];
        let Some(recognised) = answer.as_ref().and_then(recognise.answers) else {
            continue;
        };
        found.push(Found {
            kind: *kind,
            listens: Some(Listens {
                address: (recognise.address)(at),
                port: *port,
                recognise: *recognise,
            }),
            version: recognised.version,
            declared_as: declared_id(&kind.kind(), *port, declared),
            credential_file: recognise
                .credential_file
                .zip(home)
                .map(|(file, home)| home.join(file))
                .filter(|path| path.is_file()),
        });
    }
    found.sort_by(|a, b| (a.kind.name, a.port()).cmp(&(b.kind.name, b.port())));
    Ok(found)
}

/// The servers `kinds` find on this machine that `declared` does not hold, each with the
/// command that declares it, as the daemon answers `_sh.uniji/server/discover`. A look that
/// cannot read the listening ports finds nothing.
#[must_use]
pub fn undeclared(
    kinds: &[ServerKind],
    listeners: &dyn Listeners,
    declared: &BTreeMap<String, UserBackend>,
    within: Duration,
) -> Vec<uniji_protocol::daemon::DiscoveredServer> {
    discover(kinds, listeners, declared, None, within)
        .unwrap_or_default()
        .into_iter()
        .filter(|found| found.declared_as.is_none())
        .map(|found| uniji_protocol::daemon::DiscoveredServer {
            command: add_command(found.kind.name, found.address()),
            kind: found.kind.name.to_string(),
            address: found.address().map(str::to_string),
        })
        .collect()
}

/// The command that declares a found server as relayed, quoted for a POSIX shell: an IPv6
/// address's brackets would otherwise read as a glob.
fn add_command(kind: &str, address: Option<&str>) -> String {
    let address = address
        .map(|address| format!(" --address {}", shell_words::quote(address)))
        .unwrap_or_default();
    format!("uniji server add --kind {kind}{address} --relay")
}

/// Where this machine reaches a socket bound at `ip`.
fn reached_at(ip: IpAddr, port: u16) -> String {
    match ip {
        IpAddr::V4(v4) if v4.is_loopback() || v4.is_unspecified() => format!("127.0.0.1:{port}"),
        IpAddr::V6(v6) if v6.is_loopback() || v6.is_unspecified() => format!("[::1]:{port}"),
        IpAddr::V4(v4) => format!("{v4}:{port}"),
        IpAddr::V6(v6) => format!("[{v6}]:{port}"),
    }
}

fn ask(url: &str, within: Duration) -> Option<Answer> {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(within))
        .http_status_as_error(false)
        .proxy(None)
        .build()
        .into();
    let mut response = agent
        .get(url)
        .header("Accept", "application/json")
        .call()
        .ok()?;
    let status = response.status().as_u16();
    let body = response
        .body_mut()
        .with_config()
        .limit(ANSWER_LIMIT)
        .read_to_string()
        .ok()?;
    Some(Answer { status, body })
}

/// The id of a server of `kind` already declared at this machine on `port`.
fn declared_id(
    kind: &BackendKind,
    port: u16,
    declared: &BTreeMap<String, UserBackend>,
) -> Option<String> {
    declared
        .iter()
        .find(|(_, backend)| {
            &backend.kind == kind
                && host_and_port(&backend.address)
                    .is_some_and(|(host, at)| at == port && is_this_machine(&host))
        })
        .map(|(id, _)| id.clone())
}

fn host_and_port(address: &str) -> Option<(String, u16)> {
    let rest = address.split_once("://").map_or(address, |(_, rest)| rest);
    let authority = rest.split(['/', '?', '#']).next()?;
    let host_port = authority.rsplit('@').next()?;
    let (host, port) = host_port.rsplit_once(':')?;
    Some((
        host.trim_start_matches('[')
            .trim_end_matches(']')
            .to_ascii_lowercase(),
        port.parse().ok()?,
    ))
}

fn is_this_machine(host: &str) -> bool {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return ip.is_loopback() || ip.is_unspecified();
    }
    let short = crate::secret_prompt::short_host_name().to_ascii_lowercase();
    host == "localhost" || host.split('.').next() == Some(short.as_str())
}

/// Prints what was found: a table, or `--json`'s document.
///
/// # Errors
///
/// When `out` cannot be written.
pub fn print(found: &[Found], json: bool, out: &mut impl Write) -> Result<()> {
    if json {
        return crate::document::emit(
            &crate::document::DiscoveredList {
                servers: found
                    .iter()
                    .map(|found| crate::document::Discovered {
                        kind: found.kind.kind(),
                        address: found.address().map(str::to_string),
                        port: found.port(),
                        version: found.version.clone(),
                        declared_as: found.declared_as.clone(),
                        credential_file: found
                            .credential_file
                            .as_ref()
                            .map(|path| path.display().to_string()),
                    })
                    .collect(),
            },
            out,
        );
    }
    if found.is_empty() {
        writeln!(out, "no server found on this machine")?;
        return Ok(());
    }
    let kind = width("KIND", found.iter().map(|found| found.kind.name.len()));
    let address = width(
        "ADDRESS",
        found
            .iter()
            .map(|found| found.address().unwrap_or("-").len()),
    );
    let version = width(
        "VERSION",
        found
            .iter()
            .map(|found| found.version.as_deref().unwrap_or("-").len()),
    );
    writeln!(
        out,
        "{:<kind$}  {:<address$}  {:<version$}  DECLARED",
        "KIND", "ADDRESS", "VERSION"
    )?;
    for found in found {
        writeln!(
            out,
            "{:<kind$}  {:<address$}  {:<version$}  {}",
            found.kind.name,
            found.address().unwrap_or("-"),
            found.version.as_deref().unwrap_or("-"),
            found
                .declared_as
                .as_deref()
                .map_or_else(|| "no".to_string(), |id| format!("as {id}")),
        )?;
    }
    Ok(())
}

fn width(header: &str, cells: impl Iterator<Item = usize>) -> usize {
    cells.max().unwrap_or(0).max(header.len())
}

/// Who [`offer`] asks.
pub trait Person {
    /// A yes or a no; anything but a yes is a no.
    ///
    /// # Errors
    ///
    /// When the answer cannot be read.
    fn confirm(&self, question: &str) -> Result<bool>;
    /// A line, shown as it is typed.
    ///
    /// # Errors
    ///
    /// When the answer cannot be read.
    fn line(&self, question: &str) -> Result<String>;
    /// A secret, hidden as it is typed.
    ///
    /// # Errors
    ///
    /// When the answer cannot be read.
    fn secret(&self, question: &str) -> Result<String>;
}

/// [`Person`] on this process's terminal.
#[derive(Debug)]
pub struct Terminal;

impl Terminal {
    /// Whether standard input and standard error are both a terminal.
    #[must_use]
    pub fn present() -> bool {
        std::io::stdin().is_terminal() && std::io::stderr().is_terminal()
    }
}

impl Person for Terminal {
    fn confirm(&self, question: &str) -> Result<bool> {
        let answer = self.line(&format!("{question} [y/N]"))?;
        Ok(matches!(
            answer.trim().to_ascii_lowercase().as_str(),
            "y" | "yes"
        ))
    }

    fn line(&self, question: &str) -> Result<String> {
        eprint!("{question} ");
        std::io::stderr().flush()?;
        let mut line = String::new();
        std::io::stdin()
            .lock()
            .read_line(&mut line)
            .context("reading the answer")?;
        Ok(line.trim().to_string())
    }

    fn secret(&self, question: &str) -> Result<String> {
        crate::secret_prompt::ask_terminal(question)
    }
}

/// Adds one server through `uniji server add`'s path, asking for its secret with the closure.
pub type Add<'a> =
    dyn FnMut(AddRequest, &dyn Fn(&str) -> Result<String>, &mut dyn Write) -> Result<()> + 'a;

/// Offers each server found and not declared, adding those `person` says yes to as `uniji
/// server add` does, so the default instance relays them. A credential found on disk is read
/// only after a yes, and goes only to the server whose process and answer were checked.
///
/// # Errors
///
/// When a question cannot be asked or `out` cannot be written; a server that cannot be added
/// is said so, and the others are still offered.
pub fn offer(
    found: &[Found],
    declared_ids: &BTreeSet<String>,
    person: &dyn Person,
    add: &mut Add<'_>,
    out: &mut dyn Write,
) -> Result<()> {
    let mut taken = declared_ids.clone();
    for found in found.iter().filter(|found| found.declared_as.is_none()) {
        let name = found.kind.name;
        if !person.confirm(&format!("Add {}?", found.offered_as()))? {
            continue;
        }
        let id = free_id(found, &taken);
        let mut request = AddRequest {
            kind: Some(found.kind.kind()),
            address: found.address().map(str::to_string),
            id: Some(id.clone()),
            ..AddRequest::default()
        };
        if found.kind.keys.iter().any(|(key, _)| *key == "username") {
            request.username = Some(person.line(&format!("{name} username:"))?);
        }
        if let Some(question) = found
            .listens
            .as_ref()
            .and_then(|listens| listens.recognise.pairs_by)
        {
            let link = person.line(question)?;
            if !link.is_empty() {
                request.address = Some(link);
            }
        }
        let kept = match &found.credential_file {
            Some(path)
                if person.confirm(&format!(
                    "Use the credential in {}? It goes to this server only",
                    path.display()
                ))? =>
            {
                Some(
                    std::fs::read_to_string(path)
                        .with_context(|| format!("reading {}", path.display()))?
                        .trim()
                        .to_string(),
                )
            }
            _ => None,
        };
        let asked = |question: &str| match &kept {
            Some(kept) => Ok(kept.clone()),
            None => person.secret(question),
        };
        match add(request, &asked, out) {
            Ok(()) => {
                taken.insert(id);
            }
            Err(error) => writeln!(out, "{} not added: {error:#}", found.offered_as())?,
        }
    }
    Ok(())
}

/// The kind's name, or with the port once that is taken, so two servers of a kind both fit.
fn free_id(found: &Found, taken: &BTreeSet<String>) -> String {
    let name = found.kind.name;
    match found.port() {
        Some(port) if taken.contains(name) => format!("{name}-{port}"),
        _ => name.to_string(),
    }
}

/// Whether bare `uniji` looks for servers before it opens: in a terminal, with none declared,
/// and only until it has offered once.
#[must_use]
pub fn offers_at_launch(declared: usize, terminal: bool, offered_before: bool) -> bool {
    declared == 0 && terminal && !offered_before
}

/// Where the first launch records that it offered, so a no is not asked again.
#[must_use]
pub fn offered_marker(data_dir: &Path) -> PathBuf {
    data_dir.join(OFFERED_FILE)
}

/// The first launch's look, bounded by [`FIRST_LAUNCH_LOOK`].
///
/// # Errors
///
/// When the listening ports cannot be read.
pub fn look_at_launch(
    kinds: &[ServerKind],
    listeners: &dyn Listeners,
    home: Option<&Path>,
) -> Result<Vec<Found>> {
    discover(kinds, listeners, &BTreeMap::new(), home, FIRST_LAUNCH_LOOK)
}

/// The home directory a kind's credential file is read under.
#[must_use]
pub fn home() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .map(PathBuf::from)
}

/// Offers the servers on this machine once, on a first launch with none declared;
/// whether it offered. A look that fails opens the client as if it found nothing.
pub(crate) async fn offer_at_launch(
    config: &uniji_config::UserConfig,
    instance: &uniji_config::Instance,
    kinds: &[ServerKind],
) -> bool {
    offer_from(Lsof, config, instance, kinds).await
}

async fn offer_from(
    listeners: impl Listeners + Send + 'static,
    config: &uniji_config::UserConfig,
    instance: &uniji_config::Instance,
    kinds: &[ServerKind],
) -> bool {
    let marker = offered_marker(instance.data_dir());
    if !offers_at_launch(config.backends.len(), Terminal::present(), marker.exists()) {
        return false;
    }
    let instance = instance.clone();
    let kinds = kinds.to_vec();
    tokio::task::spawn_blocking(move || {
        let home = home();
        let found = look_at_launch(&kinds, &listeners, home.as_deref()).unwrap_or_default();
        offer_found(&found, &instance, &kinds, &mut std::io::stderr())
    })
    .await
    .unwrap_or(false)
}

/// Records that the first launch offered, then offers; whether it did.
fn offer_found(
    found: &[Found],
    instance: &uniji_config::Instance,
    kinds: &[ServerKind],
    out: &mut impl Write,
) -> bool {
    if found.is_empty() {
        return false;
    }
    let marker = offered_marker(instance.data_dir());
    let recorded = uniji_config::create_private_dir(instance.data_dir())
        .and_then(|()| std::fs::write(&marker, ""));
    if let Err(error) = recorded {
        let _ = writeln!(
            out,
            "not offering the servers found: cannot write {}: {error}",
            marker.display()
        );
        return false;
    }
    let _ = writeln!(out, "Servers on this machine, not yet declared:");
    let offered = print(found, false, out).and_then(|()| {
        crate::backend::command::offer(found, &BTreeSet::new(), instance, kinds, out)
    });
    if let Err(error) = offered {
        let _ = writeln!(out, "{error:#}");
    }
    true
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used)]

    use std::fs::File;
    use std::net::TcpListener;
    use std::os::fd::OwnedFd;

    use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};

    use super::*;

    const LAUNCH_DATA_DIR: &str = "UNIJI_TEST_LAUNCH_DATA_DIR";

    struct Table(Vec<Listener>);

    impl Listeners for Table {
        fn listening(&self, _: Instant) -> Result<Vec<Listener>> {
            Ok(self.0.clone())
        }
    }

    /// A kind that takes whatever answers, on one loopback port that answers.
    fn a_server_running() -> (ServerKind, Table) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                let _ = stream.read(&mut [0; 4096]);
                let _ = stream.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                );
            }
        });
        let kind = ServerKind {
            recognise: Some(Recognise {
                process: |_| true,
                probe: "/",
                answers: |_| Some(Recognised::default()),
                address: str::to_string,
                credential_file: None,
                pairs_by: None,
            }),
            ..ServerKind::uniji()
        };
        let table = Table(vec![Listener {
            ip: IpAddr::from([127, 0, 0, 1]),
            port,
            pid: 1,
            process: Process {
                command: String::new(),
                args: String::new(),
            },
        }]);
        (kind, table)
    }

    #[test]
    fn an_offer_that_cannot_be_recorded_says_why_and_offers_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        std::fs::write(&data_dir, "a file where the directory belongs").unwrap();
        let (kind, table) = a_server_running();
        let found = look_at_launch(std::slice::from_ref(&kind), &table, None).unwrap();
        assert_eq!(found.len(), 1);

        let mut said = Vec::new();
        let offered = offer_found(
            &found,
            &uniji_config::Instance::at(data_dir.clone()),
            &[kind],
            &mut said,
        );

        let said = String::from_utf8(said).unwrap();
        assert!(!offered);
        let marker = offered_marker(&data_dir);
        assert!(said.contains(&marker.display().to_string()), "{said}");
        assert!(!said.contains("Servers on this machine"), "{said}");
    }

    #[test]
    fn an_answer_whose_body_cannot_be_read_is_no_answer() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                let _ = stream.read(&mut [0; 4096]);
                let _ = stream.write_all(
                    b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 100\r\nConnection: close\r\n\r\ncut",
                );
            }
        });
        assert_eq!(ask(&format!("http://127.0.0.1:{port}/"), LOOK), None);
    }

    fn launch_and_report(data_dir: PathBuf) {
        let (kind, table) = a_server_running();
        let offered = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(offer_from(
                table,
                &uniji_config::UserConfig::default(),
                &uniji_config::Instance::at(data_dir),
                &[kind],
            ));
        writeln!(std::io::stderr(), "offered={offered}").unwrap();
    }

    /// A pseudo-terminal: the side that types and reads, and the side a program runs on.
    fn pseudo_terminal() -> (File, File) {
        let main: OwnedFd = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
        grantpt(&main).unwrap();
        unlockpt(&main).unwrap();
        let name = ptsname(&main, Vec::new()).unwrap();
        let terminal = File::options()
            .read(true)
            .write(true)
            .open(name.to_str().unwrap())
            .unwrap();
        (File::from(main), terminal)
    }

    /// This test binary running `test` again, with `terminal` on stdin and stdout.
    fn relaunched(test: &str, data_dir: &Path, terminal: &File) -> Command {
        let (_, module) = module_path!().split_once("::").unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .arg("--exact")
            .arg(format!("{module}::{test}"))
            .env(LAUNCH_DATA_DIR, data_dir)
            .stdin(Stdio::from(terminal.try_clone().unwrap()))
            .stdout(Stdio::from(terminal.try_clone().unwrap()));
        command
    }

    #[test]
    fn the_first_launch_asks_nothing_where_stderr_is_not_a_terminal() {
        if let Some(data_dir) = std::env::var_os(LAUNCH_DATA_DIR) {
            launch_and_report(data_dir.into());
            return;
        }
        let (mut typing, terminal) = pseudo_terminal();
        let mut echoed = typing.try_clone().unwrap();
        std::thread::spawn(move || std::io::copy(&mut echoed, &mut std::io::sink()));
        // A no, so that a question asked by mistake is answered instead of waited on.
        typing.write_all(b"n\n").unwrap();
        let data_dir = tempfile::tempdir().unwrap();

        let child = relaunched(
            "the_first_launch_asks_nothing_where_stderr_is_not_a_terminal",
            data_dir.path(),
            &terminal,
        )
        .stderr(Stdio::piped())
        .output()
        .unwrap();

        let said = String::from_utf8_lossy(&child.stderr);
        assert!(said.contains("offered=false"), "{said}");
    }

    /// A held stderr lock would hang the signal handler of a secret prompt, which prints
    /// from a thread of its own.
    #[test]
    fn a_waiting_offer_leaves_stderr_to_other_threads() {
        if let Some(data_dir) = std::env::var_os(LAUNCH_DATA_DIR) {
            let data_dir = PathBuf::from(data_dir);
            let marker = offered_marker(&data_dir);
            std::thread::spawn(move || {
                while !marker.exists() {
                    std::thread::sleep(Duration::from_millis(5));
                }
                writeln!(std::io::stderr(), "another thread").unwrap();
            });
            launch_and_report(data_dir);
            return;
        }
        let (mut typing, terminal) = pseudo_terminal();
        let shown = std::io::BufReader::new(typing.try_clone().unwrap());
        let (heard, hearing) = mpsc::channel();
        std::thread::spawn(move || {
            for line in shown.lines().map_while(std::io::Result::ok) {
                let _ = heard.send(line);
            }
        });
        let data_dir = tempfile::tempdir().unwrap();
        let mut child = relaunched(
            "a_waiting_offer_leaves_stderr_to_other_threads",
            data_dir.path(),
            &terminal,
        )
        .stderr(Stdio::from(terminal.try_clone().unwrap()))
        .spawn()
        .unwrap();

        let deadline = Instant::now() + Duration::from_secs(20);
        let heard_while_asking = std::iter::from_fn(|| {
            hearing
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .ok()
        })
        .any(|line| line.contains("another thread"));
        typing.write_all(b"n\n").unwrap();
        child.wait().unwrap();

        assert!(heard_while_asking);
    }

    #[test]
    fn lsofs_records_read_as_sockets() {
        let table = "p616\nf11\nn127.0.0.1:9119\np4\nf6\nn*:4096\nf7\nn[::1]:6767\nnnot-a-socket\n";
        assert_eq!(
            sockets_in(table),
            [
                (616, IpAddr::from([127, 0, 0, 1]), 9119),
                (4, IpAddr::from([0, 0, 0, 0]), 4096),
                (4, IpAddr::from(std::net::Ipv6Addr::LOCALHOST), 6767),
            ]
        );
    }

    #[test]
    fn ps_lines_keep_a_command_with_spaces() {
        let read = by_pid("  616 /usr/bin/python3\n75591 Some Daemon   \n");
        assert_eq!(read.get(&616).map(String::as_str), Some("/usr/bin/python3"));
        assert_eq!(read.get(&75591).map(String::as_str), Some("Some Daemon"));
    }

    #[test]
    fn a_local_address_on_the_port_is_this_machine_and_another_host_is_not() {
        for (address, port) in [
            ("127.0.0.1:9119", 9119),
            ("ws://localhost:55514", 55514),
            ("http://[::1]:4096/", 4096),
        ] {
            let (host, at) = host_and_port(address).unwrap_or_default();
            assert!(is_this_machine(&host) && at == port, "{address}");
        }
        let (host, _) = host_and_port("desk.example:9119").unwrap_or_default();
        assert!(!is_this_machine(&host));
    }

    #[test]
    fn an_add_command_quotes_an_address_a_shell_would_glob() {
        assert_eq!(
            add_command("sample", Some("http://127.0.0.1:8080")),
            "uniji server add --kind sample --address http://127.0.0.1:8080 --relay"
        );
        assert_eq!(
            add_command("sample", Some("[::1]:9119")),
            "uniji server add --kind sample --address '[::1]:9119' --relay"
        );
        assert_eq!(
            add_command("sample", None),
            "uniji server add --kind sample --relay"
        );
    }

    #[test]
    fn the_first_launch_looks_only_with_nothing_declared_in_a_terminal_once() {
        assert!(offers_at_launch(0, true, false));
        assert!(!offers_at_launch(1, true, false));
        assert!(!offers_at_launch(0, false, false));
        assert!(!offers_at_launch(0, true, true));
    }
}
