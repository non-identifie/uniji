//! How `uniji pair` finds the address a device dials when none is given: the tunnel's, the
//! tailnet's, or, with neither, the question that turns the tunnel on.

use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result};
use serde_json::Value;
use toml_edit::{DocumentMut, value};
use uniji_config::{Instance, UserConfig};

use crate::adapter::config_edit::{lock_config, table_at, write_config};
use crate::exit::{ExitKind, Failure, usage};

/// The loopback port `brew services` and `uniji-service` run the daemon on.
const DEFAULT_PORT: u16 = 8450;
const TAILSCALE_WAIT: Duration = Duration::from_secs(2);
const TUNNEL_WAIT: Duration = Duration::from_secs(60);
const DEFAULT_SERVER: &str = "opentunnel.xyz";

#[derive(clap::Args)]
pub(crate) struct PairArgs {
    /// The address a device dials, `ws://HOST:PORT` or `wss://HOST`. When absent: the
    /// daemon's tunnel if it is on, else the address Tailscale serves the daemon at, else
    /// a terminal is asked whether to turn the tunnel on.
    address: Option<String>,

    /// Turn the tunnel on without asking, for a script or an agent whose person agreed: a
    /// third party's relay then reaches the daemon from the internet. Restarts the daemon.
    #[arg(long, conflicts_with = "address")]
    tunnel: bool,

    /// The name the device lists the server under; this machine's short hostname when absent.
    #[arg(long)]
    name: Option<String>,

    #[command(flatten)]
    output: crate::JsonArg,
}

/// Runs `uniji pair`.
pub(crate) fn run(args: PairArgs, instance: &Instance) -> Result<()> {
    let err = &mut std::io::stderr();
    let address = match args.address {
        Some(address) => Some(address),
        None => find(args.tunnel, args.output.json, instance, err)?,
    };
    let Some(address) = address else {
        return Ok(());
    };
    crate::pair::print_code(
        &crate::pair::devices_path(instance)?,
        &address,
        Some(
            &args
                .name
                .unwrap_or_else(crate::secret_prompt::short_host_name),
        ),
        args.output.json,
        &mut std::io::stdout().lock(),
        err,
    )
}

/// What Tailscale does with the daemon's port.
#[derive(Debug, PartialEq, Eq)]
enum Served {
    No,
    Tailnet(String),
    Public(String),
}

/// Reads `tailscale serve status --json` for the route whose proxy is `port` on loopback. A
/// route on the tailnet alone is preferred to one Funnel opens to the internet.
fn served(status: &str, port: u16) -> Served {
    let Ok(status) = serde_json::from_str::<Value>(status) else {
        return Served::No;
    };
    let services = status["Services"].as_object().into_iter().flatten();
    let mut public = None;
    for config in std::iter::once(&status).chain(services.map(|(_, service)| service)) {
        for (host_port, web) in config["Web"].as_object().into_iter().flatten() {
            let Some((host, served_port)) = host_port.rsplit_once(':') else {
                continue;
            };
            let proxies_here = web["Handlers"]["/"]["Proxy"]
                .as_str()
                .is_some_and(|proxy| is_loopback_port(proxy, port));
            if !proxies_here || config["TCP"][served_port]["HTTPS"] != Value::Bool(true) {
                continue;
            }
            let address = match served_port {
                "443" => format!("wss://{host}"),
                _ => format!("wss://{host}:{served_port}"),
            };
            if config["AllowFunnel"][host_port] == Value::Bool(true) {
                public.get_or_insert(address);
            } else {
                return Served::Tailnet(address);
            }
        }
    }
    public.map_or(Served::No, Served::Public)
}

fn is_loopback_port(proxy: &str, port: u16) -> bool {
    let authority = proxy.strip_prefix("http://").unwrap_or(proxy);
    let authority = authority.trim_end_matches('/');
    ["127.0.0.1", "localhost", "[::1]"]
        .iter()
        .any(|host| authority == format!("{host}:{port}"))
}

/// What ends with a restarted daemon.
#[derive(Debug, PartialEq, Eq)]
struct Restart {
    program: PathBuf,
    args: Vec<String>,
    instance: Option<String>,
}

impl Restart {
    /// The restart of the supervisor whose job file is `job`, with `uniji-service` found by
    /// `service`.
    fn of(job: &Path, service: impl FnOnce() -> PathBuf) -> Self {
        let label = job.file_stem().unwrap_or_default().to_string_lossy();
        if label.starts_with("sh.brew.") || label.starts_with("homebrew.") {
            return Self {
                program: "brew".into(),
                args: ["services", "restart", "uniji"].map(str::to_owned).into(),
                instance: None,
            };
        }
        Self {
            program: service(),
            args: vec!["restart".to_owned()],
            instance: label
                .strip_prefix("sh.uniji.")
                .and_then(|rest| rest.strip_suffix(".daemon"))
                .map(str::to_owned),
        }
    }

    fn command(&self) -> Command {
        let mut command = Command::new(&self.program);
        command.args(&self.args);
        match &self.instance {
            Some(instance) => command.env("UNIJI_INSTANCE", instance),
            None => command.env_remove("UNIJI_INSTANCE"),
        };
        command
    }

    /// Where the job's daemon logs, as the Homebrew formula and `uniji-service` set it.
    fn log(&self) -> String {
        if self.program == Path::new("brew") {
            return "$(brew --prefix)/var/log/uniji.log".to_owned();
        }
        let slug = self.instance.as_ref().map(|slug| format!("-{slug}"));
        format!(
            "~/.local/state/uniji{}/daemon.log",
            slug.unwrap_or_default()
        )
    }

    fn shown(&self) -> String {
        let program = self.program.file_name().unwrap_or_default();
        let command = format!("{} {}", program.to_string_lossy(), self.args.join(" "));
        match &self.instance {
            Some(instance) => format!("UNIJI_INSTANCE={instance} {command}"),
            None => command,
        }
    }
}

/// What finding a route reads and does outside this process.
trait Machine {
    /// `tailscale serve status --json`, when Tailscale answers.
    fn serve_status(&self) -> Option<String>;
    /// Whether Tailscale is signed in and connected.
    fn on_a_tailnet(&self) -> bool;
    /// The restart of whatever supervises the daemon.
    fn supervisor(&self) -> Option<Restart>;
    fn restart(&self, restart: &Restart) -> Result<()>;
    /// The tunnel's address, once the daemon has written it, or `None` past the wait.
    fn await_tunnel(&self) -> Result<Option<String>>;
}

struct ThisMachine<'a> {
    instance: &'a Instance,
}

impl Machine for ThisMachine<'_> {
    fn serve_status(&self) -> Option<String> {
        tailscale(&["serve", "status", "--json"])
    }

    fn on_a_tailnet(&self) -> bool {
        tailscale(&["status", "--json"])
            .and_then(|status| serde_json::from_str::<Value>(&status).ok())
            .is_some_and(|status| status["BackendState"] == "Running")
    }

    fn supervisor(&self) -> Option<Restart> {
        self.instance
            .supervisor_job()
            .map(|job| Restart::of(&job, uniji_service))
    }

    fn restart(&self, restart: &Restart) -> Result<()> {
        let status = restart
            .command()
            .stdin(Stdio::null())
            .stdout(std::io::stderr())
            .status()
            .with_context(|| format!("running `{}`", restart.shown()))?;
        anyhow::ensure!(
            status.success(),
            "`{}` failed ({status}); the tunnel is on in config.toml, and starts with the daemon",
            restart.shown()
        );
        Ok(())
    }

    fn await_tunnel(&self) -> Result<Option<String>> {
        let file = self.instance.opentunnel_address_file();
        poll_until(Instant::now() + TUNNEL_WAIT, || {
            crate::pair::written_tunnel_address(&file)
        })
    }
}

/// Read until `read` answers, `deadline` passes, or it fails, which ends the wait at once.
fn poll_until(
    deadline: Instant,
    mut read: impl FnMut() -> Result<Option<String>>,
) -> Result<Option<String>> {
    loop {
        if let Some(address) = read()? {
            return Ok(Some(address));
        }
        if Instant::now() >= deadline {
            return Ok(None);
        }
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// `uniji-service` beside this binary, where Homebrew and the installer put it, else on PATH.
fn uniji_service() -> PathBuf {
    std::env::current_exe()
        .ok()
        .map(|exe| exe.with_file_name("uniji-service"))
        .filter(|beside| beside.is_file())
        .unwrap_or_else(|| "uniji-service".into())
}

fn tailscale(args: &[&str]) -> Option<String> {
    const MAC_APP: &str = "/Applications/Tailscale.app/Contents/MacOS/Tailscale";
    ["tailscale", MAC_APP]
        .iter()
        .find_map(|program| answer_within(Command::new(program).args(args), TAILSCALE_WAIT))
}

/// What `command` prints, when it succeeds within `limit`. It is killed past that.
fn answer_within(command: &mut Command, limit: Duration) -> Option<String> {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let mut stdout = child.stdout.take()?;
    let (sender, printed) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut text = String::new();
        let read = std::io::Read::read_to_string(&mut stdout, &mut text);
        let _ = sender.send(read.is_ok().then_some(text));
    });
    let deadline = std::time::Instant::now() + limit;
    let text = printed.recv_timeout(limit).ok().flatten();
    let succeeded = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status.success(),
            Ok(None) if text.is_some() && std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                break false;
            }
        }
    };
    text.filter(|_| succeeded)
}

/// What `uniji pair` with no address was asked, and how it may ask back.
struct Request<'a> {
    /// `--tunnel`: the person already agreed.
    tunnel: bool,
    /// The person's answers, when a terminal is there to give them.
    answers: Option<&'a mut dyn BufRead>,
    /// Whether this build carries the tunnel's client.
    has_client: bool,
    config_file: &'a Path,
    config: &'a UserConfig,
    address_file: &'a Path,
    /// The log of a daemon that no job supervises.
    daemon_log: &'a Path,
}

/// The address to print a code for, or `None` when the person declined the tunnel.
///
/// # Errors
///
/// When there is no route and nobody to ask, the tunnel cannot be turned on, or it does not
/// come up in time.
fn find(
    tunnel: bool,
    json: bool,
    instance: &Instance,
    err: &mut impl Write,
) -> Result<Option<String>> {
    use std::io::IsTerminal as _;

    let config_file = crate::config::config_file()?;
    let config = uniji_config::layers::Layered::load(&[])?.config;
    let stdin = std::io::stdin();
    let mut stdin =
        (!json && stdin.is_terminal() && std::io::stderr().is_terminal()).then(|| stdin.lock());
    let request = Request {
        tunnel,
        answers: stdin.as_mut().map(|stdin| stdin as &mut dyn BufRead),
        has_client: cfg!(feature = "opentunnel"),
        config_file: &config_file,
        config: &config,
        address_file: &instance.opentunnel_address_file(),
        daemon_log: &instance.daemon_log(),
    };
    route(request, &ThisMachine { instance }, err)
}

fn route(
    request: Request<'_>,
    machine: &impl Machine,
    err: &mut impl Write,
) -> Result<Option<String>> {
    if request.tunnel && !request.has_client {
        return Err(usage(
            "this build has no OpenTunnel client; reach the daemon over Tailscale",
        ));
    }
    let port = request
        .config
        .listener_address(request.config_file)?
        .map_or(DEFAULT_PORT, |address| address.port());
    let on = request.config.opentunnel.on && request.has_client;
    if on && !request.tunnel {
        let address = match crate::pair::written_tunnel_address(request.address_file)? {
            Some(address) => address,
            None => wait_for_tunnel(machine, request.daemon_log, err)?,
        };
        if let Some(Served::Tailnet(private)) =
            machine.serve_status().map(|status| served(&status, port))
        {
            writeln!(
                err,
                "a code for the tunnel; on your tailnet, `uniji pair {private}` stays private"
            )?;
        }
        return Ok(Some(address));
    }
    if !request.tunnel {
        match machine
            .serve_status()
            .map_or(Served::No, |status| served(&status, port))
        {
            Served::Tailnet(address) => return Ok(Some(address)),
            Served::Public(address) => anyhow::bail!(
                "Tailscale Funnel serves this daemon to the whole internet at {address}; turn it \
                 off with `tailscale funnel reset`, then `tailscale serve --bg {port}`"
            ),
            Served::No => {}
        }
        let offer = Offer {
            port,
            on_a_tailnet: machine.on_a_tailnet(),
            server: request
                .has_client
                .then(|| server_host(request.config.opentunnel.server.as_deref())),
        };
        write!(err, "{offer}")?;
        let Some(answers) = request.answers.filter(|_| request.has_client) else {
            return Err(Failure::error(
                ExitKind::RequiresAction,
                if request.has_client {
                    "no route to this machine yet: the person picks one, and `uniji pair --tunnel` \
                     turns OpenTunnel on once they agree"
                } else {
                    "no route to this machine yet"
                },
            ));
        };
        if !agreed(answers, err)? {
            return Ok(None);
        }
    }
    turn_on(
        on,
        request.config_file,
        request.address_file,
        request.daemon_log,
        machine,
        err,
    )
    .map(Some)
}

fn agreed(answers: &mut dyn BufRead, err: &mut impl Write) -> Result<bool> {
    write!(err, "\nTurn on OpenTunnel? [y/N] ")?;
    err.flush()?;
    let mut answer = String::new();
    answers.read_line(&mut answer).context("reading stdin")?;
    Ok(matches!(
        answer.trim().to_ascii_lowercase().as_str(),
        "y" | "yes"
    ))
}

fn turn_on(
    already: bool,
    config_file: &Path,
    address_file: &Path,
    daemon_log: &Path,
    machine: &impl Machine,
    err: &mut impl Write,
) -> Result<String> {
    if !already {
        keep_on(config_file)?;
        let Some(restart) = machine.supervisor() else {
            return Err(Failure::error(
                ExitKind::RequiresAction,
                "the tunnel is on in config.toml: restart the daemon, then run `uniji pair` again",
            ));
        };
        writeln!(err, "restarting the daemon: {}", restart.shown())?;
        forget(address_file)?;
        machine.restart(&restart)?;
    }
    wait_for_tunnel(machine, daemon_log, err)
}

fn wait_for_tunnel(
    machine: &impl Machine,
    daemon_log: &Path,
    err: &mut impl Write,
) -> Result<String> {
    writeln!(
        err,
        "waiting for the tunnel; the first time takes about 20 seconds"
    )?;
    machine.await_tunnel()?.ok_or_else(|| {
        let log = machine
            .supervisor()
            .map_or_else(|| daemon_log.display().to_string(), |job| job.log());
        Failure::error(
            ExitKind::TimedOut,
            format!(
                "the tunnel is not up after 60 seconds. A running daemon keeps trying, and its \
                 log, {log}, says why; run `uniji pair` again later"
            ),
        )
    })
}

/// A supervisor returns before its daemon has removed the address an earlier tunnel left.
fn forget(address_file: &Path) -> Result<()> {
    match std::fs::remove_file(address_file) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            Err(error).with_context(|| format!("removing {}", address_file.display()))
        }
        _ => Ok(()),
    }
}

fn keep_on(path: &Path) -> Result<()> {
    let _lock = lock_config(path).with_context(|| format!("locking {}", path.display()))?;
    let source = match std::fs::read_to_string(path) {
        Ok(source) => source,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(error).with_context(|| format!("reading {}", path.display())),
    };
    let written = with_tunnel_on(&source, path)?;
    write_config(path, &written).with_context(|| format!("writing {}", path.display()))
}

/// `source` with `opentunnel.on` true, keeping every other byte.
fn with_tunnel_on(source: &str, path: &Path) -> Result<String> {
    let shown = path.display().to_string();
    let mut document: DocumentMut = source
        .parse()
        .with_context(|| format!("{shown} is not valid TOML"))?;
    let (table, _) = table_at(document.as_table_mut(), false, "opentunnel", &shown)?;
    if let Some(on) = table.get_mut("on").and_then(toml_edit::Item::as_value_mut) {
        let decor = on.decor().clone();
        *on = true.into();
        *on.decor_mut() = decor;
    } else {
        table.insert("on", value(true));
    }
    let written = document.to_string();
    UserConfig::parse(&written, path)
        .context("the file would be refused after the change, so nothing was written")?;
    Ok(written)
}

fn server_host(server: Option<&str>) -> String {
    let Some(server) = server else {
        return DEFAULT_SERVER.to_owned();
    };
    let rest = server.split_once("://").map_or(server, |(_, rest)| rest);
    rest.split('/').next().unwrap_or(rest).to_owned()
}

/// The routes a person picks between.
struct Offer {
    port: u16,
    on_a_tailnet: bool,
    /// The relay's host, when this build can dial one.
    server: Option<String>,
}

impl std::fmt::Display for Offer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = match self.server {
            Some(_) => "There are two:",
            None => "There is one:",
        };
        writeln!(f, "No route to this machine yet. {count}\n")?;
        writeln!(
            f,
            "  Tailscale (recommended): a private network only your own devices join."
        )?;
        if !self.on_a_tailnet {
            writeln!(
                f,
                "  It needs a Tailscale account, on this machine and on the phone."
            )?;
        }
        writeln!(f, "    tailscale serve --bg {}", self.port)?;
        writeln!(f, "    uniji pair")?;
        let Some(server) = &self.server else {
            return Ok(());
        };
        write!(
            f,
            "\n  OpenTunnel: no account, and nothing to install on the phone.\n\
             \x20 {server}, a relay Uniji does not run, carries traffic it cannot read:\n\
             \x20 encryption ends on this machine. Anyone on the internet can reach the\n\
             \x20 pairing address, and only a code from `uniji pair` gets a device in.\n\
             \x20 To turn it off: on = false under [opentunnel] in config.toml.\n\
             \x20 To use your own relay: server = \"https://...\" in the same table.\n"
        )
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    const NODE: &str = r#"{"TCP":{"443":{"HTTPS":true}},
        "Web":{"desk.tail.ts.net:443":{"Handlers":{"/":{"Proxy":"http://127.0.0.1:8450"}}}}}"#;

    #[test]
    fn a_node_route_is_the_daemons_address() {
        assert_eq!(
            served(NODE, 8450),
            Served::Tailnet("wss://desk.tail.ts.net".into())
        );
        let other = NODE.replace("443", "8443");
        assert_eq!(
            served(&other, 8450),
            Served::Tailnet("wss://desk.tail.ts.net:8443".into())
        );
    }

    #[test]
    fn a_tailscale_service_is_a_route_too() {
        let status = format!(r#"{{"Services":{{"svc:uniji":{NODE}}}}}"#);
        assert_eq!(
            served(&status, 8450),
            Served::Tailnet("wss://desk.tail.ts.net".into())
        );
    }

    #[test]
    fn a_funnelled_route_is_public() {
        let status = NODE.replacen('{', r#"{"AllowFunnel":{"desk.tail.ts.net:443":true},"#, 1);
        assert_eq!(
            served(&status, 8450),
            Served::Public("wss://desk.tail.ts.net".into())
        );
    }

    #[test]
    fn another_port_a_path_plain_http_or_noise_is_no_route() {
        assert_eq!(served(NODE, 8420), Served::No);
        assert_eq!(served(&NODE.replace("\"/\"", "\"/x\""), 8450), Served::No);
        assert_eq!(served(&NODE.replace("HTTPS", "HTTP"), 8450), Served::No);
        for noise in ["", "{}", "null", "not json"] {
            assert_eq!(served(noise, 8450), Served::No, "{noise}");
        }
    }

    #[test]
    fn each_supervisor_logs_where_its_job_says() {
        let brew = "$(brew --prefix)/var/log/uniji.log";
        for (job, log) in [
            ("sh.brew.uniji.plist", brew),
            ("homebrew.uniji.service", brew),
            ("sh.uniji.daemon.plist", "~/.local/state/uniji/daemon.log"),
            (
                "sh.uniji.lab.daemon.service",
                "~/.local/state/uniji-lab/daemon.log",
            ),
        ] {
            assert_eq!(
                Restart::of(Path::new(job), PathBuf::new).log(),
                log,
                "{job}"
            );
        }
    }

    #[test]
    fn each_supervisor_is_restarted_its_own_way() {
        let service = || PathBuf::from("/opt/bin/uniji-service");
        for (job, shown) in [
            ("sh.brew.uniji.plist", "brew services restart uniji"),
            ("sh.brew.uniji.service", "brew services restart uniji"),
            ("homebrew.mxcl.uniji.plist", "brew services restart uniji"),
            ("homebrew.uniji.service", "brew services restart uniji"),
            ("sh.uniji.daemon.plist", "uniji-service restart"),
            (
                "sh.uniji.lab.daemon.service",
                "UNIJI_INSTANCE=lab uniji-service restart",
            ),
        ] {
            assert_eq!(Restart::of(Path::new(job), service).shown(), shown, "{job}");
        }
    }

    #[test]
    fn a_restart_never_inherits_the_shells_instance() {
        let instance_of = |job: &str| {
            let command = Restart::of(Path::new(job), PathBuf::new).command();
            let mut envs = command.get_envs();
            envs.find(|(key, _)| *key == "UNIJI_INSTANCE")
                .map(|(_, value)| value.map(|value| value.to_string_lossy().into_owned()))
        };
        assert_eq!(instance_of("sh.uniji.daemon.plist"), Some(None));
        assert_eq!(
            instance_of("sh.uniji.lab.daemon.plist"),
            Some(Some("lab".into()))
        );
    }

    #[test]
    fn an_address_an_earlier_tunnel_left_is_gone_before_the_restart() {
        struct Leftover<'a>(&'a Path);
        impl Machine for Leftover<'_> {
            fn serve_status(&self) -> Option<String> {
                None
            }
            fn on_a_tailnet(&self) -> bool {
                false
            }
            fn supervisor(&self) -> Option<Restart> {
                Fake {
                    supervised: true,
                    ..Fake::default()
                }
                .supervisor()
            }
            fn restart(&self, _: &Restart) -> Result<()> {
                assert!(!self.0.exists(), "the old address is still there");
                Ok(())
            }
            fn await_tunnel(&self) -> Result<Option<String>> {
                Ok(Some("wss://new.opentunnel.xyz".into()))
            }
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let stale = dir.path().join("address");
        std::fs::write(&stale, "wss://old.opentunnel.xyz").expect("writes");
        let config_file = dir.path().join("config.toml");
        turn_on(
            false,
            &config_file,
            &stale,
            &dir.path().join("daemon.log"),
            &Leftover(&stale),
            &mut Vec::new(),
        )
        .expect("turns on");
    }

    #[test]
    fn a_command_that_hangs_or_fails_has_no_answer() {
        let soon = Duration::from_millis(200);
        let sh = |script: &str| answer_within(Command::new("sh").args(["-c", script]), soon);
        assert_eq!(
            answer_within(
                Command::new("sh").args(["-c", "printf hi"]),
                Duration::from_secs(10)
            )
            .as_deref(),
            Some("hi")
        );
        assert_eq!(sh("exec sleep 30"), None);
        let started = std::time::Instant::now();
        assert_eq!(sh("printf hi; exec >&-; sleep 30"), None);
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "a child that closed stdout and kept running was waited on"
        );
        assert_eq!(sh("printf hi; exit 1"), None);
        assert_eq!(
            answer_within(&mut Command::new("no-such-program-here"), soon),
            None
        );
    }

    #[test]
    fn turning_the_tunnel_on_keeps_the_rest_of_the_file() {
        let path = Path::new("config.toml");
        let source = "# mine\n[files]\nroots = [\"/a\"]\n\n[opentunnel]\non = false # later\nserver = \"https://t.example\"\n";
        assert_eq!(
            with_tunnel_on(source, path).expect("edits"),
            source.replace("on = false", "on = true")
        );
        let commented = "[opentunnel]\n# off for now\non = false # relay\n";
        assert_eq!(
            with_tunnel_on(commented, path).expect("edits"),
            commented.replace("on = false", "on = true")
        );
        let fresh = with_tunnel_on("", path).expect("edits");
        assert_eq!(fresh, "[opentunnel]\non = true\n");
        with_tunnel_on("opentunnel = 3\n", path).expect_err("not a table");
    }

    #[derive(Default)]
    struct Fake {
        serve_status: Option<String>,
        on_a_tailnet: bool,
        supervised: bool,
        tunnel: Option<String>,
        restarts: RefCell<Vec<String>>,
    }

    impl Machine for Fake {
        fn serve_status(&self) -> Option<String> {
            self.serve_status.clone()
        }
        fn on_a_tailnet(&self) -> bool {
            self.on_a_tailnet
        }
        fn supervisor(&self) -> Option<Restart> {
            self.supervised
                .then(|| Restart::of(Path::new("sh.brew.uniji.plist"), PathBuf::new))
        }
        fn restart(&self, restart: &Restart) -> Result<()> {
            self.restarts.borrow_mut().push(restart.shown());
            Ok(())
        }
        fn await_tunnel(&self) -> Result<Option<String>> {
            Ok(self.tunnel.clone())
        }
    }

    struct Ran {
        result: Result<Option<String>>,
        err: String,
        file: Option<String>,
    }

    struct Case<'a> {
        config: &'a str,
        tunnel: bool,
        answer: Option<&'a str>,
        has_client: bool,
        address: Option<&'a str>,
    }

    const UNASKED: Case<'static> = Case {
        config: "",
        tunnel: false,
        answer: None,
        has_client: true,
        address: None,
    };

    fn run(case: &Case<'_>, machine: &Fake) -> Ran {
        let dir = tempfile::tempdir().expect("tempdir");
        let config_file = dir.path().join("config.toml");
        if !case.config.is_empty() {
            std::fs::write(&config_file, case.config).expect("writes");
        }
        let address_file = dir.path().join("address");
        if let Some(address) = case.address {
            std::fs::write(&address_file, address).expect("writes");
        }
        let config = UserConfig::parse(case.config, &config_file).expect("parses");
        let mut answer = case.answer.map(str::as_bytes);
        let mut err = Vec::new();
        let result = route(
            Request {
                tunnel: case.tunnel,
                answers: answer.as_mut().map(|answer| answer as &mut dyn BufRead),
                has_client: case.has_client,
                config_file: &config_file,
                config: &config,
                address_file: &address_file,
                daemon_log: &dir.path().join("daemon.log"),
            },
            machine,
            &mut err,
        );
        Ran {
            result,
            err: String::from_utf8(err).expect("utf-8"),
            file: std::fs::read_to_string(&config_file).ok(),
        }
    }

    fn code(ran: &Ran) -> u8 {
        crate::exit::code_of(ran.result.as_ref().expect_err("refused"))
    }

    #[test]
    fn a_served_daemon_pairs_over_the_tailnet_unasked() {
        let machine = Fake {
            serve_status: Some(NODE.into()),
            ..Fake::default()
        };
        let ran = run(&UNASKED, &machine);
        assert_eq!(
            ran.result.expect("finds").as_deref(),
            Some("wss://desk.tail.ts.net")
        );
        assert_eq!((ran.err.as_str(), ran.file), ("", None));
    }

    #[test]
    fn the_listeners_own_port_is_the_one_looked_for() {
        let machine = Fake {
            serve_status: Some(NODE.replace("8450", "9000")),
            ..Fake::default()
        };
        let case = Case {
            config: "[listener]\naddress = \"127.0.0.1:9000\"\n",
            ..UNASKED
        };
        assert!(run(&case, &machine).result.expect("finds").is_some());
    }

    #[test]
    fn a_tunnel_that_is_on_wins_and_names_the_private_route() {
        let machine = Fake {
            serve_status: Some(NODE.into()),
            ..Fake::default()
        };
        let case = Case {
            config: "[opentunnel]\non = true\n",
            address: Some("wss://abc.opentunnel.xyz"),
            ..UNASKED
        };
        let ran = run(&case, &machine);
        assert_eq!(
            ran.result.expect("finds").as_deref(),
            Some("wss://abc.opentunnel.xyz")
        );
        assert!(
            ran.err.contains("uniji pair wss://desk.tail.ts.net"),
            "{}",
            ran.err
        );
    }

    #[test]
    fn a_tunnel_that_is_on_and_not_up_yet_is_waited_for() {
        let machine = Fake {
            tunnel: Some("wss://abc.opentunnel.xyz".into()),
            ..Fake::default()
        };
        let case = Case {
            config: "[opentunnel]\non = true\n",
            ..UNASKED
        };
        let ran = run(&case, &machine);
        assert_eq!(
            ran.result.expect("finds").as_deref(),
            Some("wss://abc.opentunnel.xyz")
        );
        assert!(machine.restarts.borrow().is_empty());
    }

    #[test]
    fn a_tunnel_that_is_on_and_stays_down_names_the_daemons_log() {
        let case = Case {
            config: "[opentunnel]\non = true\n",
            ..UNASKED
        };
        let ran = run(&case, &Fake::default());
        assert_eq!(code(&ran), 8);
        let refused = ran.result.expect_err("timed out").to_string();
        assert!(refused.contains("daemon.log"), "{refused}");
        assert!(!refused.contains("opentunnel.on"), "{refused}");
    }

    #[test]
    fn a_supervised_tunnel_that_stays_down_names_the_supervisors_log() {
        let machine = Fake {
            supervised: true,
            ..Fake::default()
        };
        let case = Case {
            config: "[opentunnel]\non = true\n",
            ..UNASKED
        };
        let refused = run(&case, &machine).result.expect_err("timed out");
        assert!(
            refused
                .to_string()
                .contains("$(brew --prefix)/var/log/uniji.log"),
            "{refused}"
        );
    }

    #[test]
    fn a_public_route_is_refused() {
        let status = NODE.replacen('{', r#"{"AllowFunnel":{"desk.tail.ts.net:443":true},"#, 1);
        let machine = Fake {
            serve_status: Some(status),
            ..Fake::default()
        };
        let refused = run(&UNASKED, &machine).result.expect_err("public");
        assert!(refused.to_string().contains("Funnel"), "{refused}");
    }

    #[test]
    fn with_nobody_to_ask_both_routes_are_named_and_a_person_is_needed() {
        let ran = run(&UNASKED, &Fake::default());
        assert_eq!((code(&ran), &ran.file), (6, &None));
        assert!(ran.err.contains("tailscale serve --bg 8450"), "{}", ran.err);
        assert!(ran.err.contains("opentunnel.xyz, a relay"), "{}", ran.err);
        assert!(ran.err.contains("needs a Tailscale account"), "{}", ran.err);
        let refused = ran.result.expect_err("refused").to_string();
        assert!(refused.contains("uniji pair --tunnel"), "{refused}");
    }

    #[test]
    fn the_offer_follows_the_tailnet_and_the_configured_relay() {
        let machine = Fake {
            on_a_tailnet: true,
            ..Fake::default()
        };
        let case = Case {
            config: "[opentunnel]\nserver = \"https://t.example/x\"\n",
            ..UNASKED
        };
        let ran = run(&case, &machine);
        assert!(!ran.err.contains("account, on"), "{}", ran.err);
        assert!(ran.err.contains("t.example, a relay"), "{}", ran.err);
    }

    #[test]
    fn anything_but_a_yes_changes_nothing() {
        let machine = Fake {
            supervised: true,
            ..Fake::default()
        };
        for answer in ["", "\n", "n\n", "sure\n"] {
            let case = Case {
                answer: Some(answer),
                ..UNASKED
            };
            let ran = run(&case, &machine);
            assert_eq!(ran.result.expect("declined"), None, "{answer:?}");
            assert_eq!(ran.file, None, "{answer:?}");
        }
        assert!(machine.restarts.borrow().is_empty());
    }

    #[test]
    fn a_yes_or_the_flag_turns_the_tunnel_on_and_restarts_the_daemon() {
        for (tunnel, answer) in [(false, Some("Y\n")), (true, None)] {
            let machine = Fake {
                supervised: true,
                tunnel: Some("wss://abc.opentunnel.xyz".into()),
                ..Fake::default()
            };
            let case = Case {
                tunnel,
                answer,
                ..UNASKED
            };
            let ran = run(&case, &machine);
            assert_eq!(
                ran.result.expect("finds").as_deref(),
                Some("wss://abc.opentunnel.xyz")
            );
            assert_eq!(ran.file.as_deref(), Some("[opentunnel]\non = true\n"));
            assert_eq!(*machine.restarts.borrow(), ["brew services restart uniji"]);
            assert!(
                ran.err.contains("brew services restart uniji"),
                "{}",
                ran.err
            );
        }
    }

    #[test]
    fn the_flag_on_a_tunnel_already_on_restarts_nothing() {
        let machine = Fake {
            supervised: true,
            tunnel: Some("wss://abc.opentunnel.xyz".into()),
            ..Fake::default()
        };
        let case = Case {
            config: "[opentunnel]\non = true\n",
            tunnel: true,
            ..UNASKED
        };
        assert!(run(&case, &machine).result.expect("finds").is_some());
        assert!(machine.restarts.borrow().is_empty());
    }

    #[test]
    fn an_unsupervised_daemon_is_the_persons_to_restart() {
        let case = Case {
            tunnel: true,
            ..UNASKED
        };
        let ran = run(&case, &Fake::default());
        assert_eq!(code(&ran), 6);
        assert_eq!(ran.file.as_deref(), Some("[opentunnel]\non = true\n"));
    }

    #[test]
    fn a_tunnel_that_stays_down_times_out() {
        let machine = Fake {
            supervised: true,
            ..Fake::default()
        };
        let case = Case {
            tunnel: true,
            ..UNASKED
        };
        assert_eq!(code(&run(&case, &machine)), 8);
    }

    #[test]
    fn the_tunnels_address_is_read_without_its_line_ending() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("address");
        std::fs::write(&file, "wss://abc.opentunnel.xyz\n").expect("writes");
        assert_eq!(
            crate::pair::written_tunnel_address(&file)
                .expect("reads")
                .as_deref(),
            Some("wss://abc.opentunnel.xyz")
        );
    }

    #[test]
    fn an_address_file_that_cannot_be_read_ends_the_wait_with_its_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let unreadable = dir.path().to_path_buf();
        let far = Instant::now() + Duration::from_secs(600);
        let error = poll_until(far, || crate::pair::written_tunnel_address(&unreadable))
            .expect_err("a directory is not an address");
        assert!(error.to_string().contains("reading"), "{error:#}");
    }

    #[test]
    fn a_missing_address_file_is_waited_on_until_the_deadline() {
        let dir = tempfile::tempdir().expect("tempdir");
        let missing = dir.path().join("address");
        let waited = poll_until(Instant::now(), || {
            crate::pair::written_tunnel_address(&missing)
        })
        .expect("waits");
        assert_eq!(waited, None);
    }

    #[test]
    fn a_build_without_the_client_offers_tailscale_alone() {
        let without = Case {
            has_client: false,
            answer: Some("y\n"),
            ..UNASKED
        };
        let ran = run(&without, &Fake::default());
        assert_eq!((code(&ran), &ran.file), (6, &None));
        assert!(!ran.err.contains("OpenTunnel"), "{}", ran.err);
        let flagged = Case {
            tunnel: true,
            ..without
        };
        assert_eq!(code(&run(&flagged, &Fake::default())), 2);
    }
}
