//! The `uniji` command line: what the arguments mean, and which client
//! they dispatch to.
//!
//! Bare `uniji` opens the terminal interface, `uniji run` sends one prompt
//! and prints the reply (or, with `--detach`, the session id), and
//! `uniji daemon` runs the daemon. Parsing and dispatch only — the daemon and
//! each client live in their own crate, and this reaches them through their
//! `run` entry points.
//!
//! [`print`](mod@print) and [`start`] are the clients that live here rather than in a
//! crate of their own: each *is* a command-line surface — argv in, stdout out,
//! exit status — with no interface to speak of once the arguments are parsed.
//!
//! [`run`] is the public build. A build that links more passes it to [`run_with`] as
//! [`Extras`]: the daemon extensions it serves and the verbs that reach them. The translators
//! are a binary the public build leaves out, which [`translator::program`] finds.
//!
//! The Rust API carries no stability promise: a release may change a type, a function or a
//! module without a version. A release promises the command line `uniji docs` prints, less
//! the commands it marks experimental.
//!
//! # Example
//!
//! A build adds a verb beside the core ones:
//!
//! ```
//! use uniji_cli::{ExtraCommand, Extras};
//!
//! let extras = Extras {
//!     daemon: None,
//!     commands: vec![ExtraCommand {
//!         command: clap::Command::new("hello").about("Say hello"),
//!         run: |_| Box::pin(async { Ok(()) }),
//!     }],
//!     kinds: Vec::new(),
//! };
//! assert_eq!(extras.commands[0].command.get_name(), "hello");
//!
//! let address = uniji_cli::parse_listen_addr("7778")?;
//! assert!(address.ip().is_loopback());
//! # Ok::<(), anyhow::Error>(())
//! ```

pub mod adapter;
pub mod backend;
pub mod config;
pub mod connect;
pub mod daemon_link;
pub(crate) mod document;
pub mod exit;
pub mod generate;
mod kinds;
pub mod list;
pub mod mcp_endpoints;
pub mod pair;
mod pair_route;
pub mod print;
pub mod reference;
mod secret_prompt;
pub mod server_kind;
pub mod session;
pub(crate) mod session_mcp;
pub mod start;
pub mod terminal;
mod tool;
pub mod tool_schema;
pub mod translator;
pub mod tui;

#[cfg(test)]
mod ephemeral_tape_tests;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use clap::{Args, Parser, Subcommand};
use uniji_config::DeclaredAdapter;

pub use secret_prompt::device_name;
pub use server_kind::ServerKind;
pub use session::SessionContext;

/// The commit this binary was built from, stamped by `build.rs`.
#[cfg(test)]
const BUILD_SHA: &str = env!("UNIJI_BUILD_SHA");

/// What `uniji --version` prints after the binary name.
///
/// The trailing parenthesised sha is load-bearing, not decoration: an update
/// script reads it back to decide whether the installed daemon is already at HEAD.
pub(crate) const VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    " (",
    env!("UNIJI_BUILD_SHA"),
    ")"
);

/// What every command announces itself as in `initialize`: this binary, at its release.
pub(crate) fn client_implementation() -> uniji_protocol::initialize::Implementation {
    uniji_protocol::initialize::Implementation::new("uniji-cli", env!("CARGO_PKG_VERSION"))
}

#[derive(Parser)]
#[command(
    name = "uniji",
    mut_arg("backend", |arg| arg.value_name("ID|HOST").help(CLIENT_BACKEND_HELP).long_help(None)),
    version = VERSION,
    about = "Drive ACP agents from one terminal client",
    after_help = "An agent driving this command line reads `uniji docs`: every verb, its \
                  output and exit codes, and recipes, as Markdown."
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,

    #[command(flatten)]
    instance: InstanceArgs,

    #[arg(skip)]
    settings: Vec<uniji_config::layers::Setting>,

    #[arg(skip)]
    extra: Option<(usize, clap::ArgMatches)>,

    #[command(flatten)]
    client: ConnectArgs,
}

/// Which Uniji every command acts on.
#[derive(Args)]
struct InstanceArgs {
    /// Run in the named instance, whose data lives in `~/.uniji-<NAME>`.
    /// Defaults to `UNIJI_INSTANCE`, else the default instance in `~/.uniji`.
    #[arg(long, global = true, value_name = "NAME")]
    instance: Option<String>,

    /// Run in the instance whose data lives in this directory; wins over
    /// `--instance` and `UNIJI_INSTANCE`.
    #[arg(long, global = true, value_name = "DIR")]
    data_dir: Option<PathBuf>,
}

const SETTINGS: &str = "settings";

/// `--config` on every command at every level. Not `global = true`: clap keeps
/// only the subcommand's values of a global flag given on both sides.
fn with_settings(command: clap::Command) -> clap::Command {
    command
        .arg(
            clap::Arg::new(SETTINGS)
                .long("config")
                .value_name("KEY=VALUE")
                .action(clap::ArgAction::Append)
                .value_parser(uniji_config::layers::Setting::parse)
                .help(
                    "Set a configuration key for this run; repeatable. The value reads as \
                     TOML, else as a string, and an empty one puts the key back to its \
                     default. Wins over the file and the environment, and \
                     loses to a dedicated flag",
                ),
        )
        .mut_subcommands(with_settings)
}

fn settings_in(matches: &clap::ArgMatches) -> Vec<uniji_config::layers::Setting> {
    let mut settings: Vec<_> = matches
        .get_many::<uniji_config::layers::Setting>(SETTINGS)
        .into_iter()
        .flatten()
        .cloned()
        .collect();
    if let Some((_, subcommand)) = matches.subcommand() {
        settings.extend(settings_in(subcommand));
    }
    settings
}

/// What a build links beyond the public core: daemon extensions, the verbs that serve
/// them, and the server kinds it connects to.
#[derive(Debug, Default)]
pub struct Extras {
    /// Builds what the daemon links when `uniji daemon` starts.
    pub daemon: Option<fn() -> DaemonExtras>,
    /// Verbs beside the core ones. A name a core verb already has is refused.
    pub commands: Vec<ExtraCommand>,
    /// Server kinds beside `uniji` and `ssh`, which every build connects to.
    pub kinds: Vec<server_kind::ServerKind>,
}

/// What a build links into one daemon: its extensions, and the HTTP endpoints they
/// serve beside the session tools.
pub struct DaemonExtras {
    /// Each builds one extension once the sessions directory is known.
    pub extensions: Vec<uniji_daemon::extension::Factory>,
    /// The endpoints, built once the socket and the session tokens are.
    pub mounts: uniji_daemon::extension::Mounts,
}

impl Default for DaemonExtras {
    fn default() -> Self {
        Self {
            extensions: Vec::new(),
            mounts: Box::new(|_, _| Vec::new()),
        }
    }
}

impl std::fmt::Debug for DaemonExtras {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DaemonExtras")
            .field("extensions", &self.extensions.len())
            .finish_non_exhaustive()
    }
}

/// A verb a build adds, and what runs it.
#[derive(Debug)]
pub struct ExtraCommand {
    /// Its name, arguments and help.
    pub command: clap::Command,
    /// Runs it on what the command line gave it.
    pub run: fn(clap::ArgMatches) -> ExtraRun,
}

/// What an [`ExtraCommand`] runs to completion.
pub type ExtraRun = std::pin::Pin<Box<dyn Future<Output = Result<()>>>>;

fn command_with(extras: &[ExtraCommand], kinds: &[server_kind::ServerKind]) -> clap::Command {
    let core = offering(<Cli as clap::CommandFactory>::command(), kinds);
    with_settings(core.subcommands(extras.iter().map(|extra| extra.command.clone())))
}

/// `command` with `server add --kind` listing the registered kinds. Not
/// `mut_subcommand` or `mut_arg`, which move what they change last and so reorder help and `docs`.
fn offering(command: clap::Command, kinds: &[server_kind::ServerKind]) -> clap::Command {
    let offered: Vec<_> = kinds.iter().map(|kind| kind.name).collect();
    command.mut_subcommands(|group| match group.get_name() {
        "server" => group.mut_subcommands(|verb| match verb.get_name() {
            "add" => verb.mut_args(|arg| {
                if arg.get_id() == "kind" {
                    arg.value_parser(kinds::parser(&offered))
                } else {
                    arg
                }
            }),
            _ => verb,
        }),
        _ => group,
    })
}

/// Prints `uniji docs` as the public build, with no extras, prints it.
///
/// # Errors
///
/// When `out` cannot be written.
pub fn public_reference(out: &mut impl std::io::Write) -> Result<()> {
    let kinds = server_kind::every(&[]);
    reference::write(&command_with(&[], &kinds), &server_kind::names(&kinds), out)
}

/// Writes the completion script `uniji completions` prints for the public build.
///
/// # Errors
///
/// When `out` cannot be written.
pub fn public_completions(shell: generate::Shell, out: &mut impl std::io::Write) -> Result<()> {
    let kinds = server_kind::every(&[]);
    generate::completions(command_with(&[], &kinds), shell, out)
}

/// Writes the man page `uniji man` prints for the public build.
///
/// # Errors
///
/// When `out` cannot be written.
pub fn public_man_page(out: &mut impl std::io::Write) -> Result<()> {
    let kinds = server_kind::every(&[]);
    generate::man_page(command_with(&[], &kinds), out)
}

impl Cli {
    fn try_parse_argv<I, T>(argv: I) -> Result<Self, clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString> + Clone,
    {
        Self::try_parse_with(&[], &server_kind::every(&[]), argv)
    }

    /// Refuses a client option beside a subcommand, which would ignore it.
    /// Not `args_conflicts_with_subcommands`: that refuses the global flags too.
    fn try_parse_with<I, T>(
        extras: &[ExtraCommand],
        kinds: &[server_kind::ServerKind],
        argv: I,
    ) -> Result<Self, clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString> + Clone,
    {
        use clap::FromArgMatches;
        let mut command = command_with(extras, kinds);
        let matches = command.try_get_matches_from_mut(argv)?;
        if let Some((subcommand, _)) = matches.subcommand() {
            let client = ConnectArgs::augment_args(clap::Command::new("client"));
            if let Some(given) = client.get_arguments().find(|arg| {
                matches.value_source(arg.get_id().as_str())
                    == Some(clap::parser::ValueSource::CommandLine)
            }) {
                let flag = given.get_long().map_or_else(
                    || format!("-{}", given.get_short().unwrap_or('?')),
                    |long| format!("--{long}"),
                );
                return Err(command.error(
                    clap::error::ErrorKind::ArgumentConflict,
                    format!("the subcommand '{subcommand}' cannot be used with '{flag}'"),
                ));
            }
        }
        if let Some((name, given)) = matches.subcommand()
            && let Some(index) = extras
                .iter()
                .position(|extra| extra.command.get_name() == name)
        {
            return Ok(Self {
                command: None,
                instance: InstanceArgs::from_arg_matches(&matches)?,
                settings: settings_in(&matches),
                client: ConnectArgs::from_arg_matches(&matches)?,
                extra: Some((index, given.clone())),
            });
        }
        let mut cli = Self::from_arg_matches(&matches)?;
        cli.settings = settings_in(&matches);
        Ok(cli)
    }
}

impl InstanceArgs {
    fn resolve(&self) -> Result<uniji_config::Instance> {
        Ok(uniji_config::Instance::resolve(
            self.instance.as_deref(),
            self.data_dir.as_deref(),
        )?)
    }
}

#[derive(Subcommand)]
enum Command {
    /// Run the daemon that spawns ACP agents and holds live sessions.
    ///
    /// Bare `uniji` spawns one of these itself when nothing is listening and
    /// no launchd or systemd job runs one, so this is for managing the daemon's
    /// lifecycle yourself — keeping it up across client restarts, or watching
    /// its logs live.
    Daemon(DaemonArgs),

    /// Send one prompt, stream the reply to stdout, and exit when the turn ends.
    ///
    /// The scripting surface: stdout carries the agent's text and nothing
    /// else, so it pipes. With `--detach` it prints the session id once the
    /// daemon has accepted the prompt, and the turn runs on.
    Run(RunArgs),

    /// Print the link and QR code a device pairs with the daemon's listener from,
    /// carrying a one-time code.
    ///
    /// The device will be able to run agents and read files as you, with no expiry:
    /// `uniji device list` shows it and `uniji device revoke` takes it back.
    ///
    /// A device elsewhere reaches this machine over Tailscale (recommended), a private network
    /// your own devices join, or over OpenTunnel, a relay Uniji does not run, with no account.
    #[expect(clippy::doc_markdown, reason = "clap prints this verbatim")]
    Pair(pair_route::PairArgs),

    /// Splice this instance's daemon socket onto stdin and stdout, for a client
    /// on another machine reaching it as `ssh <host> uniji connect`.
    ///
    /// Sends nothing of its own and never starts a daemon: it waits for a
    /// launchd or systemd job when one runs this instance's daemon, and
    /// otherwise exits naming `uniji-service install`.
    Connect,

    /// The sessions the running daemon holds.
    #[command(subcommand, subcommand_required = true, arg_required_else_help = true)]
    Session(SessionAction),

    /// Print this command line's reference as Markdown, for an agent that drives it:
    /// every verb, its arguments, what its `--json` prints, the exit codes and recipes.
    Docs,

    /// Print the completion script for a shell.
    ///
    /// Source it from the shell's startup file, or write it where the shell
    /// looks for completions: `uniji completions zsh > ~/.zfunc/_uniji`.
    Completions {
        /// The shell to complete for.
        #[arg(value_enum)]
        shell: generate::Shell,
    },

    /// Print the man page, in roff, to save into a `man1` directory.
    Man,

    /// The devices paired with the daemon.
    #[command(subcommand, subcommand_required = true, arg_required_else_help = true)]
    Device(pair::DeviceAction),

    /// The configuration: the keys set off their default, where the file is,
    /// which keys it accepts, and what Uniji makes of the one on disk.
    #[command(subcommand, subcommand_required = true, arg_required_else_help = true)]
    Config(ConfigAction),

    /// Browse the ACP registry and install an agent from it into the
    /// configuration file.
    Agent(AdapterArgs),

    /// Declare the servers this machine's clients connect to, and keep their
    /// secrets.
    Server(BackendArgs),

    /// (experimental) The MCP servers the daemon declares for every session, and
    /// the secrets their configuration names.
    #[command(subcommand, subcommand_required = true, arg_required_else_help = true)]
    Tool(tool::ToolAction),

    /// (experimental) The processes that hold each agent outside the daemon's
    /// tree.
    #[command(subcommand_required = true, arg_required_else_help = true)]
    AgentHost {
        #[command(subcommand)]
        stage: HostCmd,
    },

    /// The session tools the daemon hands each session; reads `UNIJI_SOCKET` and
    /// `UNIJI_SESSION_TOKEN`.
    #[command(hide = true)]
    SessionMcp,
}

const CLIENT_BACKEND_HELP: &str = "Connect to this server alone: the id of one the configuration \
    file declares, else a host to reach over SSH, as `ssh://user@host:2222`, `user@host` or \
    `host`. Without it, this instance's own daemon and every declared server";

#[derive(Subcommand)]
enum SessionAction {
    /// Print each session's id, agent, state, title and directory. Asks the
    /// daemon that runs, and fails when none does: it never starts one.
    List {
        /// Only the sessions on this agent.
        #[arg(long, value_name = "ID")]
        agent: Option<String>,
        /// Only the sessions running in this directory.
        #[arg(long, value_name = "DIR")]
        cwd: Option<PathBuf>,
        /// Only the sessions whose row states this `state`, spelled as on the wire
        /// or as the `STATE` column prints it.
        #[arg(long, value_name = "S", value_parser = session::state_parser())]
        state: Option<String>,
        /// List archived sessions too.
        #[arg(long)]
        archived: bool,
        #[command(flatten)]
        backend: BackendArg,
        #[command(flatten)]
        output: JsonArg,
    },
    /// (experimental) Start a session, and return once its first prompt is accepted, without
    /// waiting for the turn. Prints its id. Run inside a session, that session is its parent.
    Start(SessionStartArgs),
    /// (experimental) Print a session's id, title, agent, state, directory and
    /// whether `session start` made it; with no id, the session this runs inside.
    Show {
        id: Option<String>,
        #[command(flatten)]
        backend: BackendArg,
        #[command(flatten)]
        output: JsonArg,
    },
    /// (experimental) Wait until a session's turn ends (exit 0) or it needs the
    /// person (exit 6). Its agent exiting exits 4, the timeout 8.
    Wait {
        id: String,
        /// With `requires_action`, the wait also ends while a permission or a question
        /// is pending.
        #[arg(long, value_enum, default_value_t = UntilArg::Idle)]
        until: UntilArg,
        /// Give up after this many seconds.
        #[arg(long, value_name = "SECS")]
        timeout: Option<u64>,
        #[command(flatten)]
        backend: BackendArg,
        #[command(flatten)]
        output: JsonArg,
    },
    /// (experimental) Print a session's last agent reply.
    Tail {
        id: String,
        #[command(flatten)]
        backend: BackendArg,
        #[command(flatten)]
        output: JsonArg,
    },
    /// (experimental) Set a session's title, replacing any. With no id, the
    /// session this runs inside.
    #[command(override_usage = "uniji session rename [OPTIONS] [ID] <TITLE>")]
    Rename {
        /// The session's id, then its title; one word alone is the title of the
        /// session this runs inside.
        #[arg(value_names = ["ID", "TITLE"], num_args = 1..=2, required = true)]
        words: Vec<String>,
        #[command(flatten)]
        backend: BackendArg,
    },
    /// (experimental) Archive a session; with no id, the session this runs inside.
    Archive {
        id: Option<String>,
        #[command(flatten)]
        backend: BackendArg,
    },
    /// (experimental) Send a prompt, queued behind a running turn, and return once
    /// it is accepted, or with `--steer` once it is in a turn. Run inside a session, it names that session as the sender.
    Send {
        id: String,
        /// The prompt; `-` reads it from standard input.
        prompt: String,
        /// Put the message into the running turn instead of queueing it. With no turn
        /// running, or once it has ended, the message opens one.
        #[arg(long)]
        steer: bool,
        #[command(flatten)]
        backend: BackendArg,
    },
    /// (experimental) End a session's running turn; the session stays.
    Cancel {
        id: String,
        #[command(flatten)]
        backend: BackendArg,
    },
    /// (experimental) Stop a session's agent; the next prompt starts it again.
    Close {
        id: String,
        #[command(flatten)]
        backend: BackendArg,
    },
    /// (experimental) Start a session from another's history, and print its id.
    Fork {
        id: String,
        #[command(flatten)]
        backend: BackendArg,
        #[command(flatten)]
        output: JsonArg,
    },
}

#[derive(Args)]
struct SessionStartArgs {
    /// The agent to start the session on, by the id the daemon declares.
    /// Defaults to the daemon's default.
    #[arg(long, value_name = "ID")]
    agent: Option<String>,
    /// The directory to start the session in; a relative one is read against the
    /// current directory, which is the default.
    #[arg(long, value_name = "DIR")]
    cwd: Option<PathBuf>,
    /// The session's title.
    #[arg(long, value_name = "T")]
    title: Option<String>,
    /// Run the session in a new worktree of the repository holding the directory.
    #[arg(long)]
    worktree: bool,
    /// Start the session unattended: listed apart, and reaching a phone only
    /// when it needs a person, never when a turn just finishes.
    #[arg(long)]
    unattended: bool,
    /// The model, by a value or a name the agent offers; a refusal lists both.
    #[arg(long, value_name = "M")]
    model: Option<String>,
    /// The reasoning level, by a value or a name the agent offers; a refusal lists both.
    #[arg(long, value_name = "E")]
    effort: Option<String>,
    /// The approval and sandboxing mode, by a value or a name the agent offers; a refusal lists both.
    #[arg(long, value_name = "MODE")]
    mode: Option<String>,
    /// The first prompt.
    #[arg(long, value_name = "TEXT")]
    prompt: Option<String>,
    /// (experimental) Start the session at this time instead, through croniji, and print the job
    /// that will: `+2h`, `07:00`, `tomorrow 07:00`, `2027-02-15T09:00` or RFC 3339. Needs
    /// `--prompt`, which is stored with the job.
    #[arg(long, value_name = "TIME", requires = "prompt")]
    at: Option<String>,
    #[command(flatten)]
    backend: BackendArg,
    #[command(flatten)]
    output: JsonArg,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum UntilArg {
    Idle,
    #[value(name = "requires_action")]
    RequiresAction,
}

impl From<UntilArg> for session::Until {
    fn from(until: UntilArg) -> Self {
        match until {
            UntilArg::Idle => Self::Idle,
            UntilArg::RequiresAction => Self::RequiresAction,
        }
    }
}

#[derive(Subcommand)]
enum HostCmd {
    /// (experimental) Print the sessions each agent host holds, read from the
    /// hosts' own sockets without asking the daemon.
    List(JsonArg),
    /// (experimental) End agent hosts, every one or the one named as
    /// `uniji agent-host list` prints it.
    Stop {
        /// `<agent>.<generation>`, as `uniji agent-host list` prints it.
        name: Option<String>,
    },
    #[command(hide = true)]
    Launch(HostStageArgs),
    #[command(hide = true)]
    Serve(HostStageArgs),
}

#[derive(Args)]
struct HostStageArgs {
    #[arg(long)]
    socket: PathBuf,
    #[arg(long)]
    log: PathBuf,
    /// Seconds an orphaned host waits for a daemon before ending its agent.
    #[arg(long, default_value_t = uniji_adapter_host::DEFAULT_IDLE_TIMEOUT.as_secs())]
    idle_timeout: u64,
    #[arg(last = true, required = true)]
    command: Vec<String>,
}

impl From<HostStageArgs> for uniji_adapter_host::StageArgs {
    fn from(args: HostStageArgs) -> Self {
        Self {
            socket: args.socket,
            log: args.log,
            command: args.command,
            idle_timeout: std::time::Duration::from_secs(args.idle_timeout),
        }
    }
}

/// `--json`, on every command with an output a script reads.
#[derive(Args)]
pub(crate) struct JsonArg {
    /// Print one JSON object instead of the human output.
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Args)]
struct AdapterArgs {
    #[command(subcommand)]
    action: AdapterAction,
}

#[derive(clap::Subcommand)]
enum AdapterAction {
    /// List the registry's agents; `*` marks the ones already configured.
    List(JsonArg),
    /// Write an agent into the configuration file: a program already on
    /// PATH, else the registry's binary for this machine, else a pinned
    /// `npx` or `uvx` command. An id already configured is refused, since
    /// `upgrade` upgrades it.
    Add {
        /// The registry id, as `uniji agent list` prints it.
        id: String,
        /// Use this command line instead of anything the registry offers.
        #[arg(long)]
        command: Option<String>,
        /// Write an id already configured anew, as if it were not there.
        #[arg(long)]
        replace: bool,
        /// Write the agent without first checking that it answers ACP's
        /// `initialize`.
        #[arg(long)]
        no_check: bool,
    },
    /// List the configured agents: the installed version, the latest, and how
    /// each is installed. Starts each one to ask its version.
    Outdated(JsonArg),
    /// Upgrade agents as they are installed: the version an `npx` or `uvx`
    /// command pins, or a binary Uniji downloaded. Any other program is named
    /// and left alone.
    Upgrade {
        /// The configured ids; every one when none is given.
        #[arg(value_name = "ID")]
        ids: Vec<String>,
    },
}

#[derive(Args)]
struct BackendArgs {
    #[command(subcommand)]
    action: BackendAction,
}

#[derive(clap::Subcommand)]
enum BackendAction {
    /// Declare a server in the configuration file and keep its secret: from a
    /// `uniji://server/add` link, from `--kind` and `--address`, or again for a
    /// server already declared. A `uniji` link's code is traded for this
    /// machine's device token, re-keying the device when it already has one.
    /// An `ssh` server keeps no secret: one attended `ssh` settles the host key
    /// and asks the host for `uniji --version`.
    Add {
        /// A `uniji://server/add` link, an `ssh://` address, or the id of a
        /// server already declared.
        #[arg(value_name = "LINK|ID", required_unless_present_all = ["kind", "address"])]
        source: Option<String>,
        /// What answers at `--address`, for a server no link describes.
        #[arg(
            long,
            value_parser = kinds::parser(&[]),
            conflicts_with = "source",
            requires = "address"
        )]
        kind: Option<uniji_config::BackendKind>,
        /// Where it answers, as `[servers.<id>] address` takes it.
        #[arg(long, conflicts_with = "source", requires = "kind")]
        address: Option<String>,
        /// The id to declare it under; defaults to the address's host.
        #[arg(long)]
        id: Option<String>,
        /// The name a client lists it under.
        #[arg(long)]
        name: Option<String>,
        /// The login, for a server that signs in with a password.
        #[arg(long)]
        username: Option<String>,
        /// The `uniji` binary on the host, for `ssh`, when a non-interactive
        /// login's `PATH` does not find it.
        #[arg(long)]
        command: Option<String>,
        /// Read the password or token from the first line of stdin instead of
        /// asking on the terminal.
        #[arg(long)]
        password_stdin: bool,
        /// Have this instance's daemon connect to it and serve its sessions beside its own.
        /// Sets `relay = true` and keeps the credential in the daemon's `secrets.json`,
        /// moving there the one a server already declared has. Not for `uniji` or `ssh`.
        #[arg(long)]
        relay: bool,
    },
    /// Print each server's id, kind, name, address, whether it is off, whether the
    /// daemon relays it and whether it has a credential; never a secret.
    List(JsonArg),
    /// Delete a server's table and credential. The device stays paired on the
    /// host until `uniji device revoke` there.
    Remove { id: String },
}

#[derive(clap::Subcommand)]
enum ConfigAction {
    /// Print each key set off its default, and the layer that set it.
    List(JsonArg),
    /// Print the configuration file's path, whether or not the file exists.
    Path,
    /// Print every key the file accepts, with its type, default and meaning.
    Docs,
    /// Validate the file and print what it resolves to: agents, default and
    /// roots. Exits non-zero when Uniji would refuse to start on it.
    Check(JsonArg),
}

/// # Errors
///
/// When the instance named by `--instance` or `--data-dir` cannot be resolved.
pub fn instance_of(matches: &clap::ArgMatches) -> Result<uniji_config::Instance> {
    use clap::FromArgMatches as _;
    InstanceArgs::from_arg_matches(matches)?.resolve()
}

/// Where a translator keeps its listener token in `dir`, creating `dir` private.
///
/// # Errors
///
/// When `dir` cannot be created.
pub fn listener_token_path(dir: &Path) -> Result<PathBuf> {
    uniji_config::create_private_dir(dir).with_context(|| format!("creating {}", dir.display()))?;
    Ok(dir.join(uniji_server::listener_token::TOKEN_FILE))
}

#[derive(Args)]
#[allow(clippy::struct_excessive_bools)] // Each is a command-line flag, read once by `resolve`.
struct RunArgs {
    /// The prompt to send; `-` reads it from standard input.
    #[arg(value_name = "PROMPT")]
    prompt: String,

    /// Continue this session instead of starting a new one.
    #[arg(long, value_name = "ID")]
    session: Option<String>,

    /// The agent to start the session on, by the id the daemon declares.
    /// Defaults to the daemon's default.
    #[arg(long, value_name = "ID", conflicts_with = "session")]
    agent: Option<String>,

    /// The directory to start the session in; a relative one is read against the
    /// current directory, which is the default.
    #[arg(long, value_name = "DIR", conflicts_with = "session")]
    cwd: Option<PathBuf>,

    /// Print the session id and exit once the daemon has accepted the prompt.
    /// The turn runs on, and a permission it asks for waits for whichever
    /// client opens the session next.
    #[arg(long)]
    detach: bool,

    /// `fail` exits 6 on a permission request, cancelling the turn when the
    /// session declares cancel and leaving it running otherwise; `wait` leaves
    /// it, and the agent's questions, for another client to answer.
    #[arg(long, value_enum, default_value_t = OnPermission::Fail, conflicts_with = "detach")]
    on_permission: OnPermission,

    /// Answer permission requests with the agent's allow-once option, or its
    /// first allowing one, which may be allow-always, when it offers no
    /// allow-once; the agent's questions are cancelled. A detached run refuses this.
    #[arg(long, conflicts_with_all = ["detach", "on_permission"])]
    dangerously_allow_all: bool,

    /// Exit 8 once this many seconds pass, cancelling the turn when the session
    /// declares cancel and leaving it running otherwise.
    #[arg(
        long,
        value_name = "SECS",
        conflicts_with = "detach",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    timeout: Option<u64>,

    /// Print one JSON object when the run ends, instead of streaming the reply.
    /// It is not a stream: a program that wants the turn as it happens speaks
    /// the protocol.
    #[arg(long)]
    json: bool,

    /// (experimental) Start no daemon and keep no session: the daemon's core runs
    /// in this process, with the agent as its child. Refuses `--on-permission wait`.
    #[arg(long, conflicts_with_all = ["detach", "session"])]
    ephemeral: bool,

    /// Start the session unattended: listed apart, and reaching a phone only
    /// when it needs a person, never when a turn just finishes.
    #[arg(long, conflicts_with_all = ["session", "ephemeral"])]
    unattended: bool,

    #[command(flatten)]
    backend: BackendArg,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum OnPermission {
    Fail,
    Wait,
}

/// What a `uniji run` resolves to before it connects.
#[derive(Debug, PartialEq, Eq)]
enum RunRequest {
    Wait(print::PrintRequest),
    Detach(start::StartRequest),
    Ephemeral(print::PrintRequest),
}

impl RunArgs {
    fn resolve(
        self,
        read_stdin: impl FnOnce() -> Result<String>,
        current_dir: impl FnOnce() -> Result<PathBuf>,
    ) -> Result<RunRequest> {
        let prompt = if self.prompt == "-" {
            read_stdin()?
        } else {
            self.prompt
        };
        anyhow::ensure!(!prompt.trim().is_empty(), "the prompt is empty");
        if self.ephemeral && self.on_permission == OnPermission::Wait {
            return Err(exit::Failure::error(
                exit::ExitKind::Usage,
                "--on-permission wait needs a daemon another client can reach; --ephemeral starts none",
            ));
        }
        let target = match self.session {
            Some(session) => print::Target::Continue(session),
            None => print::Target::New {
                agent: self.agent,
                cwd: session_dir(self.cwd, current_dir)?,
                unattended: self.unattended,
            },
        };
        if self.detach {
            return Ok(RunRequest::Detach(start::StartRequest { prompt, target }));
        }
        let request = print::PrintRequest {
            prompt,
            target,
            permissions: match (self.dangerously_allow_all, self.on_permission) {
                (true, _) => print::Permissions::AllowAll,
                (false, OnPermission::Fail) => print::Permissions::Fail,
                (false, OnPermission::Wait) => print::Permissions::Wait,
            },
            timeout: self.timeout.map(std::time::Duration::from_secs),
        };
        Ok(if self.ephemeral {
            RunRequest::Ephemeral(request)
        } else {
            RunRequest::Wait(request)
        })
    }
}

fn session_dir(
    cwd: Option<PathBuf>,
    current_dir: impl FnOnce() -> Result<PathBuf>,
) -> Result<PathBuf> {
    match cwd {
        Some(cwd) if cwd.is_absolute() => Ok(cwd),
        Some(cwd) => Ok(current_dir()?.join(cwd).components().collect()),
        None => current_dir(),
    }
}

#[derive(Args)]
struct BackendArg {
    /// The server to connect to, by its id in the configuration file; wins
    /// over `sessions.server`. With neither, this instance's own daemon.
    /// `run` and `session list` reach a declared `ssh` server; the other
    /// verbs reach only this instance's daemon.
    #[arg(long = "server", value_name = "ID")]
    backend: Option<String>,
}

impl BackendArg {
    /// Refuses a remote backend: only the terminal client reaches the declared backends so far.
    fn require_local(&self, instance: &uniji_config::Instance) -> Result<()> {
        match self.server(instance)? {
            Server::Local => Ok(()),
            Server::Ssh(remote) => Err(not_built(&remote.id.0)),
        }
    }

    /// This instance's daemon, or a declared `ssh` backend; a remote backend of
    /// another kind is refused.
    fn server(&self, instance: &uniji_config::Instance) -> Result<Server> {
        let config = uniji_config::layers::Layered::load(&[])?.config;
        match backend::select(&config, self.backend.as_deref(), &instance.credentials())? {
            backend::Selection::Local => Ok(Server::Local),
            backend::Selection::Remote(remote)
                if remote.backend.kind == uniji_config::BackendKind::SSH =>
            {
                Ok(Server::Ssh(Box::new(uniji_client::backends::Declared {
                    id: uniji_client::merge::BackendId(remote.id),
                    backend: remote.backend,
                    credential: remote.credential,
                })))
            }
            backend::Selection::Remote(remote) => Err(not_built(&remote.id)),
        }
    }
}

fn not_built(id: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "connecting to server {id} is not built for this command yet: it reaches only this instance's daemon"
    )
}

/// The server `run` and `session list` reach.
enum Server {
    Local,
    Ssh(Box<uniji_client::backends::Declared>),
}

impl Server {
    /// A connection to it; this instance's daemon is started when nothing listens.
    fn connect<'a>(
        &self,
        instance: &'a uniji_config::Instance,
        wanted: &'a uniji_client::daemon::Wanted,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<uniji_client::daemon::Connection>> + 'a>>
    {
        match self {
            Self::Local => Box::pin(print::connect(instance, wanted)),
            Self::Ssh(declared) => {
                let translator = tui::Translator {
                    program: translator::program(),
                    data_dir: instance.data_dir().to_path_buf(),
                };
                let dial = tui::connectors(&translator, &[server_kind::ServerKind::ssh()])
                    .dial((**declared).clone(), client_implementation());
                Box::pin(async move {
                    dial.await
                        .map_err(|error| exit::classify(exit::ExitKind::NoDaemon, error))
                })
            }
        }
    }

    fn refusing_ephemeral(&self) -> Result<()> {
        match self {
            Self::Local => Ok(()),
            Self::Ssh(declared) => anyhow::bail!(
                "--ephemeral runs the daemon's core in this process, so it reaches no server: drop --server {}",
                declared.id.0
            ),
        }
    }
}

#[derive(Args)]
struct ConnectArgs {
    #[command(flatten)]
    backend: BackendArg,
}

#[derive(Args)]
struct DaemonArgs {
    /// Declare an ACP agent, as `<id>=<command>`. Repeatable
    /// (`--agent claude=<cmd> --agent codex=<cmd>`); the first is the
    /// default for sessions that name no agent. Replaces the configuration
    /// file's agents for this daemon; without it, the file's are declared
    /// (`uniji agent add` writes them). Agents are spawned on first use.
    #[arg(long = "agent", value_name = "ID=COMMAND")]
    adapters: Vec<String>,

    /// Also serve the Uniji protocol over WebSocket at this address. Wins over
    /// the configuration file's `listener.address`; with neither, a plain
    /// daemon run exposes only its Unix socket.
    ///
    /// A bare port (`--listen 8420`) binds loopback only. Reaching the daemon
    /// from another machine — a phone over a tailnet — takes writing the
    /// address out (`--listen 0.0.0.0:8420`), which is deliberate. Only a
    /// device paired with `uniji pair` is admitted.
    #[arg(long, value_name = "ADDR")]
    listen: Option<String>,
}

impl DaemonArgs {
    /// The flags that set a key, as the layer above `--config`.
    fn settings(&self) -> Result<Vec<uniji_config::layers::Setting>> {
        let Some(listen) = &self.listen else {
            return Ok(Vec::new());
        };
        parse_listen_addr(listen)?;
        Ok(vec![uniji_config::layers::Setting::new(
            "listener.address",
            listen.clone(),
        )?])
    }

    /// Resolved by the rules a client applies before deciding this daemon is stale.
    fn adapter_specs(&self, config: &uniji_config::UserConfig) -> Result<Vec<DeclaredAdapter>> {
        Ok(uniji_config::resolve_adapters_with(config, &self.adapters)?)
    }
}

fn listen_addr(config: &uniji_config::UserConfig) -> Result<Option<SocketAddr>> {
    if config.listener.address.is_none() {
        return Ok(None);
    }
    Ok(config.listener_address(&config::config_file()?)?)
}

/// Resolves `--listen` to an address to bind, by the rule `listener.address` follows.
///
/// # Errors
///
/// When the value is neither a port nor an address.
pub fn parse_listen_addr(value: &str) -> Result<SocketAddr> {
    uniji_config::parse_listener_address(value)
        .map_err(|detail| anyhow::anyhow!("parsing --listen: {detail}"))
}

/// `RUST_LOG`, or warnings and errors when it is unset: the services run under
/// launchd, where nobody sets it.
pub fn log_filter() -> tracing_subscriber::EnvFilter {
    tracing_subscriber::EnvFilter::builder()
        .with_default_directive(tracing_subscriber::filter::LevelFilter::WARN.into())
        .from_env_lossy()
}

/// Exits 2 on a missing variable: the agent started this, and its log is where
/// the message lands.
async fn serve_session_tools() -> Result<()> {
    let environment = match session_mcp::from_env(|name| std::env::var(name).ok()) {
        Ok(environment) => environment,
        Err(error) => {
            return Err(exit::Failure::error(
                exit::ExitKind::Usage,
                format!("session-mcp: {error}"),
            ));
        }
    };
    session_mcp::run(environment).await
}

/// The shipped daemon: the core with every extension this binary links.
// Forwards `uniji_daemon::run`'s resolved values, which carries the same allow.
#[allow(clippy::too_many_arguments)]
async fn serve_daemon(
    daemon: DaemonExtras,
    specs: Vec<DeclaredAdapter>,
    session_meta: uniji_daemon::session_meta::SessionMeta,
    adapter_env: uniji_daemon::adapter_env::AdapterEnv,
    roots: uniji_daemon::browse::Roots,
    worktrees: uniji_config::Worktrees,
    instance: uniji_config::Instance,
    listen_addr: Option<SocketAddr>,
    tools_off: std::collections::BTreeSet<String>,
    declared_setup: uniji_daemon::declared_setup::DeclaredSetup,
    opentunnel: uniji_config::OpenTunnel,
    relays: uniji_client::hub::Relays,
    reread: uniji_daemon::agent_reload::Reread,
) -> Result<()> {
    let DaemonExtras {
        extensions,
        mounts: extra_mounts,
    } = daemon;
    let mounts: uniji_daemon::extension::Mounts = Box::new(move |socket, session_tokens| {
        let mut mounts = vec![mcp_endpoints::session_tools(socket, session_tokens.clone())];
        mounts.extend(extra_mounts(socket, session_tokens));
        mounts
    });
    uniji_daemon::run(
        specs,
        session_meta,
        adapter_env,
        roots,
        worktrees,
        instance,
        listen_addr,
        extensions,
        mounts,
        tools_off,
        declared_setup,
        semver::Version::parse(env!("CARGO_PKG_VERSION"))?,
        opentunnel,
        relays,
        reread,
    )
    .await
}

/// Reads the adapters again as `run_daemon` did: the file under the environment, then
/// `--config`, then `--agent`.
fn rereading(args: &DaemonArgs) -> Result<uniji_daemon::agent_reload::Reread> {
    let settings = args.settings()?;
    let declared = args.adapters.clone();
    Ok(std::sync::Arc::new(move || {
        let config = uniji_config::layers::Layered::load(&settings)?.config;
        Ok(uniji_config::resolve_adapters_with(&config, &declared)?)
    }))
}

async fn run_daemon(
    args: DaemonArgs,
    instance: uniji_config::Instance,
    daemon: DaemonExtras,
    kinds: &[server_kind::ServerKind],
) -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(log_filter())
        .with_writer(std::io::stderr)
        .init();

    // Loaded once: a second load could read a different file than the adapters came from.
    let config = uniji_config::layers::Layered::load(&args.settings()?)?.config;
    // Resolved before anything consumes `args` or the daemon sets up, so a bad `--agent`,
    // root or `--listen` fails before a session list is restored or a socket opens.
    let specs = args.adapter_specs(&config)?;
    let reread = rereading(&args)?;
    uniji_daemon::warn_if_none_declared(&specs, &config);
    let roots = uniji_daemon::browse::Roots::resolve(&config.files.roots, &instance)?;
    let listen_addr = listen_addr(&config)?;
    uniji_daemon::redact_adapter_stderr(config.redaction.adapter_stderr);
    let declared_setup =
        uniji_daemon::declared_setup::DeclaredSetup::from_config(&config, &instance.secrets());
    let translator = tui::Translator {
        program: translator::program(),
        data_dir: instance.data_dir().to_path_buf(),
    };
    let relays = uniji_client::hub::Relays::read(
        std::sync::Arc::new(tui::connectors(&translator, kinds)),
        &config.backends,
        &instance.secrets(),
    );

    serve_daemon(
        daemon,
        specs,
        uniji_daemon::session_meta::SessionMeta::from_config(&config),
        uniji_daemon::adapter_env::AdapterEnv::forcing_prompt_suggestions(
            config.forcing_prompt_suggestions(),
        ),
        roots,
        config.worktrees.clone(),
        instance,
        listen_addr,
        config.tools_off(),
        declared_setup,
        config.opentunnel.clone(),
        relays,
        reread,
    )
    .await
}

fn run_config(
    action: ConfigAction,
    given: &InstanceArgs,
    kinds: &[server_kind::ServerKind],
) -> Result<()> {
    let out = &mut std::io::stdout().lock();
    match action {
        ConfigAction::List(output) => {
            config::show(&uniji_config::layers::Layered::load(&[])?, output.json, out)
        }
        ConfigAction::Path => config::path(out),
        ConfigAction::Docs => config::docs(kinds, out),
        ConfigAction::Check(output) => config::check(
            &config::config_file()?,
            &given.resolve()?,
            &server_kind::names(kinds),
            output.json,
            out,
        ),
    }
}

/// Long enough for an `npx` adapter's first run, which downloads its package.
const ADAPTER_CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(90);

/// `run_adapter` runs on a blocking thread, so it may drive a runtime of its own.
fn initialize_adapter(command: &str) -> Result<uniji_daemon::probe::Answer> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(uniji_daemon::probe::initialize(
            command,
            ADAPTER_CHECK_TIMEOUT,
        ))
}

fn run_adapter(action: AdapterAction, instance: &uniji_config::Instance) -> Result<()> {
    let out = &mut std::io::stdout().lock();
    let fetch = adapter::http::UreqFetch::new();
    let ctx = adapter::AdapterContext {
        fetch: &fetch,
        config_path: &config::config_file()?,
        instance,
        platform: &adapter::registry::host_platform_keys(),
        on_path: &uniji_daemon::preflight::resolve_program,
        check: &initialize_adapter,
        reload: &|| adapter::reload::running_daemon(instance),
    };
    match action {
        AdapterAction::List(output) => adapter::list(
            &adapter::fetch_registry(&fetch)?,
            &uniji_config::UserConfig::load()?,
            output.json,
            out,
        ),
        AdapterAction::Add {
            id,
            command,
            replace,
            no_check,
        } => adapter::add(
            &adapter::fetch_registry(&fetch)?,
            &adapter::AddRequest {
                id: &id,
                command: command.as_deref(),
                replace,
                no_check,
            },
            &ctx,
            out,
        ),
        AdapterAction::Outdated(output) => {
            adapter::upgrade::outdated(&uniji_config::UserConfig::load()?, output.json, &ctx, out)
        }
        AdapterAction::Upgrade { ids } => adapter::upgrade::upgrade(&ids, &ctx, out),
    }
}

fn read_prompt_from_stdin() -> Result<String> {
    let mut prompt = String::new();
    std::io::Read::read_to_string(&mut std::io::stdin().lock(), &mut prompt)
        .context("reading the prompt from standard input")?;
    Ok(prompt)
}

/// `uniji run`. A daemon it has to spawn declares the configured adapters.
async fn send_prompt(args: RunArgs, instance: &uniji_config::Instance) -> Result<()> {
    if args.json {
        return send_prompt_json(args, instance).await;
    }
    let server = args.backend.server(instance)?;
    let request = args.resolve(read_prompt_from_stdin, || {
        std::env::current_dir().context("reading the current directory")
    })?;
    let wanted = &uniji_client::daemon::Wanted::configured(client_implementation())?;
    let stdout = &mut tokio::io::stdout();
    let seen = &mut print::Seen::default();
    match request {
        RunRequest::Wait(request) => {
            print::run_reporting_on(server.connect(instance, wanted), request, stdout, seen).await
        }
        RunRequest::Detach(request) => {
            start::run_on(server.connect(instance, wanted), request, stdout)
                .await
                .map(drop)
        }
        RunRequest::Ephemeral(request) => {
            server.refusing_ephemeral()?;
            run_ephemeral(wanted, request, stdout, seen).await
        }
    }
}

/// `uniji run --ephemeral`: the daemon's core in this process, over a socketpair.
async fn run_ephemeral(
    wanted: &uniji_client::daemon::Wanted,
    request: print::PrintRequest,
    out: &mut impl terminal::Output,
    seen: &mut print::Seen,
) -> Result<()> {
    let config = uniji_config::layers::Layered::load(&[])?.config;
    let core = uniji_daemon::ephemeral::serve_in_process(
        wanted.adapters.clone(),
        uniji_daemon::session_meta::SessionMeta::from_config(&config),
        &uniji_daemon::adapter_env::AdapterEnv::forcing_prompt_suggestions(
            config.forcing_prompt_suggestions(),
        ),
        semver::Version::parse(env!("CARGO_PKG_VERSION"))?,
    )?;
    print_on_core(core, &wanted.client, request, out, seen).await
}

async fn print_on_core(
    (stream, serving): (tokio::net::UnixStream, tokio::task::JoinHandle<()>),
    client: &uniji_protocol::initialize::Implementation,
    request: print::PrintRequest,
    out: &mut impl terminal::Output,
    seen: &mut print::Seen,
) -> Result<()> {
    let connection = uniji_client::daemon::handshake_on(stream, client);
    let printed = print::run_reporting_on(connection, request, out, seen).await;
    if printed.is_ok() {
        serving.await?;
    } else {
        // A request still in flight holds the core past the client's hang-up.
        serving.abort();
    }
    printed
}

/// A waiting run prints its document on a failure too, and still exits with the failure's
/// code; a detached run that fails prints none.
async fn send_prompt_json(args: RunArgs, instance: &uniji_config::Instance) -> Result<()> {
    let detached = args.detach;
    let mut reply = Vec::new();
    let mut seen = print::Seen::default();
    let ran = async {
        let server = args.backend.server(instance)?;
        let request = args.resolve(read_prompt_from_stdin, || {
            std::env::current_dir().context("reading the current directory")
        })?;
        let wanted = &uniji_client::daemon::Wanted::configured(client_implementation())?;
        match request {
            RunRequest::Wait(request) => print::run_reporting_on(
                server.connect(instance, wanted),
                request,
                &mut reply,
                &mut seen,
            )
            .await
            .map(|()| None),
            RunRequest::Detach(request) => {
                start::run_on(server.connect(instance, wanted), request, &mut Vec::new())
                    .await
                    .map(Some)
            }
            RunRequest::Ephemeral(request) => {
                server.refusing_ephemeral()?;
                run_ephemeral(wanted, request, &mut reply, &mut seen)
                    .await
                    .map(|()| None)
            }
        }
    }
    .await;
    let (printed, result) = match ran {
        Ok(Some(session_id)) => (
            Some(document::render(&document::Detached { session_id })?),
            Ok(()),
        ),
        Err(error) if detached => (None, Err(error)),
        ran => {
            let mut text = String::from_utf8_lossy(&reply).into_owned();
            if seen.appended_newline {
                text.pop();
            }
            let error = ran.err();
            let printed = document::render(&document::Run {
                session_id: seen.session_id,
                stop_reason: seen.stop_reason,
                text,
                error: error.as_ref().map(|error| document::RunError {
                    kind: exit::exit_kind(error),
                    message: format!("{error:#}"),
                }),
            })?;
            (Some(printed), error.map_or(Ok(()), Err))
        }
    };
    if let Some(printed) = printed {
        use std::io::Write as _;
        let mut stdout = std::io::stdout().lock();
        stdout.write_all(printed.as_bytes())?;
        stdout.flush()?;
    }
    result
}

fn read_env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

impl SessionAction {
    fn backend(&self) -> &BackendArg {
        match self {
            Self::List { backend, .. }
            | Self::Start(SessionStartArgs { backend, .. })
            | Self::Show { backend, .. }
            | Self::Wait { backend, .. }
            | Self::Tail { backend, .. }
            | Self::Rename { backend, .. }
            | Self::Archive { backend, .. }
            | Self::Send { backend, .. }
            | Self::Cancel { backend, .. }
            | Self::Close { backend, .. }
            | Self::Fork { backend, .. } => backend,
        }
    }
}

/// Parses `argv` as the binary does and runs the `uniji session` verb it names in `context`,
/// printing to `out`. Standard input is not read: a prompt of `-` is refused. So is
/// `--config`, since the configuration a verb reads is the process's, not the call's.
///
/// # Errors
///
/// When `argv` does not parse, sets `--config` or names no session verb, or the verb fails.
pub async fn run_session_argv<I, T>(
    argv: I,
    context: &SessionContext<'_>,
    out: &mut (impl tokio::io::AsyncWrite + Unpin),
) -> Result<()>
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let cli = Cli::try_parse_argv(argv)
        .map_err(|error| exit::Failure::error(exit::ExitKind::Usage, error.to_string()))?;
    if !cli.settings.is_empty() {
        return Err(exit::Failure::error(
            exit::ExitKind::Usage,
            "--config is not read here: a session verb run as a library call reads the \
             process's configuration",
        ));
    }
    let Some(Command::Session(action)) = cli.command else {
        anyhow::bail!("not a `uniji session` verb");
    };
    run_session_with(
        action,
        context,
        || anyhow::bail!("no standard input here"),
        out,
    )
    .await
}

/// `uniji session`. Only `start` starts a daemon.
async fn run_session(action: SessionAction, instance: &uniji_config::Instance) -> Result<()> {
    let cwd = match &action {
        SessionAction::Start(args) if args.cwd.as_deref().is_none_or(Path::is_relative) => {
            std::env::current_dir().context("reading the current directory")?
        }
        _ => PathBuf::new(),
    };
    let context = SessionContext {
        instance,
        wanted: None,
        env: &read_env,
        cwd: &cwd,
    };
    run_session_with(
        action,
        &context,
        read_prompt_from_stdin,
        &mut tokio::io::stdout(),
    )
    .await
}

async fn run_session_with(
    action: SessionAction,
    context: &SessionContext<'_>,
    read_stdin: impl FnOnce() -> Result<String>,
    out: &mut (impl tokio::io::AsyncWrite + Unpin),
) -> Result<()> {
    let instance = context.instance;
    let env = context.env;
    if !matches!(action, SessionAction::List { .. }) {
        action.backend().require_local(instance)?;
    }
    let socket = &instance.socket();
    match action {
        SessionAction::List {
            agent,
            cwd,
            state,
            archived,
            output,
            backend,
        } => {
            let filters = session::Filters {
                agent,
                cwd,
                state,
                archived,
            };
            match backend.server(instance)? {
                Server::Local => session::list(socket, &filters, output.json, out).await,
                server @ Server::Ssh(_) => {
                    let wanted = uniji_client::daemon::Wanted::configured(client_implementation())?;
                    let connection = server.connect(instance, &wanted).await?;
                    session::list_on(connection, &filters, output.json, out).await
                }
            }
        }
        SessionAction::Start(args) => {
            let request = session::StartRequest {
                agent: args.agent,
                cwd: session_dir(args.cwd, || Ok(context.cwd.to_path_buf()))?,
                title: args.title,
                worktree: args.worktree,
                unattended: args.unattended,
                model: args.model,
                effort: args.effort,
                mode: args.mode,
                prompt: args.prompt,
            };
            if let Some(at) = &args.at {
                let scheduled = session::later::schedule(at, &request, instance, env).await?;
                return session::later::print(scheduled, args.output.json, out).await;
            }
            let configured;
            let wanted = if let Some(wanted) = context.wanted {
                wanted
            } else {
                configured = uniji_client::daemon::Wanted::configured(client_implementation())?;
                &configured
            };
            session::start(instance, wanted, request, env, args.output.json, out).await
        }
        SessionAction::Show { id, output, .. } => {
            session::show(socket, &id.into(), env, output.json, out).await
        }
        SessionAction::Wait {
            id,
            until,
            timeout,
            output,
            ..
        } => {
            let timeout = timeout.map(std::time::Duration::from_secs);
            session::wait(socket, &id, until.into(), timeout, output.json, out).await
        }
        SessionAction::Tail { id, output, .. } => {
            session::tail(socket, &id, output.json, out, &mut tokio::io::stderr()).await
        }
        SessionAction::Rename { mut words, .. } => {
            let title = words.pop().unwrap_or_default();
            session::rename(socket, &words.pop().into(), env, &title).await
        }
        SessionAction::Archive { id, .. } => session::archive(socket, &id.into(), env).await,
        SessionAction::Send {
            id, prompt, steer, ..
        } => {
            let prompt = if prompt == "-" { read_stdin()? } else { prompt };
            anyhow::ensure!(!prompt.trim().is_empty(), "the prompt is empty");
            session::send(socket, &id, &prompt, steer, env).await
        }
        SessionAction::Cancel { id, .. } => session::cancel(socket, &id).await,
        SessionAction::Close { id, .. } => session::close(socket, &id).await,
        SessionAction::Fork { id, output, .. } => {
            session::fork(socket, &id, output.json, out).await
        }
    }
}

/// Bare `uniji`: the terminal client, on this instance's daemon and every
/// declared backend, or on the one server `--server` names.
async fn run_client(
    connect: ConnectArgs,
    instance: uniji_config::Instance,
    kinds: &[server_kind::ServerKind],
) -> Result<()> {
    let config = uniji_config::layers::Layered::load(&[])?.config;
    let flag = connect.backend.backend.as_deref();
    let translator = tui::Translator {
        program: translator::program(),
        data_dir: instance.data_dir().to_path_buf(),
    };
    let credentials = instance.credentials();
    if let Some(named) = flag {
        let server = tui::named_server(&config, named, &credentials)?;
        let declared = config.backends.contains_key(named);
        let connectors = tui::connectors(&translator, kinds);
        let client = client_implementation();
        let reaching = tui::reach(server, connectors, &client, declared);
        return uniji_tui::run(reaching, &config.terminal, &mut tui::keep_list).await;
    }
    let backends = tui::backends(&config, &credentials, &translator, kinds)?;
    let wanted = uniji_client::daemon::Wanted::configured(client_implementation())?;
    let reaching = uniji_tui::Client::reaching(&instance, &wanted, backends);
    uniji_tui::run(reaching, &config.terminal, &mut tui::keep_list).await
}

/// Runs the command this process's arguments name; a malformed one exits here, as clap does.
///
/// # Errors
///
/// When the command fails: [`exit::report`] reads the exit code off the error.
pub async fn run() -> Result<()> {
    run_with(Extras::default()).await
}

/// [`run`], with what a build links beyond the public core.
///
/// # Errors
///
/// When an extra verb shadows a core one, or the command fails: [`exit::report`] reads
/// the exit code off the error.
pub async fn run_with(extras: Extras) -> Result<()> {
    run_argv(extras, std::env::args_os()).await
}

async fn run_argv<I, T>(extras: Extras, command_line: I) -> Result<()>
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let core = <Cli as clap::CommandFactory>::command();
    if let Some(clash) = extras
        .commands
        .iter()
        .find(|extra| core.find_subcommand(extra.command.get_name()).is_some())
    {
        anyhow::bail!(
            "the extra verb `{}` shadows a core one",
            clash.command.get_name()
        );
    }
    let kinds = server_kind::every(&extras.kinds);
    let mut cli = Cli::try_parse_with(&extras.commands, &kinds, command_line)
        .unwrap_or_else(|error| error.exit());
    uniji_config::layers::set_command_line(std::mem::take(&mut cli.settings));
    if let Some((index, matches)) = cli.extra.take() {
        return (extras.commands[index].run)(matches).await;
    }
    let instance = || cli.instance.resolve();

    match cli.command {
        Some(Command::Daemon(args)) => {
            let daemon = extras
                .daemon
                .map_or_else(DaemonExtras::default, |build| build());
            Box::pin(run_daemon(args, instance()?, daemon, &kinds)).await
        }
        Some(Command::Pair(args)) => pair_route::run(args, &instance()?),
        Some(Command::Session(action)) => run_session(action, &instance()?).await,
        Some(Command::Connect) => {
            connect::splice(&instance()?, connect::detached_stdin(), tokio::io::stdout()).await
        }
        Some(Command::Docs) => reference::write(
            &command_with(&extras.commands, &kinds),
            &server_kind::names(&kinds),
            &mut std::io::stdout().lock(),
        ),
        Some(Command::Completions { shell }) => generate::completions(
            command_with(&extras.commands, &kinds),
            shell,
            &mut std::io::stdout().lock(),
        ),
        Some(Command::Man) => generate::man_page(
            command_with(&extras.commands, &kinds),
            &mut std::io::stdout().lock(),
        ),
        Some(Command::Device(action)) => {
            pair::run_device(action, &pair::devices_path(&instance()?)?)
        }
        Some(Command::Config(action)) => run_config(action, &cli.instance, &kinds),
        Some(Command::Agent(args)) => {
            let instance = instance()?;
            tokio::task::spawn_blocking(move || run_adapter(args.action, &instance)).await?
        }
        Some(Command::Server(args)) => {
            let instance = instance()?;
            let kinds = kinds.clone();
            tokio::task::spawn_blocking(move || {
                backend::command::run(args.action, &instance, &kinds)
            })
            .await?
        }
        Some(Command::Tool(action)) => tool::run(action, &instance()?).await,
        Some(Command::SessionMcp) => serve_session_tools().await,
        Some(Command::AgentHost { stage }) => match stage {
            HostCmd::Launch(args) => {
                uniji_adapter_host::run(uniji_adapter_host::HostStage::Launch(args.into())).await
            }
            HostCmd::Serve(args) => {
                uniji_adapter_host::run(uniji_adapter_host::HostStage::Serve(args.into())).await
            }
            HostCmd::List(output) => {
                list::run(
                    &instance()?.hosts_dir(),
                    output.json,
                    &mut tokio::io::stdout(),
                )
                .await
            }
            HostCmd::Stop { name } => {
                let hosts_dir = instance()?.hosts_dir();
                list::stop(&hosts_dir, name.as_deref(), &mut tokio::io::stdout()).await
            }
        },
        Some(Command::Run(args)) => Box::pin(send_prompt(args, &instance()?)).await,
        None => run_client(cli.client, instance()?, &kinds).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    #[test]
    fn session_mcp_is_a_hidden_subcommand() {
        assert!(matches!(
            parse(&["session-mcp"]).command,
            Some(Command::SessionMcp)
        ));
        let help = <Cli as clap::CommandFactory>::command()
            .render_long_help()
            .to_string();
        assert!(!help.contains("session-mcp"), "{help}");
    }

    fn probe_extra() -> ExtraCommand {
        ExtraCommand {
            command: clap::Command::new("probe").arg(clap::Arg::new("x").long("x")),
            run: |matches| {
                Box::pin(async move {
                    let x = matches.get_one::<String>("x").cloned().unwrap_or_default();
                    anyhow::bail!("probe ran with {x}")
                })
            },
        }
    }

    #[tokio::test]
    async fn an_extra_subcommand_is_parsed_and_dispatched() {
        let extras = Extras {
            daemon: None,
            commands: vec![probe_extra()],
            kinds: Vec::new(),
        };
        let error = run_argv(extras, ["uniji", "probe", "--x", "seven"])
            .await
            .expect_err("the probe fails on purpose");
        assert_eq!(error.to_string(), "probe ran with seven");
    }

    #[tokio::test]
    async fn an_extra_cannot_shadow_a_core_verb() {
        let mut shadow = probe_extra();
        shadow.command = clap::Command::new("daemon");
        let extras = Extras {
            daemon: None,
            commands: vec![shadow],
            kinds: Vec::new(),
        };
        let error = run_argv(extras, ["uniji", "daemon"])
            .await
            .expect_err("refused");
        assert!(error.to_string().contains("daemon"), "{error}");
    }

    #[test]
    fn the_public_build_has_no_extension_verbs() {
        for verb in ["review-mcp", "fixtures", "translator"] {
            let Err(error) = Cli::try_parse_argv(["uniji", verb]) else {
                panic!("{verb} parsed");
            };
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::InvalidSubcommand,
                "{verb}: {error}"
            );
        }
    }

    #[test]
    fn bare_uniji_takes_the_terminal_clients_arguments() {
        let cli = parse(&["--server", "desk", "--instance", "work"]);
        assert!(cli.command.is_none());
        assert_eq!(cli.client.backend.backend.as_deref(), Some("desk"));
        assert_eq!(cli.instance.instance.as_deref(), Some("work"));

        let help = <Cli as clap::CommandFactory>::command()
            .render_long_help()
            .to_string();
        assert!(help.contains("Connect to this server alone"), "{help}");
        assert!(!help.contains("wins over `sessions.server`"), "{help}");

        let tui = Cli::try_parse_argv(["uniji", "tui"]);
        assert!(tui.is_err(), "`uniji tui` is gone");
    }

    fn help_of(path: &[&str]) -> String {
        let mut command = <Cli as clap::CommandFactory>::command();
        for name in path {
            command = command
                .find_subcommand(name)
                .unwrap_or_else(|| panic!("no subcommand {name}"))
                .clone();
        }
        command.render_help().to_string()
    }

    #[test]
    fn help_names_the_reference_an_agent_reads() {
        let help = help_of(&[]);
        assert!(help_line(&help, "docs").is_some(), "{help}");
        assert!(help.contains("reads `uniji docs`"), "{help}");
    }

    fn help_line<'a>(help: &'a str, command: &str) -> Option<&'a str> {
        help.lines()
            .find(|line| line.split_whitespace().next() == Some(command))
    }

    fn parse(argv: &[&str]) -> Cli {
        let mut full = vec!["uniji"];
        full.extend_from_slice(argv);
        Cli::try_parse_argv(full).unwrap_or_else(|error| panic!("{error}"))
    }

    #[test]
    fn every_session_verb_takes_a_backend() {
        for verb in [
            &["list"][..],
            &["start"],
            &["show"],
            &["wait", "s"],
            &["tail", "s"],
            &["rename", "t"],
            &["archive"],
            &["send", "s", "p"],
            &["cancel", "s"],
            &["close", "s"],
            &["fork", "s"],
        ] {
            let argv: Vec<&str> = ["session"]
                .into_iter()
                .chain(verb.iter().copied())
                .chain(["--server", "work"])
                .collect();
            let Some(Command::Session(action)) = parse(&argv).command else {
                panic!("{argv:?} is a session verb");
            };
            assert_eq!(
                action.backend().backend.as_deref(),
                Some("work"),
                "{argv:?}"
            );
        }
    }

    #[test]
    fn session_stop_is_gone_without_an_alias() {
        assert!(Cli::try_parse_argv(["uniji", "session", "stop", "s"]).is_err());
    }

    #[test]
    fn rename_takes_an_optional_id_before_the_title() {
        for (argv, expected) in [
            (&["session", "rename", "Fix it"][..], vec!["Fix it"]),
            (&["session", "rename", "s1", "Fix it"], vec!["s1", "Fix it"]),
        ] {
            let Some(Command::Session(SessionAction::Rename { words, .. })) = parse(argv).command
            else {
                panic!("{argv:?} renames");
            };
            assert_eq!(words, expected);
        }
    }

    #[test]
    fn the_new_session_verbs_say_they_are_experimental() {
        let help = help_of(&["session"]);
        for verb in [
            "start", "show", "wait", "tail", "rename", "archive", "send", "cancel", "close", "fork",
        ] {
            let line = help_line(&help, verb).unwrap_or_else(|| panic!("{verb} in:\n{help}"));
            assert!(line.contains("(experimental)"), "{line}");
        }
        assert!(!help_line(&help, "list").is_some_and(|line| line.contains("experimental")));
    }

    /// The daemon args behind `uniji daemon`, for the adapter-resolution tests
    /// that used to live in the daemon crate's own `main.rs`.
    fn daemon_args(flags: &[&str]) -> DaemonArgs {
        let mut with_subcommand = vec!["daemon"];
        with_subcommand.extend_from_slice(flags);
        match parse(&with_subcommand).command {
            Some(Command::Daemon(args)) => args,
            _ => panic!("`daemon` must parse as the daemon subcommand"),
        }
    }

    #[test]
    fn help_names_the_tier() {
        let help = help_of(&[]);
        for experimental in ["translator", "fixtures"] {
            if let Some(line) = help_line(&help, experimental) {
                assert!(line.contains("(experimental)"), "{line}");
            }
        }
        let group = help_line(&help, "agent-host").unwrap_or_else(|| panic!("{help}"));
        assert!(group.contains("(experimental)"), "{group}");
        for public in ["daemon", "run", "pair", "session", "device", "config"] {
            let line = help_line(&help, public).unwrap_or_else(|| panic!("{public}: {help}"));
            assert!(!line.contains("experimental"), "{line}");
        }
        for plumbing in ["review-mcp", "session-mcp"] {
            assert!(help_line(&help, plumbing).is_none(), "{help}");
        }
        let hosts = help_of(&["agent-host"]);
        for verb in ["list", "stop"] {
            let line = help_line(&hosts, verb).unwrap_or_else(|| panic!("{verb} in:\n{hosts}"));
            assert!(line.contains("(experimental)"), "{line}");
        }
        for plumbing in ["launch", "serve"] {
            assert!(help_line(&hosts, plumbing).is_none(), "{hosts}");
        }
    }

    #[test]
    fn a_bare_group_prints_its_help() {
        for group in ["session", "device", "config", "agent-host"] {
            let error = Cli::try_parse_argv(["uniji", group])
                .err()
                .unwrap_or_else(|| panic!("bare {group} parsed"));
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand,
                "{group}"
            );
        }
    }

    #[test]
    fn session_list_takes_a_backend() {
        assert!(matches!(
            parse(&["session", "list", "--server", "work"]).command,
            Some(Command::Session(SessionAction::List { backend, .. })) if backend.backend.as_deref() == Some("work")
        ));
    }

    #[test]
    fn a_session_state_is_asked_for_by_the_wires_name() {
        for state in session::STATES {
            assert_eq!(listed_state(state), state);
        }
        parse(&["session", "wait", "s", "--until", "requires_action"]);
        for argv in [
            &["session", "list", "--status", "running"][..],
            &["session", "list", "--state", "_sh.uniji/running"],
            &["session", "wait", "s", "--until", "needs-user"],
        ] {
            let full = ["uniji"].into_iter().chain(argv.iter().copied());
            assert!(Cli::try_parse_argv(full).is_err(), "{argv:?}");
        }
    }

    fn listed_state(state: &str) -> String {
        match parse(&["session", "list", "--state", state]).command {
            Some(Command::Session(SessionAction::List {
                state: Some(state), ..
            })) => state,
            _ => panic!("a session list with a state"),
        }
    }

    #[test]
    fn a_session_state_is_asked_for_by_the_word_the_state_column_prints() {
        assert_eq!(listed_state("asleep"), "_sh.uniji/asleep");
        assert_eq!(listed_state("lost"), "_sh.uniji/lost");
    }

    #[test]
    fn adapter_flags_declare_named_adapters_in_order() {
        let specs = daemon_args(&["--agent", "claude=claude-acp", "--agent", "codex=codex-acp"])
            .adapter_specs(&uniji_config::UserConfig::default())
            .expect("resolves");

        let named: Vec<(&str, &str)> = specs
            .iter()
            .map(|spec| (spec.name.as_str(), spec.command.as_str()))
            .collect();
        assert_eq!(
            named,
            [("claude", "claude-acp"), ("codex", "codex-acp")],
            "declaration order decides the default adapter, so it must survive parsing"
        );
    }

    #[test]
    fn a_malformed_adapter_flag_is_rejected() {
        assert!(
            daemon_args(&["--agent", "no-separator"])
                .adapter_specs(&uniji_config::UserConfig::default())
                .is_err()
        );
    }

    /// Only `uniji daemon` declares agents, and only `uniji run` and `session` select one.
    #[test]
    fn only_the_daemon_declares_and_only_run_selects() {
        fn longs_by_command(command: &clap::Command, path: &str, out: &mut Vec<(String, String)>) {
            for arg in command.get_arguments() {
                if let Some(long) = arg.get_long() {
                    out.push((path.to_string(), long.to_string()));
                }
            }
            for sub in command.get_subcommands() {
                longs_by_command(sub, &format!("{path} {}", sub.get_name()), out);
            }
        }
        let mut longs = Vec::new();
        longs_by_command(
            &with_settings(<Cli as clap::CommandFactory>::command()),
            "uniji",
            &mut longs,
        );
        let owners = |flag: &str| -> Vec<&str> {
            longs
                .iter()
                .filter(|(_, long)| long == flag)
                .map(|(path, _)| path.as_str())
                .collect()
        };

        assert_eq!(owners("adapter"), [] as [&str; 0]);
        assert_eq!(
            owners("agent"),
            [
                "uniji daemon",
                "uniji run",
                "uniji session list",
                "uniji session start"
            ]
        );
        assert_eq!(owners("agent-cmd"), [] as [&str; 0]);
    }

    /// A client hands its `--config` to a daemon it starts; a set the two
    /// resolved differently would read that daemon as stale.
    #[test]
    fn a_client_and_the_daemon_it_starts_resolve_one_adapter_set_from_config() {
        let path = std::path::Path::new("/tmp/uniji/config.toml");
        let client = Cli::try_parse_argv([
            "uniji",
            "--config",
            "agents.a.command=one --flag",
            "--config",
            "agents.b.command=two",
            "--config",
            "sessions.agent=b",
        ])
        .expect("parses");
        let client_config = uniji_config::layers::Layered::resolve(
            "",
            path,
            uniji_config::layers::Layers {
                command_line: &client.settings,
                ..Default::default()
            },
        )
        .expect("resolves")
        .config;
        let wanted = uniji_config::resolve_adapters_with(&client_config, &[]).expect("resolves");

        let mut daemon_argv = vec!["uniji".to_string(), "daemon".to_string()];
        daemon_argv.extend(uniji_client::daemon::daemon_settings_args(&client.settings));
        let daemon = Cli::try_parse_argv(daemon_argv).expect("parses");
        let Some(Command::Daemon(args)) = daemon.command else {
            panic!("`daemon` must parse as the daemon subcommand");
        };
        let daemon_config = uniji_config::layers::Layered::resolve(
            "",
            path,
            uniji_config::layers::Layers {
                command_line: &daemon.settings,
                flags: &args.settings().expect("settings"),
                ..Default::default()
            },
        )
        .expect("resolves")
        .config;
        let advertised = args.adapter_specs(&daemon_config).expect("resolves");

        let named: Vec<(&str, &str)> = wanted
            .iter()
            .map(|adapter| (adapter.name.as_str(), adapter.command.as_str()))
            .collect();
        assert_eq!(named, [("b", "two"), ("a", "one --flag")]);
        assert_eq!(advertised, wanted);
    }

    /// An update script recovers the installed commit by taking whatever sits
    /// in the trailing parentheses of this line. That makes the shape a contract
    /// between the binary and the script, not a cosmetic choice, so it is pinned
    /// here rather than left to be discovered by an update that silently
    /// reinstalls every time.
    #[test]
    fn the_version_line_ends_in_the_build_sha() {
        assert_eq!(
            VERSION,
            format!("{} ({BUILD_SHA})", env!("CARGO_PKG_VERSION"))
        );

        let recovered = VERSION
            .rsplit_once('(')
            .and_then(|(_, tail)| tail.strip_suffix(')'))
            .expect("a parenthesised sha to recover");
        assert_eq!(recovered, BUILD_SHA);
        assert_ne!(BUILD_SHA, "");
    }

    /// Absent `--listen` is the whole of "off by default": there is no
    /// address, so `run` never reaches `ws::bind` at all.
    #[test]
    fn no_listen_flag_means_no_websocket_listener() {
        assert_eq!(daemon_listens(&[], "").expect("resolves"), None);
    }

    fn listening_at(address: &str) -> String {
        format!("[listener]\naddress = {address:?}\n")
    }

    /// Where `uniji daemon <flags>` listens, over a file reading `file`.
    fn daemon_listens(flags: &[&str], file: &str) -> Result<Option<SocketAddr>> {
        let settings = daemon_args(flags).settings()?;
        let layered = uniji_config::layers::Layered::resolve(
            file,
            std::path::Path::new("/tmp/config.toml"),
            uniji_config::layers::Layers {
                flags: &settings,
                ..Default::default()
            },
        )?;
        listen_addr(&layered.config)
    }

    #[test]
    fn the_files_listener_address_starts_the_listener_as_listen_does() {
        let addr = daemon_listens(&[], &listening_at("8420")).expect("resolves");
        assert_eq!(addr, Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 8420))));
    }

    #[test]
    fn listen_wins_over_the_files_listener_address() {
        let addr =
            daemon_listens(&["--listen", "0.0.0.0:9000"], &listening_at("8420")).expect("resolves");
        assert_eq!(addr, Some(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 9000))));
    }

    /// An under-specified address resolves to the private reading of it.
    #[test]
    fn a_bare_port_binds_loopback_only() {
        let addr = daemon_listens(&["--listen", "8420"], "")
            .expect("resolves")
            .expect("an address");

        assert_eq!(addr, SocketAddr::from((Ipv4Addr::LOCALHOST, 8420)));
        assert!(
            addr.ip().is_loopback(),
            "a bare port must never widen to every interface on its own"
        );
    }

    /// ...and reaching past this machine stays available, but only spelled out.
    #[test]
    fn a_full_address_is_bound_as_written() {
        let addr = daemon_listens(&["--listen", "0.0.0.0:8420"], "")
            .expect("resolves")
            .expect("an address");

        assert_eq!(addr, SocketAddr::from((Ipv4Addr::UNSPECIFIED, 8420)));
    }

    #[test]
    fn a_malformed_listen_flag_is_rejected() {
        assert!(daemon_listens(&["--listen", "not-an-address"], "").is_err());
    }

    /// The one-binary invariant: bare `uniji` is the TUI, not a help screen.
    #[test]
    fn bare_uniji_dispatches_to_the_terminal_client() {
        assert!(parse(&[]).command.is_none());
    }

    fn run_args(flags: &[&str]) -> RunArgs {
        let mut with_subcommand = vec!["run"];
        with_subcommand.extend_from_slice(flags);
        match parse(&with_subcommand).command {
            Some(Command::Run(args)) => args,
            _ => panic!("`run` must parse as the run subcommand"),
        }
    }

    fn resolved(flags: &[&str]) -> RunRequest {
        run_args(flags)
            .resolve(
                || Ok("from stdin\n".to_string()),
                || Ok(PathBuf::from("/here")),
            )
            .expect("resolves")
    }

    fn new_in(agent: Option<&str>, cwd: &str) -> print::Target {
        print::Target::New {
            agent: agent.map(str::to_string),
            cwd: PathBuf::from(cwd),
            unattended: false,
        }
    }

    #[test]
    fn run_streams_into_a_new_session_in_the_current_directory() {
        assert_eq!(
            resolved(&["hello"]),
            RunRequest::Wait(print::PrintRequest {
                prompt: "hello".to_string(),
                target: new_in(None, "/here"),
                permissions: print::Permissions::Fail,
                timeout: None,
            })
        );
    }

    #[test]
    fn waiting_on_a_permission_is_asked_for_by_name() {
        let RunRequest::Wait(request) = resolved(&["--on-permission", "wait", "hello"]) else {
            panic!("waits");
        };
        assert_eq!(request.permissions, print::Permissions::Wait);
        assert!(
            Cli::try_parse_argv([
                "uniji",
                "run",
                "--on-permission",
                "wait",
                "--dangerously-allow-all",
                "hi"
            ])
            .is_err()
        );
    }

    /// The waiting form used to send no directory.
    #[test]
    fn the_directory_defaults_to_the_current_one_with_and_without_detach() {
        let RunRequest::Wait(waiting) = resolved(&["hello"]) else {
            panic!("waits");
        };
        let RunRequest::Detach(detached) = resolved(&["--detach", "hello"]) else {
            panic!("detaches");
        };
        assert_eq!(waiting.target, new_in(None, "/here"));
        assert_eq!(detached.target, new_in(None, "/here"));
    }

    #[test]
    fn a_relative_directory_is_read_against_the_current_one() {
        for (cwd, expected) in [
            ("./repo", "/here/repo"),
            ("../there", "/here/../there"),
            ("/elsewhere", "/elsewhere"),
        ] {
            let RunRequest::Wait(request) = resolved(&["--cwd", cwd, "hello"]) else {
                panic!("waits");
            };
            assert_eq!(request.target, new_in(None, expected), "{cwd}");
        }
    }

    #[test]
    fn run_takes_an_agent_and_a_directory() {
        assert_eq!(
            resolved(&["--agent", "codex", "--cwd", "/work", "--detach", "hello"]),
            RunRequest::Detach(start::StartRequest {
                prompt: "hello".to_string(),
                target: new_in(Some("codex"), "/work"),
            })
        );
    }

    #[test]
    fn a_dash_reads_the_prompt_from_stdin() {
        let RunRequest::Wait(request) = resolved(&["-"]) else {
            panic!("waits");
        };
        assert_eq!(request.prompt, "from stdin\n");
    }

    #[test]
    fn an_empty_prompt_is_refused() {
        let error = run_args(&["-"])
            .resolve(|| Ok("\n".to_string()), || Ok(PathBuf::from("/here")))
            .expect_err("refused");
        assert!(error.to_string().contains("empty"), "{error}");
    }

    #[test]
    fn a_session_is_continued_with_or_without_detach() {
        let target = print::Target::Continue("claude:1:abc".to_string());
        assert_eq!(
            resolved(&[
                "--session",
                "claude:1:abc",
                "--dangerously-allow-all",
                "again"
            ]),
            RunRequest::Wait(print::PrintRequest {
                prompt: "again".to_string(),
                target: target.clone(),
                permissions: print::Permissions::AllowAll,
                timeout: None,
            })
        );
        assert_eq!(
            resolved(&["--session", "claude:1:abc", "--detach", "again"]),
            RunRequest::Detach(start::StartRequest {
                prompt: "again".to_string(),
                target,
            })
        );
    }

    #[test]
    fn a_timeout_bounds_a_waiting_run_and_is_refused_beside_detach() {
        let RunRequest::Wait(request) = resolved(&["--timeout", "30", "hello"]) else {
            panic!("waits");
        };
        assert_eq!(request.timeout, Some(std::time::Duration::from_secs(30)));
        let error = Cli::try_parse_argv(["uniji", "run", "--timeout", "30", "--detach", "hi"])
            .err()
            .expect("--timeout beside --detach is refused");
        assert_eq!(error.kind(), clap::error::ErrorKind::ArgumentConflict);
        let error = Cli::try_parse_argv(["uniji", "run", "--timeout", "0", "hi"])
            .err()
            .expect("a zero timeout is refused");
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    }

    /// A continued session already has its agent and directory.
    #[test]
    fn an_agent_or_a_directory_beside_a_session_is_a_usage_error() {
        for flag in [["--agent", "codex"], ["--cwd", "/work"]] {
            let error =
                Cli::try_parse_argv(["uniji", "run", "--session", "s", flag[0], flag[1], "hi"])
                    .err()
                    .unwrap_or_else(|| panic!("{} beside --session is refused", flag[0]));
            assert_eq!(error.kind(), clap::error::ErrorKind::ArgumentConflict);
        }
    }

    #[test]
    fn an_ephemeral_run_streams_into_a_new_session_and_fails_on_a_permission() {
        assert_eq!(
            resolved(&["--ephemeral", "hello"]),
            RunRequest::Ephemeral(print::PrintRequest {
                prompt: "hello".to_string(),
                target: new_in(None, "/here"),
                permissions: print::Permissions::Fail,
                timeout: None,
            })
        );
    }

    #[test]
    fn an_ephemeral_run_refuses_what_needs_a_reachable_daemon() {
        for flags in [vec!["--detach"], vec!["--session", "s"]] {
            let argv = ["uniji", "run", "--ephemeral"]
                .into_iter()
                .chain(flags.iter().copied())
                .chain(["hi"]);
            let error = Cli::try_parse_argv(argv)
                .err()
                .unwrap_or_else(|| panic!("{flags:?} beside --ephemeral is refused"));
            assert_eq!(error.kind(), clap::error::ErrorKind::ArgumentConflict);
        }
        let error = run_args(&["--ephemeral", "--on-permission", "wait", "hi"])
            .resolve(|| unreachable!(), || Ok(PathBuf::from("/here")))
            .expect_err("waiting on a permission is refused");
        assert_eq!(exit::exit_kind(&error), exit::ExitKind::Usage);
    }

    #[test]
    fn the_ephemeral_flag_is_marked_experimental_in_help() {
        let help = Cli::try_parse_argv(["uniji", "run", "--help"])
            .err()
            .expect("help exits through clap")
            .to_string();
        assert!(help.contains("--ephemeral"), "{help}");
        assert!(help.contains("(experimental) Start no daemon"), "{help}");
    }

    /// A detached run answers nothing, so the posture would be silently dropped.
    #[test]
    fn allowing_everything_beside_detach_is_refused() {
        assert!(
            Cli::try_parse_argv(["uniji", "run", "--detach", "--dangerously-allow-all", "hi"])
                .is_err()
        );
    }

    #[test]
    fn an_unattended_run_asks_for_an_unattended_session_waiting_or_detached() {
        let unattended = print::Target::New {
            agent: None,
            cwd: PathBuf::from("/here"),
            unattended: true,
        };
        let RunRequest::Wait(waiting) = resolved(&["--unattended", "hello"]) else {
            panic!("waits");
        };
        let RunRequest::Detach(detached) = resolved(&["--unattended", "--detach", "hello"]) else {
            panic!("detaches");
        };
        assert_eq!(waiting.target, unattended);
        assert_eq!(detached.target, unattended);
    }

    /// Neither keeps a session it starts, so the flag would be silently dropped.
    #[test]
    fn unattended_beside_a_continued_or_ephemeral_run_is_refused() {
        for flags in [["--session", "s"], ["--ephemeral", "--json"]] {
            let mut argv = vec!["uniji", "run", "--unattended"];
            argv.extend(flags);
            argv.push("hi");
            assert!(Cli::try_parse_argv(argv).is_err(), "{flags:?}");
        }
    }

    #[test]
    fn run_requires_a_prompt() {
        assert!(Cli::try_parse_argv(["uniji", "run"]).is_err());
    }

    /// A client option before the subcommand is refused, not silently dropped.
    #[test]
    fn a_client_option_before_a_subcommand_is_refused() {
        for flag in [["--server", "work"]] {
            for subcommand in ["daemon", "run"] {
                let attempt =
                    Cli::try_parse_argv(["uniji", flag[0], flag[1], subcommand, "hi"]).err();
                assert!(
                    attempt.is_some(),
                    "`uniji {} {} {subcommand}` must be refused rather than ignoring {}",
                    flag[0],
                    flag[1],
                    flag[0]
                );
            }
        }
    }

    #[test]
    fn uniji_daemon_dispatches_to_the_daemon() {
        assert!(matches!(
            parse(&["daemon"]).command,
            Some(Command::Daemon(_))
        ));
    }

    #[test]
    fn the_clients_take_backend() {
        assert_eq!(
            run_args(&["--server", "work", "hi"])
                .backend
                .backend
                .as_deref(),
            Some("work")
        );
        let cli = Cli::try_parse_argv(["uniji", "--server", "work"]).expect("parses");
        assert_eq!(cli.client.backend.backend.as_deref(), Some("work"));
    }

    /// A flag would land in shell history.
    #[test]
    fn backend_add_takes_no_password_flag() {
        let link = "uniji://server/add?kind=other&address=dash&username=op";
        assert!(Cli::try_parse_argv(["uniji", "server", "add", link, "--password", "pw"]).is_err());
        assert!(Cli::try_parse_argv(["uniji", "server", "add", link, "--password-stdin"]).is_ok());
    }

    #[test]
    fn backend_add_takes_a_link_or_a_kind_and_an_address() {
        for argv in [
            &["uniji", "server", "add", "work"][..],
            &[
                "uniji",
                "server",
                "add",
                "--kind",
                "keyed",
                "--address",
                "laptop",
            ],
            &["uniji", "server", "list", "--json"],
            &["uniji", "server", "remove", "work"],
        ] {
            assert!(Cli::try_parse_argv(argv).is_ok(), "{argv:?}");
        }
        for argv in [
            &["uniji", "server", "add"][..],
            &["uniji", "server", "add", "--kind", "uniji"],
            &[
                "uniji",
                "server",
                "add",
                "work",
                "--kind",
                "uniji",
                "--address",
                "x",
            ],
            &[
                "uniji",
                "server",
                "add",
                "--kind",
                "No pe",
                "--address",
                "x",
            ],
        ] {
            assert!(Cli::try_parse_argv(argv).is_err(), "{argv:?}");
        }
    }

    /// ...and every flag the standalone daemon binary took must stay reachable
    /// on `uniji daemon`.
    #[test]
    fn the_daemon_keeps_every_flag() {
        let args = daemon_args(&["--agent", "claude=claude-acp", "--listen", "8420"]);

        assert_eq!(args.adapters, ["claude=claude-acp"]);
        assert_eq!(args.listen.as_deref(), Some("8420"));
    }

    /// The data directory names the socket, so no command takes one.
    #[test]
    fn no_command_takes_a_socket() {
        for argv in [
            &["uniji", "--socket", "/tmp/u.sock"][..],
            &["uniji", "daemon", "--socket", "/tmp/u.sock"],
            &["uniji", "run", "hi", "--socket", "/tmp/u.sock"],
        ] {
            assert!(Cli::try_parse_argv(argv).is_err(), "{argv:?}");
        }
    }

    #[test]
    fn every_command_takes_config_repeatedly() {
        for argv in [
            &["uniji", "--config", "listener.address=1", "daemon"][..],
            &["uniji", "daemon", "--config", "listener.address=1"],
            &["uniji", "--config", "listener.address=1"],
            &["uniji", "run", "hi", "--config", "listener.address=1"],
            &["uniji", "config", "list", "--config", "listener.address=1"],
            &["uniji", "config", "check", "--config", "listener.address=1"],
            &["uniji", "agent", "list", "--config", "listener.address=1"],
            &["uniji", "device", "list", "--config", "listener.address=1"],
        ] {
            let cli = Cli::try_parse_argv(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            assert_eq!(cli.settings.len(), 1, "{argv:?}");
        }
        let cli = parse(&[
            "--config",
            "listener.address=1",
            "daemon",
            "--config",
            "files.roots=[\"/srv\"]",
        ]);
        let keys: Vec<_> = cli.settings.iter().map(|s| s.key.to_string()).collect();
        assert_eq!(keys, ["listener.address", "files.roots"]);
    }

    #[test]
    fn an_unknown_config_key_is_refused_before_anything_runs() {
        let error = Cli::try_parse_argv(["uniji", "--config", "listener.port=1", "daemon"])
            .err()
            .expect("refused");
        assert!(error.to_string().contains("listener.port"), "{error}");
        assert!(Cli::try_parse_argv(["uniji", "--config", "listener.address"]).is_err());
    }

    #[test]
    fn listen_is_the_flag_layer_over_config() {
        let settings = daemon_args(&["--listen", "9000"])
            .settings()
            .expect("reads");
        let command_line =
            [uniji_config::layers::Setting::parse("listener.address=8420").expect("a key")];
        let layered = uniji_config::layers::Layered::resolve(
            "",
            std::path::Path::new("/tmp/config.toml"),
            uniji_config::layers::Layers {
                command_line: &command_line,
                flags: &settings,
                ..Default::default()
            },
        )
        .expect("resolves");
        assert_eq!(
            listen_addr(&layered.config).expect("reads"),
            Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 9000)))
        );
        let changed = layered.changed();
        assert_eq!(changed[0].origin, uniji_config::layers::Origin::Flag);
    }

    /// Either side of the subcommand, since every command acts on one instance.
    #[test]
    fn every_command_takes_the_instance_flags() {
        for argv in [
            &["uniji", "--instance", "x", "daemon"][..],
            &["uniji", "daemon", "--instance", "x"],
            &["uniji", "--instance", "x"],
            &["uniji", "run", "hi", "--instance", "x"],
            &["uniji", "agent-host", "list", "--instance", "x"],
            &["uniji", "session", "list", "--instance", "x"],
            &["uniji", "pair", "ws://h:1", "--instance", "x"],
            &["uniji", "agent-host", "stop", "--instance", "x"],
        ] {
            let cli = Cli::try_parse_argv(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            assert_eq!(cli.instance.instance.as_deref(), Some("x"), "{argv:?}");
        }
        let cli = parse(&["daemon", "--data-dir", "/d", "--instance", "x"]);
        assert_eq!(
            cli.instance.resolve().expect("resolves").data_dir(),
            std::path::Path::new("/d"),
            "a data directory wins over a name"
        );
    }
}
