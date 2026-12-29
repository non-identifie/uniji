//! uniji-translator — the translators, shipped apart from `uniji`: each serves the Uniji
//! protocol from another daemon's sessions. `uniji translator run <kind>` and the terminal
//! client and the daemon start it; it links every translator crate.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Args, Parser, Subcommand};
use uniji_cli::exit;
use uniji_server::pipe::OpenError;

#[derive(Parser)]
#[command(
    name = "uniji-translator",
    version,
    about = "Serve the Uniji protocol from another daemon: Paseo, Hermes, hydra-acp, OpenCode or Orca"
)]
struct Cli {
    /// The instance's data directory, where a translator keeps its listener token.
    #[arg(long, value_name = "DIR")]
    data_dir: Option<PathBuf>,

    /// Seconds to wait for the backend to answer when serving stdin and stdout. The default
    /// falls inside a client's handshake deadline, so the client reads why the open failed.
    #[arg(long, value_name = "SECS", default_value_t = TRANSLATOR_OPEN_TIMEOUT.as_secs())]
    open_within: u64,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a translator in the foreground.
    #[command(subcommand, name = "run")]
    Translator(Translator),
    /// Read a Paseo or Orca pairing link on stdin and print the address it names, which
    /// `uniji server add` declares.
    PairingAddress,
    /// Run as a hydra-acp extension handing hydra's agents a relaying daemon's session tools;
    /// reads `HYDRA_ACP_WS_URL` and `HYDRA_ACP_TOKEN`, set by hydra, and `UNIJI_RELAY_TOKEN`.
    HydraExtension {
        /// The daemon's session tools endpoint, `http://127.0.0.1:PORT/mcp/session`.
        #[arg(long, value_name = "URL")]
        tools: String,
    },
}

#[derive(Subcommand)]
enum Translator {
    /// Serve the Uniji protocol from a Paseo daemon's agents; reads `PASEO_PASSWORD`.
    Paseo(PaseoArgs),
    /// Serve the Uniji protocol from a Hermes dashboard's sessions; reads
    /// `HERMES_DASHBOARD_BASIC_AUTH_USERNAME` and `_PASSWORD`.
    Hermes(HermesArgs),
    /// Serve the Uniji protocol from a hydra-acp daemon's sessions to one client on stdin
    /// and stdout; reads `HYDRA_ACP_TOKEN`.
    HydraAcp {
        /// The hydra-acp daemon's address.
        #[arg(long, value_name = "URL", default_value = "ws://127.0.0.1:55514")]
        hydra: String,
    },
    /// Serve the Uniji protocol from an `OpenCode` server's sessions to one client on stdin
    /// and stdout; reads `OPENCODE_TOKEN`.
    #[command(name = "opencode")]
    OpenCode {
        /// The `OpenCode` server's address.
        #[arg(long, value_name = "URL", default_value = "http://127.0.0.1:4096")]
        opencode: String,
    },
    /// Serve the Uniji protocol from an Orca host's chats to one client on stdin and stdout;
    /// reads the `orca://pair` link in `ORCA_PAIRING_LINK`, which names the host.
    Orca,
}

#[derive(Args)]
struct PaseoArgs {
    /// Serve the Uniji protocol over WebSocket here, a bare port binding loopback.
    /// Without it, serve one client on stdin and stdout.
    #[arg(long, value_name = "ADDR")]
    listen: Option<String>,

    /// The Paseo daemon's address: `host:port`, or a `ws://` or `wss://` URL.
    #[arg(long, value_name = "ADDR", default_value = "ws://127.0.0.1:6767/ws")]
    paseo: String,

    /// The id presented to Paseo when serving stdin and stdout, which resumes
    /// one session per id; a pairing link in `PASEO_PAIRING_LINK` dials its relay.
    #[arg(long, value_name = "ID", default_value = "uniji-cli")]
    client_id: String,

    /// Number the client id when another translator here already presents it, as the
    /// daemon runs one per client.
    #[arg(long)]
    side_by_side: bool,

    /// Read the Paseo password from this file instead of `PASEO_PASSWORD`.
    #[arg(long, value_name = "PATH")]
    password_file: Option<PathBuf>,
}

impl PaseoArgs {
    fn password(&self) -> Result<Option<String>> {
        let Some(path) = &self.password_file else {
            return Ok(std::env::var("PASEO_PASSWORD").ok());
        };
        let password = std::fs::read_to_string(path).with_context(|| {
            format!(
                "reading the Paseo password from {} — write the Paseo daemon's password \
                 there, mode 0600",
                path.display()
            )
        })?;
        Ok(Some(password.trim().to_string()))
    }
}

#[derive(Args)]
struct HermesArgs {
    /// Serve the Uniji protocol over WebSocket here, a bare port binding loopback.
    /// Without it, serve one client on stdin and stdout.
    #[arg(long, value_name = "ADDR")]
    listen: Option<String>,

    /// The Hermes dashboard's address.
    #[arg(long, value_name = "URL", default_value = "http://127.0.0.1:9119")]
    hermes: String,

    /// The dashboard login, instead of `HERMES_DASHBOARD_BASIC_AUTH_USERNAME`.
    #[arg(long, value_name = "NAME")]
    username: Option<String>,

    /// Read the dashboard password from this file instead of
    /// `HERMES_DASHBOARD_BASIC_AUTH_PASSWORD`.
    #[arg(long, value_name = "PATH")]
    password_file: Option<PathBuf>,
}

impl HermesArgs {
    fn login(
        &self,
        username_env: Option<String>,
        password_env: Option<String>,
    ) -> Result<uniji_hermes::Login> {
        let username = self.username.clone().or(username_env).context(
            "no dashboard username: pass --username or set HERMES_DASHBOARD_BASIC_AUTH_USERNAME",
        )?;
        let password = match &self.password_file {
            Some(path) => std::fs::read_to_string(path)
                .with_context(|| format!("reading the dashboard password from {}", path.display()))?
                .trim()
                .to_string(),
            None => password_env.context(
                "no dashboard password: pass --password-file or set \
                 HERMES_DASHBOARD_BASIC_AUTH_PASSWORD",
            )?,
        };
        Ok(uniji_hermes::Login {
            url: uniji_hermes::login::dashboard_url(&self.hermes),
            username,
            password,
        })
    }
}

async fn run_paseo(
    args: PaseoArgs,
    instance: &uniji_config::Instance,
    within: Duration,
) -> Result<()> {
    log_to_stderr();
    let password = args.password()?;
    let kept = instance.translator_dir("paseo");
    let Some(listen) = &args.listen else {
        let held = args
            .side_by_side
            .then(|| uniji_paseo::HeldClientId::first_free(&kept, &args.client_id))
            .transpose()
            .context("holding a Paseo client id")?;
        let client_id = held
            .as_ref()
            .map_or(args.client_id, |held| held.id().to_owned());
        let endpoint = uniji_paseo::Endpoint::declared(
            &args.paseo,
            password,
            std::env::var("PASEO_PAIRING_LINK").ok(),
            client_id,
        )?;
        let pipe = open_within(
            within,
            "Paseo",
            Box::pin(uniji_paseo::open_pipe_keeping(endpoint, kept)),
        )
        .await?;
        return uniji_server::pipe::relay_lines(pipe, stdin_reader()?, tokio::io::stdout()).await;
    };
    let token = uniji_server::listener_token::ListenerToken::ensure(
        &uniji_cli::listener_token_path(&kept)?,
    )?;
    uniji_paseo::run(uniji_paseo::Config {
        listen: uniji_cli::parse_listen_addr(listen)?,
        paseo: args.paseo,
        password,
        kept,
        token,
    })
    .await
}

/// Stdin as a pipe the runtime can stop reading: `tokio::io::stdin` reads on a blocking
/// thread that shutdown waits on, so a translator whose backend went would never exit.
/// <https://docs.rs/tokio/latest/tokio/io/fn.stdin.html>
fn stdin_reader() -> Result<Box<dyn tokio::io::AsyncRead + Unpin + Send>> {
    use std::os::fd::AsFd as _;
    let fd = std::io::stdin().as_fd().try_clone_to_owned()?;
    Ok(match tokio::net::unix::pipe::Receiver::from_owned_fd(fd) {
        Ok(pipe) => Box::new(pipe),
        Err(_) => Box::new(tokio::io::stdin()),
    })
}

/// Short of the client's own handshake deadline, so the client reads why the open
/// failed rather than its own timeout.
const TRANSLATOR_OPEN_TIMEOUT: Duration = Duration::from_secs(8);

async fn open_within(
    within: Duration,
    backend: &str,
    opening: impl Future<Output = Result<uniji_server::pipe::Pipe, OpenError>>,
) -> Result<uniji_server::pipe::Pipe> {
    tokio::time::timeout(within, opening)
        .await
        .map_err(|_| anyhow::anyhow!("{backend} did not answer within {}s", within.as_secs()))?
        .map_err(classify_open)
}

/// A refusal from either side exits as one, so the client that started this translator stops redialling it.
fn classify_open(error: OpenError) -> anyhow::Error {
    let refused = matches!(error, OpenError::Refused(_) | OpenError::Cleartext(_));
    let error = anyhow::Error::from(error);
    if refused { exit::refused(error) } else { error }
}

async fn run_hermes(
    args: HermesArgs,
    instance: &uniji_config::Instance,
    within: Duration,
) -> Result<()> {
    log_to_stderr();
    let login = args.login(
        std::env::var("HERMES_DASHBOARD_BASIC_AUTH_USERNAME").ok(),
        std::env::var("HERMES_DASHBOARD_BASIC_AUTH_PASSWORD").ok(),
    )?;
    let dir = instance.translator_dir("hermes");
    let Some(listen) = &args.listen else {
        uniji_config::create_private_dir(&dir)
            .with_context(|| format!("creating {}", dir.display()))?;
        let session = uniji_hermes::SharedSession::in_dir(&dir, &login);
        let pipe = open_within(
            within,
            "The Hermes dashboard",
            Box::pin(uniji_hermes::open_pipe_sharing(login, session)),
        )
        .await?;
        return uniji_server::pipe::relay_lines(pipe, stdin_reader()?, tokio::io::stdout()).await;
    };
    uniji_hermes::run(uniji_hermes::Config {
        listen: uniji_cli::parse_listen_addr(listen)?,
        login,
        token: uniji_server::listener_token::ListenerToken::ensure(
            &uniji_cli::listener_token_path(&dir)?,
        )?,
    })
    .await
}

fn log_to_stderr() {
    tracing_subscriber::fmt()
        .with_env_filter(uniji_cli::log_filter())
        .with_writer(std::io::stderr)
        .init();
}

fn token_in(variable: &str) -> Result<String> {
    std::env::var(variable).with_context(|| format!("no token: set {variable}"))
}

async fn run_hydra(address: &str, within: Duration) -> Result<()> {
    log_to_stderr();
    let (url, token) = (
        uniji_hydra_acp::acp_url(address),
        token_in("HYDRA_ACP_TOKEN")?,
    );
    let opening = async {
        uniji_hydra_acp::open_pipe(&url, &token)
            .await
            .map(uniji_hydra_acp::Pipe::into_served)
    };
    let pipe = open_within(within, "hydra-acp", Box::pin(opening)).await?;
    uniji_server::pipe::relay_lines(pipe, stdin_reader()?, tokio::io::stdout()).await
}

async fn run_hydra_extension(tools: String) -> Result<()> {
    log_to_stderr();
    uniji_hydra_acp::extension::run(uniji_hydra_acp::extension::Extension {
        hydra: token_in("HYDRA_ACP_WS_URL")?,
        hydra_token: token_in("HYDRA_ACP_TOKEN")?,
        tools,
        tools_token: token_in("UNIJI_RELAY_TOKEN")?,
    })
    .await
}

async fn run_opencode(address: &str, within: Duration) -> Result<()> {
    log_to_stderr();
    let login = uniji_opencode::Login {
        url: uniji_opencode::server_url(address),
        token: token_in("OPENCODE_TOKEN")?,
    };
    let opening = uniji_opencode::open_pipe(login, None);
    let pipe = open_within(within, "OpenCode", Box::pin(opening)).await?;
    uniji_server::pipe::relay_lines(pipe, stdin_reader()?, tokio::io::stdout()).await
}

async fn run_orca(within: Duration) -> Result<()> {
    log_to_stderr();
    let link = std::env::var("ORCA_PAIRING_LINK")
        .context("no pairing link: set ORCA_PAIRING_LINK to what `orca pair --address` prints")?;
    let opening = async {
        uniji_orca::open_pipe(&link)
            .await
            .map_err(|error| match error {
                OpenError::Refused(reason) => {
                    OpenError::Refused(format!("{reason}: {}", uniji_orca::PAIR_AGAIN))
                }
                other => other,
            })
    };
    let pipe = open_within(within, "Orca", Box::pin(opening)).await?;
    uniji_server::pipe::relay_lines(pipe, stdin_reader()?, tokio::io::stdout()).await
}

#[tokio::main]
async fn main() -> ExitCode {
    exit::report(run(Cli::parse()).await)
}

async fn run(cli: Cli) -> Result<()> {
    let translator = match cli.command {
        Command::Translator(translator) => translator,
        Command::PairingAddress => return print_pairing_address(),
        Command::HydraExtension { tools } => return run_hydra_extension(tools).await,
    };
    let instance = uniji_config::Instance::resolve(None, cli.data_dir.as_deref())?;
    let within = Duration::from_secs(cli.open_within);
    match translator {
        Translator::Paseo(args) => run_paseo(args, &instance, within).await,
        Translator::Hermes(args) => run_hermes(args, &instance, within).await,
        Translator::HydraAcp { hydra } => run_hydra(&hydra, within).await,
        Translator::OpenCode { opencode } => run_opencode(&opencode, within).await,
        Translator::Orca => run_orca(within).await,
    }
}

fn print_pairing_address() -> Result<()> {
    let mut link = String::new();
    std::io::Read::read_to_string(&mut std::io::stdin(), &mut link)
        .context("reading the pairing link on stdin")?;
    println!("{}", pairing_address(&link)?);
    Ok(())
}

fn pairing_address(link: &str) -> Result<String> {
    match uniji_orca::Pairing::parse(link) {
        Err(uniji_orca::PairingError::NotALink) => {}
        read => return Ok(read?.address()),
    }
    let offer = uniji_paseo::relay::Offer::parse(link)?;
    Ok(format!(
        "paseo-relay://{}@{}",
        offer.server_id, offer.endpoint
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(kind: &str, flags: &[&str]) -> Cli {
        let mut argv = vec!["uniji-translator", "run", kind];
        argv.extend_from_slice(flags);
        Cli::try_parse_from(argv).unwrap_or_else(|error| panic!("{error}"))
    }

    fn paseo_args(flags: &[&str]) -> PaseoArgs {
        match parse("paseo", flags).command {
            Command::Translator(Translator::Paseo(args)) => args,
            _ => panic!("`run paseo` must parse as paseo"),
        }
    }

    #[test]
    fn a_translator_gives_up_opening_before_its_client_gives_up_on_it() {
        assert!(TRANSLATOR_OPEN_TIMEOUT < uniji_client::HANDSHAKE_TIMEOUT);
    }

    #[test]
    fn a_translator_waits_as_long_as_its_starter_says() {
        assert_eq!(parse("hydra-acp", &[]).open_within, 8);
        let given = [
            "uniji-translator",
            "--open-within",
            "60",
            "run",
            "hydra-acp",
        ];
        assert_eq!(Cli::try_parse_from(given).unwrap().open_within, 60);
    }

    #[test]
    fn a_translator_serves_stdio_unless_given_listen() {
        assert_eq!(paseo_args(&[]).listen, None);
        assert_eq!(
            paseo_args(&["--listen", "7778"]).listen.as_deref(),
            Some("7778")
        );
        assert_eq!(paseo_args(&["--client-id", "tui"]).client_id, "tui");
        assert_eq!(hermes_args(&[]).listen, None);
        assert_eq!(
            hermes_args(&["--listen", "7780"]).listen.as_deref(),
            Some("7780")
        );
    }

    fn hermes_args(flags: &[&str]) -> HermesArgs {
        match parse("hermes", flags).command {
            Command::Translator(Translator::Hermes(args)) => args,
            _ => panic!("`run hermes` must parse as hermes"),
        }
    }

    #[test]
    fn hermes_without_a_password_names_both_sources() {
        let error = hermes_args(&["--username", "operator"])
            .login(None, None)
            .expect_err("no password");

        let message = format!("{error:#}");
        assert!(message.contains("--password-file"), "{message}");
        assert!(
            message.contains("HERMES_DASHBOARD_BASIC_AUTH_PASSWORD"),
            "{message}"
        );
    }

    #[test]
    fn hermes_without_a_username_names_both_sources() {
        let error = hermes_args(&[])
            .login(None, Some("secret".into()))
            .expect_err("no username");

        let message = format!("{error:#}");
        assert!(message.contains("--username"), "{message}");
        assert!(
            message.contains("HERMES_DASHBOARD_BASIC_AUTH_USERNAME"),
            "{message}"
        );
    }

    #[test]
    fn a_declared_hermes_host_logs_in_at_its_dashboard() {
        let login = hermes_args(&["--hermes", "desk:9119"])
            .login(Some("operator".into()), Some("secret".into()))
            .expect("logs in");
        assert_eq!(login.url, "http://desk:9119");
    }

    #[test]
    fn a_hermes_password_file_wins_over_the_environment_and_is_trimmed() {
        let dir = tempfile::tempdir().expect("a directory");
        let path = dir.path().join("password");
        std::fs::write(&path, "from-file\n").expect("written");
        let args = hermes_args(&["--password-file", path.to_str().expect("utf-8")]);

        let login = args
            .login(Some("operator".into()), Some("from-env".into()))
            .expect("logs in");

        assert_eq!(login.password, "from-file");
        assert_eq!(login.username, "operator");
        assert_eq!(login.url, "http://127.0.0.1:9119");
    }
}
