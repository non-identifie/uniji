//! `uniji hook`, which an agent's own hook runs on each event it carries, and `uniji hooks`, which
//! puts it there.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::Deserialize as _;
use tokio::net::UnixStream;
use uniji_client::UnixLink;
use uniji_config::{
    Handler, Hook, HookInput, HookKind, Instance, OnFailure, ToolHookInput, UserConfig,
    UserConfigError,
};
use uniji_daemon::shim::{Agent, Machine, Written};
use uniji_protocol::daemon::{
    DaemonRequest, HookAnswer, HookDecision, Profile, RunHooksCapability, RunHooksRequest,
    RunHooksResponse, initialize_as, key,
};
use uniji_protocol::envelope::{Envelope, ResponsePayload};

/// How long a daemon has to accept the shim before the hooks run without it.
const GREETED_WITHIN: Duration = Duration::from_secs(2);

/// What the daemon has on top of the hooks' own timeouts to answer with what they said.
const GRACE: Duration = Duration::from_secs(5);

/// The arguments an agent's hook passes.
#[derive(Debug, clap::Args)]
pub(crate) struct HookArgs {
    /// The agent's own name for the event.
    event: String,
    /// The agent whose payload is on standard input.
    #[arg(long, value_parser = agent)]
    agent: Agent,
}

#[derive(Debug, clap::Subcommand)]
pub(crate) enum HooksAction {
    /// (experimental) Add Uniji's hook to agents' own configuration, so `[[hooks]]` on tool
    /// calls, prompts and session starts run in their sessions, inside Uniji or not. With no
    /// daemon running, only `command` hooks run. Hermes raises no start on a resume outside Uniji.
    Install(AgentsArg),
    /// (experimental) Take Uniji's hook out of agents' own configuration.
    Uninstall(AgentsArg),
}

#[derive(Debug, clap::Args)]
pub(crate) struct AgentsArg {
    /// Agents by name or registry id: `claude`, `codex`, `opencode`, `hermes`. Without one, every agent configured here.
    #[arg(value_name = "AGENT", value_parser = agent)]
    agents: Vec<Agent>,
}

fn agent(name: &str) -> Result<Agent, String> {
    Agent::named(name).ok_or_else(|| {
        let known = Agent::ALL.map(Agent::name).join(", ");
        format!("Uniji has no hook for it yet; it has one for {known}")
    })
}

/// `uniji hooks`.
///
/// # Errors
///
/// When an agent's configuration cannot be read or written, or `out` cannot be written.
pub(crate) fn run(action: HooksAction, out: &mut impl Write) -> Result<()> {
    let (agents, install) = match action {
        HooksAction::Install(arg) => (arg.agents, true),
        HooksAction::Uninstall(arg) => (arg.agents, false),
    };
    let agents = if agents.is_empty() {
        configured()?
    } else {
        agents
    };
    let mut failed = Vec::new();
    for agent in agents {
        let done = on_this_machine(|machine| {
            if install {
                agent.install(machine)
            } else {
                agent.uninstall(machine)
            }
        });
        match done {
            Ok(written) => report(agent, &written, install, out)?,
            Err(error) => failed.push(format!("{}: {error:#}", agent.name())),
        }
    }
    if !failed.is_empty() {
        bail!("{}", failed.join("\n"));
    }
    Ok(())
}

fn configured() -> Result<Vec<Agent>> {
    let found = on_this_machine(|machine| {
        let found = Agent::ALL.into_iter();
        Ok::<_, std::convert::Infallible>(
            found
                .filter(|agent| agent.is_configured(machine))
                .collect::<Vec<_>>(),
        )
    })?;
    if found.is_empty() {
        let known = Agent::ALL.map(Agent::name).join(", ");
        bail!("no agent Uniji has a hook for is configured on this machine; name one of {known}");
    }
    Ok(found)
}

/// Installs the hook of the agent `id` names; `None` when Uniji has none for it.
///
/// # Errors
///
/// When the agent's configuration cannot be read or written.
pub(crate) fn install_for(id: &str) -> Result<Option<(Agent, Vec<Written>)>> {
    Agent::named(id)
        .map(|agent| {
            on_this_machine(|machine| agent.install(machine)).map(|written| (agent, written))
        })
        .transpose()
}

/// Says what an install or an uninstall did, file by file.
///
/// # Errors
///
/// When `out` cannot be written.
pub(crate) fn report(
    agent: Agent,
    written: &[Written],
    installed: bool,
    out: &mut impl Write,
) -> Result<()> {
    for file in written {
        let (agent, path) = (agent.name(), file.path.display());
        if let Some(why) = &file.left {
            writeln!(out, "{agent}: {path} may still hold {}: {why}", file.entry)?;
            continue;
        }
        match (installed, file.changed) {
            (true, true) => writeln!(out, "{agent}: wrote {path}: {}", file.entry)?,
            (true, false) => writeln!(out, "{agent}: {path} already has {}", file.entry)?,
            (false, true) => writeln!(out, "{agent}: took Uniji's hook out of {path}")?,
            (false, false) => writeln!(out, "{agent}: {path} has no hook of Uniji's")?,
        }
    }
    Ok(())
}

fn on_this_machine<T, E: std::error::Error + Send + Sync + 'static>(
    act: impl FnOnce(&Machine<'_>) -> Result<T, E>,
) -> Result<T> {
    let home = std::env::home_dir()
        .filter(|home| !home.as_os_str().is_empty())
        .context("this platform has no home directory; set HOME")?;
    let uniji = installed_program()?;
    let unread = std::cell::RefCell::new(None);
    let declared = |agent: Agent| match UserConfig::load() {
        Ok(config) => declared(config, agent),
        Err(error) => {
            unread.replace(Some(error));
            None
        }
    };
    let done = act(&Machine {
        home: &home,
        var: &|name| std::env::var(name).ok(),
        uniji: &uniji,
        declared: &declared,
    });
    done.map_err(|error| match unread.take() {
        Some(unread) => unread.into(),
        None => error.into(),
    })
}

fn declared(config: UserConfig, agent: Agent) -> Option<String> {
    let agents = config.adapters;
    let (_, entry) = agents
        .into_iter()
        .find(|(id, entry)| Agent::of_adapter(id, Some(&entry.command)) == Some(agent))?;
    Some(entry.command)
}

/// This program by the path a person's `PATH` finds it at, which an upgrade keeps, where the
/// build's own path may name the version.
fn installed_program() -> Result<PathBuf> {
    let running = std::env::current_exe().context("locating the uniji binary")?;
    let same =
        |found: &PathBuf| std::fs::canonicalize(found).ok() == std::fs::canonicalize(&running).ok();
    let typed = std::env::args_os()
        .next()
        .and_then(|name| name.into_string().ok())
        .filter(|name| name.starts_with('/') || !name.contains('/'))
        .and_then(|name| uniji_daemon::preflight::resolve_program(&name))
        .filter(|found| found.is_absolute())
        .filter(same);
    Ok(typed.unwrap_or(running))
}

/// `uniji hook`: has the hooks of one event run, and prints their answer as the agent reads it.
///
/// A failure of the shim's own is an error, never a refusal: the entry that runs it turns
/// every exit but 0 into one the agent goes on after.
///
/// # Errors
///
/// When standard input is not a payload of the agent's.
pub(crate) async fn relay(args: HookArgs, socket: &Path) -> Result<()> {
    let mut payload = Vec::new();
    std::io::Read::read_to_end(&mut std::io::stdin().lock(), &mut payload)
        .context("reading the payload from standard input")?;
    let payload: serde_json::Value =
        serde_json::from_str(&paired(&String::from_utf8_lossy(&payload)))
            .context("the payload is not JSON")?;
    let input = args.agent.read(&args.event, &payload)?;
    let var = |name: &str| std::env::var(name).ok();
    let agent = args.agent;
    if agent.is_agents_own(&args.event, &payload, adapters_agent(), &var) {
        return Ok(());
    }
    let caller = Caller {
        longest: agent.answers_within(&std::env::home_dir().unwrap_or_default(), &var),
        adapter: adapter().filter(|_| agent.may_be_hosted(&payload)),
    };
    let is_call = matches!(input, HookInput::Tool(_));

    let mut ended = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let (ran, notes) = tokio::select! {
        ran = raise(input, &caller, socket) => ran,
        // Leaving by the signal itself would strand a hook this process runs.
        _ = ended.recv() => bail!("the agent ended the hook"),
    };
    for note in &notes {
        eprintln!("{}: {}", note.told, note.detail);
    }
    if is_call
        && !agent.takes_context_on_a_call()
        && ran.decision != Some(HookDecision::Deny)
        && let Some(context) = &ran.additional_context
    {
        eprintln!(
            "{} takes no text on a call, so its model is not told: {context}",
            agent.name()
        );
    }
    let notes: Vec<String> = notes.into_iter().map(|note| note.told).collect();
    if let Some(answer) = agent.answer(&args.event, &payload, ran, &notes) {
        crate::exit::printed(|out| Ok(writeln!(out, "{answer}")?))?;
    }
    Ok(())
}

/// `json` with each unpaired surrogate escape replaced: half an emoji, where an agent cut a
/// text, which `serde_json` refuses the whole payload for.
fn paired(json: &str) -> String {
    let escaped = |at: usize| {
        let digits = json.get(at..)?.strip_prefix("\\u")?.get(..4)?;
        u16::from_str_radix(digits, 16).ok()
    };
    let mut out = String::with_capacity(json.len());
    let mut at = 0;
    while let Some(next) = json[at..].find('\\').map(|found| at + found) {
        out.push_str(&json[at..next]);
        let length = match (escaped(next), escaped(next + 6)) {
            (Some(0xD800..=0xDBFF), Some(0xDC00..=0xDFFF)) => 12,
            (Some(0xD800..=0xDFFF), _) => {
                out.push('\u{FFFD}');
                at = next + 6;
                continue;
            }
            (Some(_), _) => 6,
            (None, _) => 1 + json[next + 1..].chars().next().map_or(0, char::len_utf8),
        };
        out.push_str(&json[next..next + length]);
        at = next + length;
    }
    out.push_str(&json[at..]);
    out
}

/// Something that went wrong along the way.
struct Note {
    /// What the agent's model is told.
    told: String,
    /// The cause, for standard error alone: a crash's output or a line of the file may hold a
    /// secret, and what the model is told leaves the machine.
    detail: String,
}

/// What an event's agent makes of the wait and of the daemon it may be hosted by.
struct Caller {
    /// Under what the agent's entry gives the shim, so it always answers first.
    longest: Duration,
    /// The adapter a daemon started the agent under, where the event may be of its session.
    adapter: Option<String>,
}

/// Has the daemon run the event's hooks, or runs them here when it never took the request.
async fn raise(input: HookInput, caller: &Caller, socket: &Path) -> (HookAnswer, Vec<Note>) {
    let declared = UserConfig::load().map(|config| {
        let instance = Instance::at(socket.parent().unwrap_or(socket));
        let plugins = crate::config::agent_plugins(&config, &instance);
        (config.hooks, plugins)
    });
    let cwd = own_directory();
    let ran = match ask(socket, &input, caller).await {
        Asked::Answered(ran) => ran,
        Asked::Untaken if may_be_hosted(&input, caller, socket) => {
            eprintln!(
                "Uniji ran no hook {}: the daemon of the session it may be in is away, and runs \
                 them itself",
                moment(&input)
            );
            return (HookAnswer::default(), Vec::new());
        }
        Asked::Untaken => match declared {
            Ok((hooks, plugins)) => {
                say_skipped(&hooks, &input);
                let plugins = plugins.read();
                for problem in &plugins.problems {
                    eprintln!("agent plugin {}: {}", problem.of, problem.detail);
                }
                let from = uniji_daemon::hooks::Caller {
                    cwd: cwd.as_deref(),
                    until: Some(tokio::time::Instant::now() + caller.longest),
                };
                let run =
                    uniji_daemon::hooks::run_alone(&hooks, &plugins, input.clone(), from, None);
                let Ok(ran) = tokio::time::timeout(caller.longest, run).await else {
                    let why = format!("they took over {}s", caller.longest.as_secs());
                    return unanswered(&hooks, &input, &why);
                };
                ran
            }
            Err(error) => return unguarded(&error, &input, "Uniji ran none of its hooks", None),
        },
        Asked::Lost(why) => {
            return match declared {
                Ok((hooks, _)) => unanswered(&hooks, &input, &why),
                Err(error) => unguarded(&error, &input, "Uniji's hooks gave no answer", Some(&why)),
            };
        }
    };
    let notes = failures(&ran, moment(&input));
    (ran.answer, notes)
}

/// Where the agent runs, which is where it runs its hook.
fn own_directory() -> Option<String> {
    std::env::current_dir()
        .ok()?
        .into_os_string()
        .into_string()
        .ok()
}

/// The agent whose adapter this runs under, as `config.toml` declares it.
fn adapters_agent() -> Option<Agent> {
    let id = adapter()?;
    let declared = UserConfig::load().ok();
    let declared = declared.as_ref().and_then(|file| file.adapters.get(&id));
    Agent::of_adapter(&id, declared.map(|entry| entry.command.as_str()))
}

/// The adapter this runs under, in an agent a daemon started.
fn adapter() -> Option<String> {
    std::env::var(crate::session::caller::ADAPTER).ok()
}

/// Whether the event may be one a daemon raises itself, though it did not answer: an agent it
/// started has its socket, and outlives it. A socket whose directory is gone too is no daemon's.
fn may_be_hosted(input: &HookInput, caller: &Caller, socket: &Path) -> bool {
    !matches!(input, HookInput::Tool(_))
        && caller.adapter.is_some()
        && std::env::var_os(crate::daemon_link::SOCKET_ENV).is_some_and(|set| set == socket)
        && socket.parent().is_some_and(Path::is_dir)
}

/// Names the hooks passed over. A guard's event has none: there they are among the failures.
fn say_skipped(hooks: &[Hook], input: &HookInput) {
    if input.event().kind() == HookKind::Guard {
        return;
    }
    for hook in hooks.iter().filter(|hook| input.reaches(hook)) {
        match hook.handler() {
            None | Some(Handler::Command(_)) => {}
            Some(handler) => eprintln!(
                "the hook `{}` was skipped: only a running daemon runs it",
                handler.spelling()
            ),
        }
    }
}

/// When the event was, as the agent's model is told.
fn moment(input: &HookInput) -> &'static str {
    match input {
        HookInput::Prompt(_) => "on this prompt",
        HookInput::Start(_) => "when this session started",
        _ => "on this call",
    }
}

/// How long the daemon is waited for: what it says its hooks may take, the file it read them
/// from perhaps edited since.
fn answered_within(served: RunHooksCapability, longest: Duration) -> Duration {
    Duration::from_secs(served.timeout)
        .saturating_add(GRACE)
        .min(longest)
}

enum Asked {
    Answered(RunHooksResponse),
    /// No daemon ran a hook, so running them here fires each once.
    Untaken,
    /// The daemon took the request and may have run some, so none runs again.
    Lost(String),
}

async fn ask(socket: &Path, input: &HookInput, caller: &Caller) -> Asked {
    let Ok(input) = input.to_object() else {
        return Asked::Untaken;
    };
    let client = crate::client_implementation();
    let greeting = async {
        let stream = UnixStream::connect(socket).await?;
        // A client's connection would link every relayed server, for each hook an agent runs.
        let initialize = initialize_as(client, Profile::Trusted);
        uniji_client::handshake_with(UnixLink::new(stream), initialize).await
    };
    let Ok(Ok(mut daemon)) = tokio::time::timeout(GREETED_WITHIN, greeting).await else {
        return Asked::Untaken;
    };
    let meta = daemon.initialized.capabilities.meta.as_ref();
    let served = meta
        .and_then(|meta| meta.get(key::RUN_HOOKS))
        .and_then(|served| RunHooksCapability::deserialize(served).ok());
    let Some(within) = served.map(|served| answered_within(served, caller.longest)) else {
        return Asked::Untaken;
    };
    let request = DaemonRequest::RunHooks(RunHooksRequest {
        input,
        adapter: caller.adapter.clone(),
        cwd: own_directory(),
        timeout: Some(within.as_secs()),
    });
    let answer = async {
        let (asked, _) = daemon
            .writer
            .send_method(request.method(), request.params())
            .await?;
        while let Some(line) = daemon.lines.next_line().await? {
            if let Ok(Envelope::Response { id, payload }) = serde_json::from_slice(line.as_ref())
                && id == Some(asked.clone())
            {
                return Ok(payload);
            }
        }
        bail!("the Uniji daemon closed the connection")
    };
    match tokio::time::timeout(within, answer).await {
        Ok(Ok(ResponsePayload::Result(ran))) => match serde_json::from_value(ran) {
            Ok(ran) => Asked::Answered(ran),
            Err(error) => Asked::Lost(format!("the Uniji daemon's answer is unreadable: {error}")),
        },
        // It refuses before it runs anything.
        Ok(Ok(_)) => Asked::Untaken,
        Ok(Err(error)) => Asked::Lost(format!("{error:#}")),
        Err(_) => Asked::Lost(format!(
            "the Uniji daemon gave no answer in {}s",
            within.as_secs()
        )),
    }
}

/// Reads a lost answer as a failure of the hooks the event reaches: a refusal only where one
/// says `on-failure = "deny"` and there is something to refuse.
fn unanswered(hooks: &[Hook], input: &HookInput, why: &str) -> (HookAnswer, Vec<Note>) {
    let refusable = !matches!(input, HookInput::Start(_));
    let closed = hooks
        .iter()
        .find(|hook| refusable && hook.failure() == OnFailure::Deny && input.reaches(hook));
    match closed {
        Some(hook) => {
            let hook = hook.handler().map_or("", Handler::spelling);
            let answer = HookAnswer {
                decision: Some(HookDecision::Deny),
                reason: Some(format!("the hook `{hook}` gave no answer: {why}")),
                ..HookAnswer::default()
            };
            (answer, Vec::new())
        }
        None => (
            HookAnswer::default(),
            vec![Note {
                told: format!("Uniji's hooks gave no answer {}", moment(input)),
                detail: why.to_string(),
            }],
        ),
    }
}

/// The answer when no hook had a say and the file that declares them does not read: a tool call is
/// refused, since a hook on it may say `on-failure = "deny"`.
fn unguarded(
    error: &UserConfigError,
    input: &HookInput,
    happened: &str,
    why: Option<&str>,
) -> (HookAnswer, Vec<Note>) {
    let told = format!(
        "{happened} {}, and their configuration does not read: {}",
        moment(input),
        unread(error)
    );
    let detail = why.map_or_else(|| error.to_string(), |why| format!("{why}; {error}"));
    let is_guarded =
        matches!(input, HookInput::Tool(call) if matches!(**call, ToolHookInput::PreToolUse(_)));
    if !is_guarded {
        return (HookAnswer::default(), vec![Note { told, detail }]);
    }
    eprintln!("{told}: {detail}");
    let answer = HookAnswer {
        decision: Some(HookDecision::Deny),
        reason: Some(format!(
            "{told}. The call is refused, since a hook set to `on-failure = \"deny\"` may be declared there"
        )),
        ..HookAnswer::default()
    };
    (answer, Vec::new())
}

/// Where the configuration fails, with none of what it says: an error quotes the value it refuses.
fn unread(error: &UserConfigError) -> String {
    let file = uniji_config::config_path().map_or_else(
        || "config.toml".to_string(),
        |path| path.display().to_string(),
    );
    let at = match error {
        UserConfigError::Malformed { detail, .. } => detail
            .lines()
            .next()
            .filter(|line| line.starts_with("TOML parse error at line ")),
        _ => None,
    };
    let at = at.map_or_else(String::new, |at| format!(" ({at})"));
    format!("{file}{at}. `uniji config check` says what is wrong")
}

/// The failures the agent is told of, less the one a refusal already names.
fn failures(ran: &RunHooksResponse, moment: &str) -> Vec<Note> {
    let refusal = ran.answer.reason.as_deref().unwrap_or_default();
    ran.failures
        .iter()
        .filter(|failure| refusal != format!("the hook `{}` {}", failure.hook, failure.detail))
        .map(|failure| Note {
            told: format!(
                "the hook `{}` failed, so it had no say {moment}",
                failure.hook
            ),
            detail: failure.detail.clone(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_wait_covers_the_daemons_hooks_and_stays_under_the_agents() {
        let within = |agent: Agent, timeout| {
            answered_within(
                RunHooksCapability { timeout },
                agent.answers_within(Path::new("/nowhere"), &|_| None),
            )
            .as_secs()
        };
        for agent in Agent::ALL {
            assert_eq!(within(agent, 10), 15);
        }
        assert_eq!(within(Agent::Claude, 9000), 3500);
        assert_eq!(within(Agent::Codex, u64::MAX), 3500);
        assert_eq!(within(Agent::Hermes, 9000), 25);
    }

    #[test]
    fn an_unpaired_surrogate_costs_its_character_and_nothing_else() {
        for (given, read) in [
            (r#""a\ud83d b""#, "a\u{FFFD} b"),
            (r#""\ude00""#, "\u{FFFD}"),
            (r#""\ud83d\ud83d\ude00""#, "\u{FFFD}\u{1F600}"),
            (r#""\\ud83d \u00e9 \n""#, "\\ud83d \u{e9} \n"),
        ] {
            let said: String = serde_json::from_str(&paired(given)).expect(given);
            assert_eq!(said, read, "{given}");
        }
        assert_eq!(paired("\\"), "\\");
    }

    #[test]
    fn a_failure_is_told_unless_the_refusal_is_that_failure() {
        let ran = |answer| {
            serde_json::from_value(serde_json::json!({
                "answer": answer,
                "failures": [{"hook": "gate", "detail": "crashed: exited with 1: no"}],
            }))
            .expect("decodes")
        };
        let notes = failures(&ran(serde_json::json!({})), "on this call");
        assert_eq!(notes.len(), 1);
        assert_eq!(
            notes[0].told,
            "the hook `gate` failed, so it had no say on this call"
        );
        assert_eq!(notes[0].detail, "crashed: exited with 1: no");
        let refused = serde_json::json!({
            "decision": "deny", "reason": "the hook `gate` crashed: exited with 1: no",
        });
        assert!(failures(&ran(refused), "on this call").is_empty());
    }
}
