//! The processes of the installed plugins, kept running. Each connects back to the daemon's own
//! socket and speaks the client protocol, so what is here is their life alone: when one is
//! started, started again, and ended. Nothing confines one.

use std::collections::{BTreeMap, HashMap};
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rustix::process::{Pid, Signal, kill_process_group, test_kill_process_group};
use tokio::sync::mpsc;
use tokio::time::Instant;
use uniji_config::Hook;
use uniji_daemon::agent_plugins::{
    AgentPlugins, Approval, Approvals, Installed, Launch, ListPluginsResponse, PluginProblem,
    PluginState, Program, Standing, TOKEN_ENV,
};
use uniji_daemon::extension::{Peer, SOCKET_ENV};

use crate::restarts::Restarts;

/// How often the folder of plugins is looked at.
pub(crate) const LOOK_EVERY: Duration = Duration::from_secs(5);

/// What a process has between being asked to end and being killed.
const TO_END: Duration = Duration::from_secs(2);

/// How long a leaving daemon waits for the last process, since it may not be allowed to kill one.
const GIVES_UP_AFTER: Duration = Duration::from_secs(5);

/// How often a process group that was asked to end is read, since nothing reports its end.
const GROUP_POLL: Duration = Duration::from_millis(50);

/// The tokens of the processes that run, and the connections that presented each.
#[derive(Default)]
pub struct PluginTokens {
    running: Mutex<HashMap<String, Vec<Peer>>>,
}

impl std::fmt::Debug for PluginTokens {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginTokens").finish_non_exhaustive()
    }
}

impl PluginTokens {
    fn running(&self) -> MutexGuard<'_, HashMap<String, Vec<Peer>>> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Mints a token for one start of a process.
    ///
    /// # Errors
    ///
    /// When the platform has no random source.
    pub fn mint(&self) -> Result<String, String> {
        let token =
            uniji_daemon::session_token::random_hex(32).map_err(|error| error.to_string())?;
        self.running().insert(token.clone(), Vec::new());
        Ok(token)
    }

    /// Whether `token` is that of a process that runs.
    #[must_use]
    pub fn holds(&self, token: &str) -> bool {
        self.running().contains_key(token)
    }

    /// Ties `peer` to the process whose `token` it presented, and closes it if that process
    /// ended meanwhile.
    pub(crate) fn present(&self, token: &str, peer: &Peer) {
        match self.running().get_mut(token) {
            Some(peers) => peers.push(peer.clone()),
            None => peer.close(),
        }
    }

    pub(crate) fn left(&self, connection: uniji_daemon::extension::ConnectionId) {
        for peers in self.running().values_mut() {
            peers.retain(|peer| peer.id() != connection);
        }
    }

    /// Ends `token`, and every connection that presented it.
    pub fn end(&self, token: &str) {
        for peer in self.running().remove(token).into_iter().flatten() {
            peer.close();
        }
    }
}

/// What the rest of the daemon reads of the plugins, as the last look left it.
#[derive(Debug, Default)]
pub(crate) struct Board {
    read: Mutex<Read>,
}

#[derive(Debug, Default)]
struct Read {
    hooks: Vec<InstalledHooks>,
    listing: ListPluginsResponse,
}

/// The hooks of one plugin that may run.
#[derive(Debug, Clone)]
pub(crate) struct InstalledHooks {
    /// What its manifest calls it, as its connection does.
    pub(crate) name: String,
    pub(crate) hooks: Vec<(Hook, Launch)>,
}

impl Board {
    /// What `source` holds before anything of it is started, so the hooks run from the start.
    pub(crate) fn of(source: &AgentPlugins) -> Self {
        let found = source.read();
        let approvals = source.approvals().all().unwrap_or_default();
        let standings = found.installed.iter().map(|plugin| Standing {
            plugin,
            approval: approvals.get(&plugin.directory),
        });
        let standings = standings.map(|standing| (standing, None));
        let board = Self::default();
        board.publish(standings, found.unlisted());
        board
    }

    fn publish<'a>(
        &self,
        plugins: impl Iterator<Item = (Standing<'a>, Option<(PluginState, Option<String>)>)>,
        problems: Vec<PluginProblem>,
    ) {
        let (hooks, plugins) = plugins
            .map(|(standing, state)| {
                let hooks = InstalledHooks {
                    name: standing.plugin.name.clone(),
                    hooks: standing.hooks(),
                };
                (hooks, standing.listing(state))
            })
            .unzip();
        let listing = ListPluginsResponse { plugins, problems };
        *self.read() = Read { hooks, listing };
    }

    fn read(&self) -> MutexGuard<'_, Read> {
        self.read.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Each plugin's hooks, in folder order, one without any included.
    pub(crate) fn hooks(&self) -> Vec<InstalledHooks> {
        self.read().hooks.clone()
    }

    pub(crate) fn listing(&self) -> ListPluginsResponse {
        self.read().listing.clone()
    }
}

/// The file a program is, so one that was replaced is seen.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ProgramFile {
    path: PathBuf,
    device: u64,
    inode: u64,
    size: u64,
    modified: (i64, i64),
}

impl ProgramFile {
    fn of(path: &Path) -> Option<Self> {
        let path = std::fs::canonicalize(path).ok()?;
        let meta = std::fs::metadata(&path).ok()?;
        Some(Self {
            path,
            device: meta.dev(),
            inode: meta.ino(),
            size: meta.size(),
            modified: (meta.mtime(), meta.mtime_nsec()),
        })
    }
}

/// A process that was started.
#[derive(Debug)]
struct Run {
    id: u64,
    group: Pid,
    token: String,
    since: Instant,
    /// Where its program was found, and the file that was.
    found: PathBuf,
    program: Option<ProgramFile>,
}

/// Where the process of one plugin is in its life.
#[derive(Debug)]
enum Phase {
    /// To be started at once.
    Due,
    /// It failed, and is started again at `at`.
    Waiting {
        at: Instant,
        why: String,
    },
    Running(Run),
    /// Its group was asked to end, and is killed at `kill_at`.
    Ending {
        run: Run,
        kill_at: Instant,
        /// Whether its own process is gone, leaving what it started.
        has_exited: bool,
        then: Box<Phase>,
    },
    /// It ended by itself, with success.
    Ended,
    /// It failed too often.
    Failed(String),
    /// Nothing of it may run.
    Held,
}

/// One plugin of the folder.
#[derive(Debug)]
struct Kept {
    /// What was adopted of it: a change is taken once two looks in a row read it.
    plugin: Installed,
    /// The manifest another look must read again before it is adopted.
    changed_to: Option<Vec<u8>>,
    /// The same for the file of its program.
    replaced_by: Option<ProgramFile>,
    approval: Option<Approval>,
    phase: Phase,
    restarts: Restarts,
    /// What it was last said to wait for approval of.
    asked_for: Vec<Program>,
}

/// The process of the [`Run`] numbered `id` exited.
#[derive(Debug)]
struct Exit {
    id: u64,
    how: std::io::Result<ExitStatus>,
}

/// Keeps the processes running. Every method is told what time it is, so the waits are a
/// caller's to pass.
#[derive(Debug)]
pub(crate) struct Supervisor {
    source: AgentPlugins,
    approvals: Approvals,
    /// What was wrong with the approvals at the last look, so it is said once.
    approvals_problem: Option<String>,
    problems: Vec<PluginProblem>,
    socket: PathBuf,
    tokens: Arc<PluginTokens>,
    board: Arc<Board>,
    plugins: BTreeMap<String, Kept>,
    /// The ones whose folder is gone, until their process ends.
    leaving: Vec<Kept>,
    next_id: u64,
    exited: mpsc::UnboundedSender<Exit>,
    exits: mpsc::UnboundedReceiver<Exit>,
}

impl Supervisor {
    pub(crate) fn new(
        source: AgentPlugins,
        socket: PathBuf,
        tokens: Arc<PluginTokens>,
        board: Arc<Board>,
    ) -> Self {
        let (exited, exits) = mpsc::unbounded_channel();
        Self {
            approvals: source.approvals(),
            approvals_problem: None,
            problems: Vec::new(),
            source,
            socket,
            tokens,
            board,
            plugins: BTreeMap::new(),
            leaving: Vec::new(),
            next_id: 0,
            exited,
            exits,
        }
    }

    /// Reads the folder and the approvals as they are, and starts and ends what that changes.
    pub(crate) fn look(&mut self, now: Instant) {
        let found = self.source.read();
        self.problems = found.unlisted();
        let read = self.approvals.all().map_err(|error| error.to_string());
        let problem = read.as_ref().err().cloned();
        if let Some(why) = &problem
            && self.approvals_problem != problem
        {
            tracing::warn!("no plugin's process or own hook runs: {why}");
        }
        self.approvals_problem = problem;
        let mut approvals = read.unwrap_or_default();
        let mut before = std::mem::take(&mut self.plugins);
        for plugin in found.installed {
            let folder = plugin.directory.clone();
            let approval = approvals.remove(&folder);
            let kept = match before.remove(&folder) {
                Some(mut kept) => {
                    kept.look_again(plugin, approval, now, &self.tokens);
                    kept
                }
                None => Kept::new(plugin, approval),
            };
            self.plugins.insert(folder, kept);
        }
        if self.approvals_problem.is_none() {
            self.plugins.values_mut().for_each(Kept::say_what_waits);
        }
        for mut gone in before.into_values() {
            gone.hold(now, &self.tokens);
            self.leaving.push(gone);
        }
        self.tend(now);
    }

    /// Takes in what ended, and starts and kills what is due.
    pub(crate) fn tend(&mut self, now: Instant) {
        while let Ok(exit) = self.exits.try_recv() {
            self.take(exit, now);
        }
        let mut ids = self.next_id;
        for kept in self.plugins.values_mut().chain(&mut self.leaving) {
            kept.tend(now, &self.tokens, |launch| {
                ids += 1;
                start(launch, ids, now, &self.socket, &self.tokens, &self.exited)
            });
        }
        self.next_id = ids;
        self.leaving
            .retain(|kept| !matches!(kept.phase, Phase::Held));
        self.publish();
    }

    fn take(&mut self, exit: Exit, now: Instant) {
        let mut all = self.plugins.values_mut().chain(&mut self.leaving);
        let is_its = |kept: &Kept| match &kept.phase {
            Phase::Running(run) | Phase::Ending { run, .. } => run.id == exit.id,
            _ => false,
        };
        if let Some(kept) = all.find(|kept| is_its(kept)) {
            kept.exited(exit.how, now, &self.tokens);
        }
    }

    /// When [`Self::tend`] next has something to do, if nothing ends before.
    pub(crate) fn due(&self, now: Instant) -> Option<Instant> {
        let all = self.plugins.values().chain(&self.leaving);
        all.filter_map(|kept| match &kept.phase {
            Phase::Waiting { at, .. } => Some(*at),
            Phase::Ending { .. } => Some(now + GROUP_POLL),
            _ => None,
        })
        .min()
    }

    /// Waits until a process ends, or `until`.
    async fn wait(&mut self, until: Instant) {
        let exit = tokio::time::timeout_at(until, self.exits.recv()).await;
        if let Ok(Some(exit)) = exit {
            self.take(exit, Instant::now());
        }
    }

    /// Looks at the folder as time passes, until `stopping` ends, and then ends every process.
    pub(crate) async fn run(mut self, stopping: impl Future<Output = ()>) {
        tokio::pin!(stopping);
        let mut next_look = Instant::now() + LOOK_EVERY;
        loop {
            let now = Instant::now();
            if now >= next_look {
                self.look(now);
                next_look = now + LOOK_EVERY;
            } else {
                self.tend(now);
            }
            let until = self.due(now).map_or(next_look, |due| due.min(next_look));
            tokio::select! {
                () = &mut stopping => break,
                () = self.wait(until) => {}
            }
        }
        self.end_all().await;
    }

    /// Ends every process, and returns once they are gone or cannot be ended.
    pub(crate) async fn end_all(&mut self) {
        let now = Instant::now();
        let gives_up = now + TO_END + GIVES_UP_AFTER;
        for kept in self.plugins.values_mut() {
            kept.hold(now, &self.tokens);
        }
        loop {
            let now = Instant::now();
            self.tend(now);
            let Some(due) = self.due(now) else { return };
            if now >= gives_up {
                tracing::warn!("a plugin's process could not be ended, and is left");
                return;
            }
            self.wait(due).await;
        }
    }

    fn publish(&self) {
        let plugins = self.plugins.values();
        let standings = plugins.map(|kept| (kept.standing(), kept.state()));
        self.board.publish(standings, self.problems.clone());
    }
}

impl Kept {
    fn new(plugin: Installed, approval: Option<Approval>) -> Self {
        let mut kept = Self {
            plugin,
            changed_to: None,
            replaced_by: None,
            approval,
            phase: Phase::Held,
            restarts: Restarts::default(),
            asked_for: Vec::new(),
        };
        if kept.standing().process().is_some() {
            kept.phase = Phase::Due;
        }
        kept
    }

    fn standing(&self) -> Standing<'_> {
        Standing {
            plugin: &self.plugin,
            approval: self.approval.as_ref(),
        }
    }

    /// Says once that something of it waits for an approval, and again when that changes.
    fn say_what_waits(&mut self) {
        let components = self.standing().components();
        let waiting = components.into_iter().filter(|one| !one.is_approved);
        let waiting: Vec<Program> = match &self.plugin.hold {
            None => waiting.map(|one| one.program).collect(),
            Some(_) => Vec::new(),
        };
        if waiting != self.asked_for && !waiting.is_empty() {
            let plugin = &self.plugin.directory;
            tracing::warn!(
                plugin,
                "a plugin waits for approval: run `uniji plugin approve {plugin}`"
            );
        }
        self.asked_for = waiting;
    }

    fn look_again(
        &mut self,
        plugin: Installed,
        approval: Option<Approval>,
        now: Instant,
        tokens: &PluginTokens,
    ) {
        let is_newly_approved = match (&self.approval, &approval) {
            (Some(before), Some(after)) => before.approved_at() != after.approved_at(),
            (before, after) => before.is_none() && after.is_some(),
        };
        self.approval = approval;
        let mut has_changed = false;
        if plugin.manifest == self.plugin.manifest {
            self.changed_to = None;
            self.plugin = plugin;
        } else if self.changed_to.as_ref() == Some(&plugin.manifest) {
            self.changed_to = None;
            self.plugin = plugin;
            has_changed = true;
        } else {
            self.changed_to = Some(plugin.manifest);
        }
        let Some(launch) = self.standing().process() else {
            return self.hold(now, tokens);
        };
        let is_replaced = self.is_replaced(&launch);
        match &mut self.phase {
            Phase::Running(_) if has_changed || is_replaced => {
                self.restarts = Restarts::default();
                self.end(Phase::Due, now, tokens);
            }
            Phase::Ending { then, .. }
                if has_changed || is_newly_approved || matches!(**then, Phase::Held) =>
            {
                self.restarts = Restarts::default();
                **then = Phase::Due;
            }
            Phase::Waiting { .. } | Phase::Ended | Phase::Failed(_)
                if has_changed || is_newly_approved =>
            {
                self.restarts = Restarts::default();
                self.phase = Phase::Due;
            }
            Phase::Held => {
                self.restarts = Restarts::default();
                self.phase = Phase::Due;
            }
            _ => {}
        }
    }

    /// Whether the program that runs is another file now, as two looks in a row read it. A name is
    /// not looked up again: another `PATH` finding another program replaces nothing.
    fn is_replaced(&mut self, launch: &Launch) -> bool {
        let Phase::Running(run) = &self.phase else {
            self.replaced_by = None;
            return false;
        };
        let path = if launch.is_bundled() {
            launch.found().ok()
        } else {
            Some(run.found.clone())
        };
        let now = path.and_then(|path| ProgramFile::of(&path));
        let now = now.filter(|file| Some(file) != run.program.as_ref());
        let is_settled = now.is_some() && now == self.replaced_by;
        self.replaced_by = now;
        is_settled
    }

    /// Has the process end, and none start.
    fn hold(&mut self, now: Instant, tokens: &PluginTokens) {
        match &mut self.phase {
            Phase::Running(_) => self.end(Phase::Held, now, tokens),
            Phase::Ending { then, .. } => **then = Phase::Held,
            _ => self.phase = Phase::Held,
        }
    }

    /// Asks a running process to end, `then` being what follows.
    fn end(&mut self, then: Phase, now: Instant, tokens: &PluginTokens) {
        match std::mem::replace(&mut self.phase, Phase::Held) {
            Phase::Running(run) => {
                tokens.end(&run.token);
                let _ = kill_process_group(run.group, Signal::TERM);
                self.phase = Phase::Ending {
                    run,
                    kill_at: now + TO_END,
                    has_exited: false,
                    then: Box::new(then),
                };
            }
            other => self.phase = other,
        }
    }

    /// The process is gone: whatever it left of its group is asked to end before anything
    /// follows.
    fn exited(&mut self, how: std::io::Result<ExitStatus>, now: Instant, tokens: &PluginTokens) {
        if let Phase::Ending { has_exited, .. } = &mut self.phase {
            *has_exited = true;
            return;
        }
        let Phase::Running(run) = &self.phase else {
            return;
        };
        let up_for = now.saturating_duration_since(run.since);
        let then = match how {
            Ok(status) if status.success() => {
                tracing::info!(plugin = self.plugin.directory, "a plugin's process ended");
                Phase::Ended
            }
            Ok(status) => self.failed(status.to_string(), up_for, now),
            Err(error) => self.failed(error.to_string(), up_for, now),
        };
        self.end(then, now, tokens);
        if let Phase::Ending { has_exited, .. } = &mut self.phase {
            *has_exited = true;
        }
    }

    fn failed(&mut self, why: String, up_for: Duration, now: Instant) -> Phase {
        let plugin = &self.plugin.directory;
        if let Some(wait) = self.restarts.after_failure(up_for) {
            tracing::info!(
                plugin,
                "a plugin's process failed ({why}), and starts again in {wait:?}"
            );
            let at = now + wait;
            return Phase::Waiting { at, why };
        }
        tracing::warn!(
            plugin,
            "a plugin's process failed too often and is left stopped: {why}"
        );
        Phase::Failed(why)
    }

    fn tend(
        &mut self,
        now: Instant,
        tokens: &PluginTokens,
        start: impl FnOnce(&Launch) -> Result<Run, String>,
    ) {
        if let Phase::Ending {
            run,
            kill_at,
            has_exited,
            then,
        } = &mut self.phase
        {
            let is_late = now >= *kill_at;
            if is_late {
                let _ = kill_process_group(run.group, Signal::KILL);
            }
            if *has_exited && (is_late || test_kill_process_group(run.group).is_err()) {
                self.phase = std::mem::replace(&mut **then, Phase::Held);
            }
        }
        let is_due = match &self.phase {
            Phase::Due => true,
            Phase::Waiting { at, .. } => now >= *at,
            _ => false,
        };
        if !is_due {
            return;
        }
        let Some(launch) = self.standing().process() else {
            return self.hold(now, tokens);
        };
        self.replaced_by = None;
        self.phase = match start(&launch) {
            Ok(run) => Phase::Running(run),
            Err(why) => self.failed(why, Duration::ZERO, now),
        };
    }

    /// How the process does, for a listing.
    fn state(&self) -> Option<(PluginState, Option<String>)> {
        let phase = match &self.phase {
            Phase::Ending { then, .. } if !matches!(**then, Phase::Held) => &**then,
            phase => phase,
        };
        Some(match phase {
            Phase::Running(_) => (PluginState::Running, None),
            Phase::Due => (PluginState::Restarting, None),
            Phase::Waiting { why, .. } => (PluginState::Restarting, Some(why.clone())),
            Phase::Ended => (PluginState::Ended, None),
            Phase::Failed(why) => (PluginState::Failed, Some(why.clone())),
            Phase::Ending { .. } | Phase::Held => return None,
        })
    }
}

fn start(
    launch: &Launch,
    id: u64,
    now: Instant,
    socket: &Path,
    tokens: &PluginTokens,
    exited: &mpsc::UnboundedSender<Exit>,
) -> Result<Run, String> {
    let mut command = launch.command()?;
    let found = launch.found()?;
    let program = ProgramFile::of(&found);
    let token = tokens.mint()?;
    let started = command
        .env(SOCKET_ENV, socket)
        .env(TOKEN_ENV, &token)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .process_group(0)
        .kill_on_drop(true)
        .spawn();
    let group = |child: &tokio::process::Child| {
        let pid = child.id().and_then(|pid| i32::try_from(pid).ok());
        pid.and_then(Pid::from_raw)
    };
    let (mut child, group) = match started.map(|child| (group(&child), child)) {
        Ok((Some(group), child)) => (child, group),
        Ok((None, _)) => {
            tokens.end(&token);
            return Err("it has no process id".into());
        }
        Err(error) => {
            tokens.end(&token);
            return Err(format!("it did not start: {error}"));
        }
    };
    tracing::info!(program = launch.spelling(), "started a plugin's process");
    let exited = exited.clone();
    tokio::spawn(async move {
        let how = child.wait().await;
        let _ = exited.send(Exit { id, how });
    });
    Ok(Run {
        id,
        group,
        token,
        since: now,
        found,
        program,
    })
}

#[cfg(test)]
mod tests;
