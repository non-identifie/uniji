//! A starting daemon takes back the adapter hosts its predecessor left
//! running, and clears away the ones that no longer answer.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::future::{BoxFuture, join_all};
use tokio::net::UnixStream;

use crate::adapter::adopt;
use crate::restore::{Left, Unsettled, settle_restored};
use crate::state::{InheritedTurn, SharedState};
use uniji_adapter_host::attach::{Attached, HOST_WIRE_VERSION};
use uniji_adapter_host::hosted::{Unreachable, attach, host_sockets, remove_host_files, stop_host};
use uniji_protocol::session::SessionId;

/// What a re-attach did with each host socket it found.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Reattached {
    /// Hosts taken over as this daemon's own, by adapter and generation.
    pub adopted: Vec<(String, u64)>,
    /// Hosts stopped: they did not answer, could not be adopted, or overflowed.
    pub stopped: Vec<PathBuf>,
    /// Sockets of hosts that are gone, removed.
    pub removed: Vec<PathBuf>,
    /// Restored sessions bound to the agent an adopted host still holds.
    pub bound: Vec<String>,
    /// Restored sessions whose turn a host still runs, left open for it.
    pub handed: Vec<String>,
    /// Hosts on another wire version, left to finish their turns.
    pub waiting: Vec<PathBuf>,
    /// Hosts adopted only to finish their work, since their adapter's command
    /// changed or its program was replaced after they started.
    pub retiring: Vec<(String, u64)>,
}

impl Reattached {
    fn merge(&mut self, other: Self) {
        let Self {
            adopted,
            stopped,
            removed,
            bound,
            handed,
            waiting,
            retiring,
        } = other;
        self.adopted.extend(adopted);
        self.stopped.extend(stopped);
        self.removed.extend(removed);
        self.bound.extend(bound);
        self.handed.extend(handed);
        self.waiting.extend(waiting);
        self.retiring.extend(retiring);
    }
}

/// An adapter's name, one of its hosts, and the restored sessions whose turn that host runs.
type Chosen = (String, Answered, Vec<String>);

struct Answered {
    socket: PathBuf,
    stream: UnixStream,
    attached: Attached,
    retiring: bool,
}

/// Takes back what the previous daemon left running: the tokens of the
/// sessions it restored, and the adapter hosts still holding their agents. A
/// token whose session's file did not restore stays dormant for a later start.
pub async fn resume_last_run(
    state: &Arc<SharedState>,
    hosts_dir: &Path,
    unsettled: Unsettled,
) -> Reattached {
    let restored: HashSet<_> = state.sessions.lock().await.keys().cloned().collect();
    let dormant = state.extensions.session_tokens().resume(
        |session_id| restored.contains(session_id),
        |session_id| transcript_may_exist(&state.sessions_dir, session_id),
    );
    state
        .adapters
        .seed_generations(&generation_floors(&dormant));
    reattach(state, hosts_dir, unsettled).await
}

/// Only a lookup that confirms the file is gone answers `false`.
fn transcript_may_exist(sessions_dir: &Path, session_id: &str) -> bool {
    !matches!(
        sessions_dir
            .join(crate::session_file::transcript_file_name(session_id))
            .try_exists(),
        Ok(false)
    )
}

/// Per adapter, the highest generation among `sessions`, so a fresh connection
/// cannot mint an id a dormant token is bound to.
fn generation_floors(sessions: &[SessionId]) -> HashMap<String, u64> {
    let mut floors = HashMap::new();
    for session_id in sessions {
        let mut parts = session_id.splitn(3, ':');
        let (Some(adapter), Some(generation), Some(_)) = (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        let Ok(generation) = generation.parse::<u64>() else {
            continue;
        };
        floors
            .entry(adapter.to_string())
            .and_modify(|highest: &mut u64| *highest = (*highest).max(generation))
            .or_insert(generation);
    }
    floors
}

pub(crate) async fn reattach(
    state: &Arc<SharedState>,
    hosts_dir: &Path,
    unsettled: Unsettled,
) -> Reattached {
    let mut report = Reattached::default();
    let (by_adapter, waiting) = sort_hosts(state, hosts_dir, &mut report).await;

    let chosen = newest_per_adapter(state, by_adapter, &unsettled, &mut report).await;

    let (mut deferred, left_running, cut_off) =
        sort_unsettled(state, &chosen, &waiting, unsettled).await;
    settle_restored(state, cut_off).await;

    for (socket, turns) in waiting {
        let theirs: Unsettled = turns
            .iter()
            .filter_map(|session_id| deferred.remove_entry(session_id))
            .collect();
        crate::drain::wait_out(state, socket, theirs);
    }

    let mut by_name: HashMap<String, Vec<Chosen>> = HashMap::new();
    for host in chosen {
        by_name.entry(host.0.clone()).or_default().push(host);
    }
    // Side by side, so agents that never finished starting cost one wait between them.
    let taken = join_all(
        by_name
            .into_values()
            .map(|hosts| take_back(state, hosts, deferred.clone(), left_running.clone())),
    )
    .await;
    for theirs in taken {
        report.merge(theirs);
    }

    abandon_unbound_tasks(state, &report.bound).await;

    report.adopted.sort();
    report.bound.sort();
    report.handed.sort();
    report.stopped.sort();
    report.removed.sort();
    report.retiring.sort();
    report
}

/// Adopts one adapter's hosts in the order given, stopping each that cannot be.
/// `deferred` and `left_running` hold every adapter's sessions; only its own are read.
async fn take_back(
    state: &Arc<SharedState>,
    hosts: Vec<Chosen>,
    mut deferred: Unsettled,
    mut left_running: Unsettled,
) -> Reattached {
    let mut report = Reattached::default();
    for (name, newest, turns) in hosts {
        let turns: Vec<String> = turns
            .into_iter()
            .filter(|session_id| deferred.contains_key(session_id))
            .collect();
        let Answered {
            socket,
            stream,
            attached,
            retiring,
        } = newest;
        let generation = attached.generation;
        let held = sessions_to_bind(state, &name, &attached, retiring, &left_running).await;
        let run_socket = socket.clone();
        let floor = attached.acked;
        let run = move |ctx| {
            Box::pin(crate::acp::run_attached(ctx, stream, run_socket, floor))
                as BoxFuture<'static, anyhow::Result<()>>
        };
        let inherited = Inherited::of(state, &name, &attached).await;
        match adopt(state, &name, generation, held.clone(), run).await {
            Ok(()) => {
                tracing::info!(adapter = %name, generation, socket = %socket.display(), "re-attached to a running adapter host");
                bind_held_sessions(state, &name, &held, &turns, &inherited, &mut report).await;
                state.adapters.adopted(&name, generation).await;
                // Before the replay starts: a call a new turn opens has no task either.
                for session_id in sessions_holding(state, &name, &held).await {
                    if left_running.contains_key(&session_id) && report.bound.contains(&session_id)
                    {
                        end_untasked_calls(state, &session_id).await;
                    }
                }
                if attached.overflowed {
                    fail_overflowed(state, &name, generation, Some(&socket));
                    report.stopped.push(socket);
                } else {
                    for session_id in sessions_holding(state, &name, &held).await {
                        if report.bound.contains(&session_id) {
                            crate::air_subagents::seed_routes(state, &session_id).await;
                            crate::air_tasks::resume_tails(state, &session_id).await;
                        }
                    }
                    for session_id in sessions_holding(state, &name, &attached.asking).await {
                        let waiting = crate::push::Waiting {
                            needs_user: None,
                            asking: true,
                        };
                        state.push.restored(session_id, waiting);
                    }
                    resume_host(state, &name, &socket, floor).await;
                    report.handed.extend(turns);
                    if retiring {
                        retire(state, &name, generation, socket).await;
                        report.retiring.push((name, generation));
                    } else {
                        report.adopted.push((name, generation));
                    }
                }
            }
            Err(error) => {
                tracing::warn!(adapter = %name, generation, %error, "could not re-attach to an adapter host");
                stop(&socket, &mut report);
                let held = sessions_holding(state, &name, &held).await;
                let lost: Unsettled = turns
                    .iter()
                    .filter_map(|session_id| deferred.remove_entry(session_id))
                    .chain(
                        held.iter()
                            .filter_map(|session_id| left_running.remove_entry(session_id)),
                    )
                    .collect();
                settle_restored(state, lost).await;
            }
        }
    }
    report
}

/// A task kept for a session no host was bound back to has nothing left to
/// report its end.
async fn abandon_unbound_tasks(state: &Arc<SharedState>, bound: &[String]) {
    let abandoned: Vec<_> = {
        let mut sessions = state.sessions.lock().await;
        sessions
            .iter_mut()
            .filter(|(session_id, _)| !bound.contains(session_id))
            .filter_map(|(session_id, entry)| {
                let calls = entry.async_tasks.abandon()?;
                Some((session_id.clone(), Arc::clone(&entry.transcript), calls))
            })
            .collect()
    };
    for (session_id, transcript, calls) in abandoned {
        crate::air_tasks::settle_abandoned(state, &session_id, &transcript, Some(calls)).await;
    }
}

/// Background work left running is ended by its task's own update, which names
/// only the task: a running call no kept task holds, as in a transcript written
/// before tasks were kept, would otherwise read as running for good.
async fn end_untasked_calls(state: &Arc<SharedState>, session_id: &str) {
    let transcript = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(session_id) else {
            return;
        };
        Arc::clone(&entry.transcript)
    };
    crate::air_tasks::cancel_untasked(
        state,
        session_id,
        &transcript,
        uniji_server::turn::cancel_live_calls,
    )
    .await;
}

/// The hosts that answered, by adapter, and those on another wire version left
/// to finish their turns; every other host found is stopped or removed.
async fn sort_hosts(
    state: &SharedState,
    hosts_dir: &Path,
    report: &mut Reattached,
) -> (HashMap<String, Vec<Answered>>, Vec<(PathBuf, Vec<String>)>) {
    let sockets = host_sockets(hosts_dir).unwrap_or_else(|error| {
        tracing::warn!(hosts = %hosts_dir.display(), %error, "could not list the adapter hosts");
        Vec::new()
    });
    let probes = join_all(sockets.into_iter().map(|socket| async move {
        let outcome = attach(&socket).await;
        (socket, outcome)
    }))
    .await;

    let mut by_adapter: HashMap<String, Vec<Answered>> = HashMap::new();
    let mut waiting: Vec<(PathBuf, Vec<String>)> = Vec::new();
    for (socket, outcome) in probes {
        match outcome {
            Err(Unreachable::NoListener) => {
                tracing::info!(socket = %socket.display(), "removing the socket of an adapter host that is gone");
                remove_host_files(&socket);
                report.removed.push(socket);
            }
            Err(Unreachable::CannotConnect(why)) => {
                tracing::warn!(socket = %socket.display(), %why, "leaving an adapter host this daemon cannot connect to");
            }
            Err(Unreachable::NoAnswer(why)) => {
                tracing::warn!(socket = %socket.display(), %why, "stopping an adapter host that does not answer");
                stop(&socket, report);
            }
            Ok((stream, attached)) => {
                let retiring = match refusal(state, &attached, &socket) {
                    None => false,
                    Some(Refusal::WireVersion(why)) if attached.asking.is_empty() => {
                        tracing::info!(socket = %socket.display(), generation = attached.generation, %why, "waiting out an adapter host");
                        drop(stream);
                        state
                            .adapters
                            .reserve_generation(&attached.adapter, attached.generation);
                        let turns =
                            sessions_holding(state, &attached.adapter, &attached.turns).await;
                        report.waiting.push(socket.clone());
                        waiting.push((socket, turns));
                        continue;
                    }
                    Some(Refusal::Command(why) | Refusal::Upgraded(why)) => {
                        tracing::info!(socket = %socket.display(), generation = attached.generation, %why, "retiring an adapter host");
                        true
                    }
                    Some(Refusal::WireVersion(why) | Refusal::Undeclared(why)) => {
                        tracing::info!(socket = %socket.display(), generation = attached.generation, %why, "stopping an adapter host");
                        drop(stream);
                        stop(&socket, report);
                        continue;
                    }
                };
                by_adapter
                    .entry(attached.adapter.clone())
                    .or_default()
                    .push(Answered {
                        socket,
                        stream,
                        attached,
                        retiring,
                    });
            }
        }
    }

    (by_adapter, waiting)
}

/// Each adapter's newest host, with the restored sessions whose turn it still
/// runs. An older host with work in flight, background work included, is
/// retired and listed before the newest, which must take the adapter's slot last.
async fn newest_per_adapter(
    state: &SharedState,
    by_adapter: HashMap<String, Vec<Answered>>,
    unsettled: &Unsettled,
    report: &mut Reattached,
) -> Vec<Chosen> {
    let mut chosen = Vec::new();
    for (name, mut hosts) in by_adapter {
        hosts.sort_by_key(|host| std::cmp::Reverse(host.attached.generation));
        let mut hosts = hosts.into_iter();
        let Some(newest) = hosts.next() else {
            continue;
        };
        let mut newer: HashSet<String> = newest.attached.sessions.iter().cloned().collect();
        for mut older in hosts {
            // An ACP session a newer host also holds moved there; its work is the newer host's.
            older.attached.sessions.retain(|acp| !newer.contains(acp));
            newer.extend(older.attached.sessions.iter().cloned());
            let working = sessions_holding(state, &name, &older.attached.sessions)
                .await
                .into_iter()
                .any(|session_id| {
                    unsettled
                        .get(&session_id)
                        .is_some_and(|cut| cut.left == Left::BackgroundWork)
                });
            if older.attached.turns.is_empty() && older.attached.asking.is_empty() && !working {
                tracing::info!(socket = %older.socket.display(), generation = older.attached.generation, "stopping an adapter host a newer one replaced");
                drop(older.stream);
                stop(&older.socket, report);
                continue;
            }
            older.retiring = true;
            let turns = sessions_holding(state, &name, &older.attached.turns).await;
            chosen.push((name.clone(), older, turns));
        }
        let turns = sessions_holding(state, &name, &newest.attached.turns).await;
        chosen.push((name, newest, turns));
    }
    chosen
}

/// Splits `unsettled` into the turns a host still runs, the background work a
/// kept host still runs, and what the restart cut off. A prompted turn the
/// transcript ended is never one to take back: a host still listing it only
/// missed its acknowledgement.
async fn sort_unsettled(
    state: &SharedState,
    chosen: &[Chosen],
    waiting: &[(PathBuf, Vec<String>)],
    unsettled: Unsettled,
) -> (Unsettled, Unsettled, Unsettled) {
    let running: HashSet<&String> = chosen.iter().flat_map(|(_, _, turns)| turns).collect();
    let waited_out: HashSet<&String> = waiting.iter().flat_map(|(_, turns)| turns).collect();
    let mut unprompted = HashSet::new();
    for (name, host, _) in chosen {
        unprompted.extend(sessions_holding(state, name, &host.attached.unprompted).await);
    }
    let kept = sessions_kept_by_their_host(state, chosen).await;
    let (left_running, rest): (Unsettled, Unsettled) =
        unsettled.into_iter().partition(|(session_id, cut)| {
            cut.left == Left::BackgroundWork && kept.contains(session_id)
        });
    let (deferred, cut_off) = rest.into_iter().partition(|(session_id, cut)| {
        let open = cut.left == Left::OpenTurn || unprompted.contains(session_id);
        waited_out.contains(session_id) || (open && running.contains(session_id))
    });
    (deferred, left_running, cut_off)
}

/// The restored sessions held by a host the daemon adopts, whose background
/// work outlives the restart with it; a retiring host keeps it until it ends.
async fn sessions_kept_by_their_host(state: &SharedState, chosen: &[Chosen]) -> HashSet<String> {
    let mut kept = HashSet::new();
    for (name, host, _) in chosen {
        kept.extend(sessions_holding(state, name, &host.attached.sessions).await);
    }
    kept
}

/// The sessions of a host's turns the agent started on its own, and those of
/// them the previous daemon sent a cancel for.
struct Inherited {
    unprompted: Vec<String>,
    cancelled: Vec<String>,
}

impl Inherited {
    async fn of(state: &SharedState, adapter: &str, attached: &Attached) -> Self {
        Self {
            unprompted: sessions_holding(state, adapter, &attached.unprompted).await,
            cancelled: sessions_holding(state, adapter, &attached.cancelled).await,
        }
    }

    fn kind(&self, session_id: &String) -> InheritedTurn {
        if self.cancelled.contains(session_id) {
            InheritedTurn::Cancelled
        } else if self.unprompted.contains(session_id) {
            InheritedTurn::Unprompted
        } else {
            InheritedTurn::Prompted
        }
    }
}

/// Binds every open restored session of `adapter` whose ACP session the host
/// still holds; any other stays asleep and binds on its next prompt.
async fn bind_held_sessions(
    state: &Arc<SharedState>,
    adapter: &str,
    held: &[String],
    turns: &[String],
    inherited: &Inherited,
    report: &mut Reattached,
) {
    for session_id in sessions_holding(state, adapter, held).await {
        let inherited_turn = turns
            .contains(&session_id)
            .then(|| inherited.kind(&session_id));
        match crate::ipc::bind_held(state, &session_id, inherited_turn).await {
            Ok(()) => report.bound.push(session_id),
            Err(error) => {
                tracing::warn!(%session_id, ?error, "could not bind a session its adapter host still holds");
            }
        }
    }
}

async fn retire(state: &Arc<SharedState>, adapter: &str, generation: u64, socket: PathBuf) {
    state.adapters.mark_retiring(adapter, generation).await;
    crate::drain::retire(state, adapter.to_owned(), generation, socket);
}

async fn resume_host(state: &Arc<SharedState>, adapter: &str, socket: &Path, floor: u64) {
    if let Some(cmd_tx) = crate::adapter::running_sender(state, adapter).await {
        let acked = uniji_adapter_host::host_ack::resume_point(socket, floor);
        let _ = cmd_tx.send(crate::state::DaemonCommand::ResumeHost { acked });
    }
}

/// The ACP sessions to bind to an adopted host: every one it holds, or, on a
/// retiring host, those with a turn, a question or background work in flight.
async fn sessions_to_bind(
    state: &SharedState,
    adapter: &str,
    attached: &Attached,
    retiring: bool,
    left_running: &Unsettled,
) -> Vec<String> {
    if !retiring {
        return attached.sessions.clone();
    }
    let working = acp_ids_of(state, adapter, &attached.sessions, left_running).await;
    [attached.turns.clone(), attached.asking.clone(), working].concat()
}

/// The ACP sessions of `acp_session_ids` whose restored session of `adapter` is in `of`.
async fn acp_ids_of(
    state: &SharedState,
    adapter: &str,
    acp_session_ids: &[String],
    of: &Unsettled,
) -> Vec<String> {
    let sessions = state.sessions.lock().await;
    acp_session_ids
        .iter()
        .filter(|acp_session_id| {
            sessions.iter().any(|(session_id, entry)| {
                entry.adapter == adapter
                    && entry.acp_session_id.as_ref() == Some(*acp_session_id)
                    && of.contains_key(session_id)
            })
        })
        .cloned()
        .collect()
}

/// The open restored sessions of `adapter` whose ACP session is one of `acp_session_ids`.
async fn sessions_holding(
    state: &SharedState,
    adapter: &str,
    acp_session_ids: &[String],
) -> Vec<String> {
    state
        .sessions
        .lock()
        .await
        .iter()
        .filter(|(_, entry)| {
            entry.adapter == adapter
                && entry.archived_at.is_none()
                && entry
                    .acp_session_id
                    .as_ref()
                    .is_some_and(|acp_session_id| acp_session_ids.contains(acp_session_id))
        })
        .map(|(session_id, _)| session_id.clone())
        .collect()
}

/// A host whose replay buffer filled dropped updates nobody persisted, so the
/// sessions it held cannot read continuous: they fail, and the host stops.
pub(crate) fn fail_overflowed(
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    socket: Option<&Path>,
) {
    tracing::warn!(%adapter, generation, "an adapter host's replay buffer filled");
    let (state, adapter, socket) = (
        state.clone(),
        adapter.to_owned(),
        socket.map(Path::to_path_buf),
    );
    tokio::spawn(async move {
        crate::adapter::fail_adapter_sessions(&state, &adapter, generation, OVERFLOWED).await;
        if let Some(socket) = socket {
            stop_host(&socket);
        }
    });
}

const OVERFLOWED: &str = "the agent host kept more updates than it could hold";

fn stop(socket: &Path, report: &mut Reattached) {
    stop_host(socket);
    remove_host_files(socket);
    report.stopped.push(socket.to_path_buf());
}

/// Why this daemon will not take a host over as it would its own.
enum Refusal {
    WireVersion(String),
    Undeclared(String),
    Command(String),
    Upgraded(String),
}

fn refusal(state: &SharedState, attached: &Attached, socket: &Path) -> Option<Refusal> {
    if attached.wire_version != HOST_WIRE_VERSION {
        return Some(Refusal::WireVersion(format!(
            "it speaks host wire version {}, this daemon {HOST_WIRE_VERSION}",
            attached.wire_version
        )));
    }
    let Some(command) = state.adapter_command(&attached.adapter) else {
        return Some(Refusal::Undeclared(format!(
            "agent {:?} is no longer declared",
            attached.adapter
        )));
    };
    if !command.is_empty() && shell_words::split(&command).ok().as_ref() != Some(&attached.command)
    {
        return Some(Refusal::Command(format!(
            "agent {:?} is declared with another command",
            attached.adapter
        )));
    }
    if crate::adapter_upgrade::runs_an_older_adapter(&attached.command, socket) {
        return Some(Refusal::Upgraded(format!(
            "agent {:?} was upgraded after the host started",
            attached.adapter
        )));
    }
    None
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use uniji_protocol::{
        request::ClientRequest,
        session::{NewSessionRequest, NewSessionResponse},
    };

    use super::*;

    #[test]
    fn dormant_sessions_raise_their_adapters_generation_floor() {
        let floors = generation_floors(&[
            "claude-acp:250:3d67a3db".to_string(),
            "claude-acp:12:x".to_string(),
            "codex-acp:19:01a2:4554".to_string(),
            "unparsable".to_string(),
        ]);
        assert_eq!(
            floors,
            HashMap::from([
                ("claude-acp".to_string(), 250),
                ("codex-acp".to_string(), 19)
            ])
        );
    }
    use crate::adapter::running_sender;
    use crate::ipc::handle_request;
    use crate::testing::{Gate, HostedStub, harness, plain_stub_runner};
    use uniji_adapter_host::hosted::host_paths;

    fn daemon() -> Arc<SharedState> {
        let runner = plain_stub_runner("spawned", None);
        harness(vec![("stub".to_string(), runner)]).0
    }

    fn wedged_host(hosts_dir: &Path, generation: u64) -> std::os::unix::net::UnixListener {
        std::fs::create_dir_all(hosts_dir).expect("the hosts dir");
        let socket = host_paths(hosts_dir, "stub", generation).socket;
        std::os::unix::net::UnixListener::bind(socket).expect("bind")
    }

    async fn new_session(state: &Arc<SharedState>) -> String {
        let created = handle_request(
            ClientRequest::NewSession(
                NewSessionRequest::default().with_adapter("stub".to_string()),
            ),
            state,
        )
        .await
        .expect("a created session");
        serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string()
    }

    /// Leaves a prompt the gated stub never answers outstanding on `socket`,
    /// then goes away as a daemon that died mid-turn would.
    async fn abandon_a_turn(socket: &Path) {
        let stream = tokio::net::UnixStream::connect(socket)
            .await
            .expect("the host listens");
        let (read, mut write) = stream.into_split();
        let mut lines = BufReader::new(read).lines();
        let mut call = async |id: u64, method: &str, params: serde_json::Value| {
            let request =
                serde_json::json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
            write
                .write_all(format!("{request}\n").as_bytes())
                .await
                .expect("write");
        };
        call(
            0,
            "initialize",
            serde_json::json!({"protocolVersion": 1, "clientCapabilities": {}}),
        )
        .await;
        call(
            1,
            "session/new",
            serde_json::json!({"cwd": "/tmp", "mcpServers": []}),
        )
        .await;
        let session_id = loop {
            let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
                .await
                .expect("a reply in time")
                .expect("read")
                .expect("an open connection");
            let frame: serde_json::Value = serde_json::from_str(&line).expect("JSON");
            if frame["id"] == 1 {
                break frame["result"]["sessionId"]
                    .as_str()
                    .expect("a session id")
                    .to_string();
            }
        };
        call(
            2,
            "session/prompt",
            serde_json::json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "hi"}]}),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    #[tokio::test]
    async fn a_missing_hosts_dir_is_nothing_to_do() {
        let dir = tempfile::tempdir().expect("tempdir");
        let report = reattach(&daemon(), &dir.path().join("hosts"), Unsettled::new()).await;
        assert_eq!(report, Reattached::default());
    }

    #[tokio::test]
    async fn a_socket_nobody_listens_on_is_removed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hosts = dir.path().join("hosts");
        std::fs::create_dir_all(&hosts).expect("the hosts dir");
        let socket = host_paths(&hosts, "stub", 3).socket;
        std::fs::write(&socket, "").expect("a dead socket file");

        let report = reattach(&daemon(), &hosts, Unsettled::new()).await;
        assert_eq!(report.removed, vec![socket.clone()]);
        assert!(!socket.exists());
    }

    #[tokio::test]
    async fn a_host_that_does_not_answer_is_stopped_and_removed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hosts = dir.path().join("hosts");
        let _wedged = wedged_host(&hosts, 9);
        let socket = host_paths(&hosts, "stub", 9).socket;

        let report = reattach(&daemon(), &hosts, Unsettled::new()).await;
        assert_eq!(report.stopped, vec![socket.clone()]);
        assert!(!socket.exists());
    }

    #[tokio::test]
    async fn a_host_of_an_undeclared_adapter_is_stopped() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hosts = dir.path().join("hosts");
        let ghost = HostedStub::start(&hosts, "ghost", 2, None);

        let report = reattach(&daemon(), &hosts, Unsettled::new()).await;
        assert_eq!(report.stopped, vec![ghost.socket().to_path_buf()]);
        assert_eq!(report.adopted, Vec::new());
    }

    #[tokio::test]
    async fn a_host_with_a_prompt_in_flight_is_adopted() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hosts = dir.path().join("hosts");
        let busy = HostedStub::start(&hosts, "stub", 2, Some(Gate::closed()));
        abandon_a_turn(busy.socket()).await;
        let (probe, attached) = attach(busy.socket()).await.expect("the host answers");
        assert_eq!(attached.turns.len(), 1);
        drop(probe);

        let report = reattach(&daemon(), &hosts, Unsettled::new()).await;
        assert_eq!(report.adopted, vec![("stub".to_string(), 2)]);
        assert_eq!(report.stopped, Vec::<PathBuf>::new());
    }

    #[tokio::test]
    async fn only_the_newest_host_of_an_adapter_is_adopted() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hosts = dir.path().join("hosts");
        let older = HostedStub::start(&hosts, "stub", 2, None);
        let _newer = HostedStub::start(&hosts, "stub", 5, None);

        let report = reattach(&daemon(), &hosts, Unsettled::new()).await;
        assert_eq!(report.adopted, vec![("stub".to_string(), 5)]);
        assert_eq!(report.stopped, vec![older.socket().to_path_buf()]);
    }

    #[tokio::test]
    async fn an_older_host_with_a_turn_in_flight_is_retired_not_stopped() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hosts = dir.path().join("hosts");
        let older = HostedStub::start(&hosts, "stub", 2, Some(Gate::closed()));
        abandon_a_turn(older.socket()).await;
        let _newer = HostedStub::start(&hosts, "stub", 5, None);

        let report = reattach(&daemon(), &hosts, Unsettled::new()).await;
        assert_eq!(report.adopted, vec![("stub".to_string(), 5)]);
        assert_eq!(report.retiring, vec![("stub".to_string(), 2)]);
        assert_eq!(report.stopped, Vec::<PathBuf>::new());
    }

    #[tokio::test]
    async fn a_live_host_is_adopted_under_its_generation() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hosts = dir.path().join("hosts");
        let host = HostedStub::start(&hosts, "stub", 4, None);
        let state = daemon();

        let report = reattach(&state, &hosts, Unsettled::new()).await;
        assert_eq!(report.adopted, vec![("stub".to_string(), 4)]);
        assert!(running_sender(&state, "stub").await.is_some());
        let session = new_session(&state).await;
        assert!(session.starts_with("stub:4:hosted"), "{session}");
        assert_eq!(host.agents_started(), 1);
    }
}
