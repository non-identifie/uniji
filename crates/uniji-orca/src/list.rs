//! The sessions `agentSession.subscribeStatus` streams, folded into Uniji session rows. Orca has
//! no list method. The Orca backend page § Sessions

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::Notify;
use uniji_protocol::prompt::{PromptCapabilities, PromptImageCapabilities};
use uniji_protocol::session::{
    CancelCapability, Checkout, ForkCapability, ForkHistory, RewindCapability, SessionInfo,
    SessionInfoCapabilities, SessionInfoMeta, SessionOrigin, SessionState, SessionUsage,
    SteerCapability, WorktreeKind,
};
use uniji_server::list_feed::{ListFeed, Listed};
use uniji_server::state::needs_user;

use crate::bots::Roster;
use crate::marks::Marks;
use crate::quiet::Ended;
use crate::tabs::Tabs;

/// What the stream has said so far, folded as Orca's own `agent-session-status-snapshot-fold.ts`
/// does: a `snapshot` or `status` upserts rows, and only `removed` drops one, since a restoring host
/// and every naming snapshot publish `sessions: []`.
#[derive(Debug, Default)]
pub(crate) struct Sessions {
    rows: BTreeMap<String, Value>,
    names: HashMap<String, String>,
    places: HashMap<String, Place>,
    /// The sessions this translator made a worktree for, until it restarts.
    managed: HashSet<String>,
    /// The chats whose options say a message can join the running turn.
    steers: HashSet<String>,
    /// What each chat whose options say it can rewind grants.
    rewinds: HashMap<String, RewindCapability>,
    /// The most a fork carries, by agent; `None` until the host's agents are read.
    forks: Option<HashMap<String, ForkHistory>>,
    bots: Roster,
    /// `None` before a census, or on a host that lists no tabs, which lists every chat.
    tabs: Option<Tabs>,
    /// `None` on a host whose marks cannot be read, which leaves no chat unread.
    marks: Option<Marks>,
    /// What is known of each bot's home chat's runs, until the translator restarts.
    heard: HashMap<String, Heard>,
    /// The home chats' runs that ended since `take_ended`, each kept though its row moves on.
    ended: Vec<Ended>,
    /// Woken by a change that adds to `ended`.
    woken: Arc<Notify>,
    /// Forks still being made, which no list shows.
    provisional: HashSet<String>,
    /// The followed chats whose background work holds an ask.
    asked_behind: HashSet<String>,
    /// Each followed chat's last context reading.
    usages: HashMap<String, SessionUsage>,
    /// The last message each followed fork inherited, which only its journal says.
    fork_points: HashMap<String, String>,
    /// The generated titles written through this translator, which Orca marks as a person's.
    generated: HashMap<String, HashSet<String>>,
}

#[derive(Debug, Clone, Copy, Default)]
struct Heard {
    /// The latest run's end.
    latest: u64,
    /// The latest run's end known to be quiet or not.
    judged: u64,
    /// The end of the latest run that said something.
    spoke: Option<u64>,
    rewinds: u32,
}

/// Where a workspace is on the host, as `worktree.ps` lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Place {
    path: PathBuf,
    repo_id: Option<String>,
    repo: Option<String>,
    /// `None` on a detached head.
    branch: Option<String>,
    git: bool,
    /// Whether it is its repository's main worktree.
    main: bool,
}

/// Orca sends a subscriber a naming snapshot, which carries `namingActiveSessionIds`, before the
/// snapshot of its rows, which does not.
pub(crate) fn is_rows_snapshot(event: &Value) -> bool {
    event["type"] == "snapshot" && event.get("namingActiveSessionIds").is_none()
}

/// The agents a chat can start on: those `agentSession.agents` registers that
/// `preflight.installedAgents` finds, less the ones turned off in Orca's settings, as
/// `orca agent installed` lists them. The agent Orca starts by default comes first.
pub(crate) fn offered(registered: &Value, installed: &Value) -> Vec<String> {
    let strings = |list: &Value| -> BTreeSet<String> {
        list.as_array()
            .into_iter()
            .flatten()
            .filter_map(|agent| agent.as_str().map(ToString::to_string))
            .collect()
    };
    let present = strings(&installed["agents"]);
    let off = strings(&installed["settings"]["disabledTuiAgents"]);
    let mut offered: Vec<String> = registered["agents"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| row["agent"].as_str())
        .filter(|agent| present.contains(*agent) && !off.contains(*agent))
        .map(ToString::to_string)
        .collect();
    let default = &installed["settings"]["defaultTuiAgent"];
    offered.sort_by_key(|agent| *default != agent.as_str());
    offered
}

impl Sessions {
    pub(crate) fn apply(&mut self, event: &Value) {
        match event["type"].as_str() {
            Some("snapshot") => {
                self.rows.extend(rows(&event["sessions"]));
                for note in event["conversationNames"].as_array().into_iter().flatten() {
                    let Some(id) = note["sessionId"].as_str() else {
                        continue;
                    };
                    match note["conversationName"].as_str() {
                        Some(name) => self.names.insert(id.to_string(), name.to_string()),
                        None => self.names.remove(id),
                    };
                }
            }
            Some("status") => {
                if let Some(id) = event["session"]["sessionId"].as_str() {
                    self.rows.insert(id.to_string(), event["session"].clone());
                }
            }
            Some("removed") => {
                for id in event["sessionIds"].as_array().into_iter().flatten() {
                    if let Some(id) = id.as_str() {
                        self.rows.remove(id);
                    }
                }
            }
            _ => {}
        }
    }

    /// Whether `event` brings a row of a workspace not yet placed, which a `worktree.ps` read
    /// would place.
    pub(crate) fn brings_unplaced(&self, event: &Value) -> bool {
        let rows = match event["type"].as_str() {
            Some("snapshot") => event["sessions"].as_array().map(Vec::as_slice),
            Some("status") => std::slice::from_ref(&event["session"]).into(),
            _ => None,
        };
        rows.into_iter().flatten().any(|row| {
            row["workspaceId"]
                .as_str()
                .is_some_and(|id| !self.places.contains_key(id))
        })
    }

    /// Takes the `worktree.ps` answer's workspaces, the folder ones included.
    pub(crate) fn place(&mut self, listed: &Value) {
        self.places = listed["worktrees"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|row| {
                let place = Place {
                    path: PathBuf::from(row["path"].as_str()?),
                    repo_id: row["repoId"].as_str().map(ToString::to_string),
                    repo: row["repo"].as_str().map(ToString::to_string),
                    branch: row["branch"]
                        .as_str()
                        .map(|name| name.trim_start_matches("refs/heads/").to_string())
                        .filter(|name| !name.is_empty()),
                    git: row["workspaceKind"] != "folder-workspace",
                    main: row["isMainWorktree"] == true,
                };
                Some((row["worktreeId"].as_str()?.to_string(), place))
            })
            .collect();
    }

    /// Takes a resubscribed stream's rows, which drop the sessions removed while it was down; a
    /// restoring host's empty rows keep the ones held.
    pub(crate) fn replace(&mut self, fresh: Self) {
        if !fresh.rows.is_empty() {
            self.rows = fresh.rows;
        }
        self.names = fresh.names;
    }

    pub(crate) fn workspace(&self, session_id: &str) -> Option<String> {
        let row = self.rows.get(session_id)?;
        row["workspaceId"].as_str().map(ToString::to_string)
    }

    /// The directory a chat was launched in, when its row names one.
    pub(crate) fn launch_directory(&self, session_id: &str) -> Option<PathBuf> {
        let row = self.rows.get(session_id)?;
        row["launchDirectory"].as_str().map(PathBuf::from)
    }

    /// Where the most recently updated chat of a placed workspace runs.
    pub(crate) fn latest_workspace(&self) -> Option<&Path> {
        self.listed()
            .filter_map(|row| {
                let place = self.places.get(row["workspaceId"].as_str()?)?;
                Some((row["updatedAt"].as_u64(), place))
            })
            .max_by_key(|(updated_at, _)| *updated_at)
            .map(|(_, place)| place.path.as_path())
    }

    pub(crate) fn set_steers(&mut self, session_id: &str, steers: bool) {
        if steers {
            self.steers.insert(session_id.to_string());
        } else {
            self.steers.remove(session_id);
        }
    }

    pub(crate) fn takes_steer(&self, session_id: &str) -> bool {
        self.steers.contains(session_id)
    }

    pub(crate) fn set_rewind(&mut self, session_id: &str, grant: Option<RewindCapability>) {
        match grant {
            Some(grant) => self.rewinds.insert(session_id.to_string(), grant),
            None => self.rewinds.remove(session_id),
        };
    }

    pub(crate) fn rewind_capability(&self, session_id: &str) -> Option<RewindCapability> {
        self.rewinds.get(session_id).cloned()
    }

    pub(crate) fn set_forks(&mut self, forks: HashMap<String, ForkHistory>) {
        self.forks = Some(forks);
    }

    pub(crate) fn knows_forks(&self) -> bool {
        self.forks.is_some()
    }

    pub(crate) fn fork_capability(&self, session_id: &str) -> Option<ForkCapability> {
        let history = match self.forks.as_ref()?.get(&self.agent(session_id))? {
            ForkHistory::Verbatim => vec![ForkHistory::Verbatim, ForkHistory::Context],
            only => vec![only.clone()],
        };
        Some(ForkCapability::carrying(history))
    }

    /// Only a worktree made here reads past its repository: a branch with no `upstream` beside it
    /// reads as one tracking nothing, which holds for a new one.
    fn describe_made(&self, row: &Value, summed: &mut SessionInfo) {
        let Some(place) = row["workspaceId"]
            .as_str()
            .filter(|_| self.managed.contains(&summed.id))
            .and_then(|id| self.places.get(id))
        else {
            return;
        };
        let Some(checkout) = &mut summed.uniji.checkout else {
            return;
        };
        checkout.branch.clone_from(&place.branch);
        checkout.worktree = Some(WorktreeKind::Managed);
        checkout.main_checkout = self
            .places
            .values()
            .find(|main| main.main && main.repo_id == place.repo_id)
            .and_then(|main| main.path.to_str().map(ToString::to_string));
    }

    pub(crate) fn manage(&mut self, session_id: &str) {
        self.managed.insert(session_id.to_string());
    }

    pub(crate) fn hide(&mut self, session_id: &str) {
        self.provisional.insert(session_id.to_string());
    }

    pub(crate) fn reveal(&mut self, session_id: &str) {
        self.provisional.remove(session_id);
    }

    /// Where a chat runs, as its row says it.
    pub(crate) fn directory(&self, session_id: &str) -> Option<PathBuf> {
        summary(self.rows.get(session_id)?, &self.names, &self.places)?.cwd
    }

    /// The chat's agent, empty for one not listed.
    pub(crate) fn agent(&self, session_id: &str) -> String {
        let row = self.rows.get(session_id);
        let agent = row.and_then(|row| row["agent"].as_str());
        agent.unwrap_or_default().to_string()
    }

    pub(crate) fn asked_behind(&self, session_id: &str) -> bool {
        self.asked_behind.contains(session_id)
    }

    pub(crate) fn set_asked_behind(&mut self, session_id: &str, behind: bool) {
        if behind {
            self.asked_behind.insert(session_id.to_string());
        } else {
            self.asked_behind.remove(session_id);
        }
    }

    pub(crate) fn forget_usage(&mut self, session_id: &str) {
        self.usages.remove(session_id);
    }

    pub(crate) fn usage(&self, session_id: &str) -> Option<SessionUsage> {
        self.usages.get(session_id).cloned()
    }

    pub(crate) fn measure(&mut self, session_id: &str, usage: SessionUsage) {
        self.usages.insert(session_id.to_string(), usage);
    }

    /// `None` for a chat that is no fork, one that inherited nothing, and one not followed yet.
    pub(crate) fn fork_point(&self, session_id: &str) -> Option<&str> {
        self.fork_points.get(session_id).map(String::as_str)
    }

    pub(crate) fn set_fork_point(&mut self, session_id: &str, message_id: String) {
        self.fork_points.insert(session_id.to_string(), message_id);
    }

    pub(crate) fn take_tabs(&mut self, frame: &Value) {
        if let Some(held) = &mut self.tabs {
            held.apply(frame);
            return;
        }
        let mut tabs = Tabs::default();
        if tabs.apply(frame) {
            self.tabs = Some(tabs);
        }
    }

    pub(crate) fn set_marks(&mut self, marks: Marks) {
        self.marks = Some(marks);
    }

    pub(crate) fn acknowledge(&mut self, session_id: &str, turn_end: u64) {
        if let Some(marks) = &mut self.marks {
            marks.acknowledge(session_id, turn_end);
        }
    }

    /// The turn end reading `session_id` now acknowledges, `None` when nothing in it is unread. A
    /// quiet run after an unread reply is read with it.
    pub(crate) fn read_through(&self, session_id: &str) -> Option<u64> {
        let since = self.unread(self.rows.get(session_id)?)?;
        let judged = self.heard.get(session_id).map(|heard| heard.judged);
        Some(since.max(judged.unwrap_or_default()))
    }

    fn unread(&self, row: &Value) -> Option<u64> {
        let id = row["sessionId"].as_str()?;
        let turn_end = if self.bots.is_home(id) {
            self.heard.get(id)?.spoke?
        } else {
            (row["status"] == "idle").then(|| row["statusStartedAt"].as_u64())??
        };
        (!self.marks.as_ref()?.has_read(id, turn_end)).then_some(turn_end)
    }

    /// Queues each home chat's run that ended unread, and forgets what a rewind took back.
    fn note_ended(&mut self) {
        let Some(marks) = &self.marks else {
            return;
        };
        for (id, row) in &self.rows {
            if !self.bots.is_home(id) || state(row) != SessionState::Idle {
                continue;
            }
            let heard = self.heard.entry(id.clone()).or_default();
            let turn_end = row["statusStartedAt"].as_u64().unwrap_or_default();
            if turn_end < heard.latest {
                *heard = Heard {
                    rewinds: heard.rewinds + 1,
                    ..Heard::default()
                };
            }
            if turn_end > heard.latest {
                heard.latest = turn_end;
                if !marks.has_read(id, turn_end) {
                    self.ended.push(Ended {
                        session_id: id.clone(),
                        turn_end,
                        rewinds: heard.rewinds,
                    });
                }
            }
        }
    }

    pub(crate) fn take_ended(&mut self) -> Vec<Ended> {
        self.note_ended();
        std::mem::take(&mut self.ended)
    }

    /// Takes a run's reading, in whatever order the readings come.
    pub(crate) fn judged(&mut self, ended: &Ended, quiet: bool) {
        let Some(heard) = self
            .heard
            .get_mut(&ended.session_id)
            .filter(|heard| heard.rewinds == ended.rewinds)
        else {
            return;
        };
        heard.judged = heard.judged.max(ended.turn_end);
        if !quiet {
            heard.spoke = heard.spoke.max(Some(ended.turn_end));
        }
    }

    /// When a home chat's latest run ended, `None` for any other chat.
    pub(crate) fn latest_end(&self, session_id: &str) -> Option<u64> {
        self.heard.get(session_id).map(|heard| heard.latest)
    }

    pub(crate) fn woken(&self) -> Arc<Notify> {
        Arc::clone(&self.woken)
    }

    /// Whether a chat is one Orca shows: it has a tab, its agent runs, or it is a bot's home.
    fn lists(&self, id: &str, row: &Value) -> bool {
        if self.provisional.contains(id) {
            return false;
        }
        let Some(tabs) = &self.tabs else {
            return true;
        };
        row["hostExecutionOwned"] == true
            || self.bots.is_home(id)
            || tabs.shows(id, row["workspaceId"].as_str())
    }

    fn listed(&self) -> impl Iterator<Item = &Value> {
        self.rows
            .iter()
            .filter(|(id, row)| self.lists(id, row))
            .map(|(_, row)| row)
    }

    pub(crate) fn has_no_tab_in(&self, session_id: &str, census: &Value) -> bool {
        let mut tabs = Tabs::default();
        tabs.apply(&json!({"type": "snapshots", "snapshots": census["snapshots"]}));
        !self.bots.is_home(session_id)
            && !tabs.shows(session_id, self.workspace(session_id).as_deref())
    }

    /// The chat's name, when a person gave it.
    pub(crate) fn persons_name(&self, session_id: &str) -> Option<String> {
        let row = self.rows.get(session_id)?;
        let name = row["conversationName"].as_str()?;
        let generated = self
            .generated
            .get(session_id)
            .is_some_and(|sent| sent.contains(name));
        (row["conversationNameSource"] == "user" && !generated).then(|| name.to_string())
    }

    pub(crate) fn wrote_generated_title(&mut self, session_id: &str, title: &str) {
        let sent = self.generated.entry(session_id.to_string()).or_default();
        sent.insert(title.to_string());
    }

    pub(crate) fn drop_readings(&mut self, session_id: &str) {
        self.steers.remove(session_id);
        self.rewinds.remove(session_id);
        self.usages.remove(session_id);
        self.fork_points.remove(session_id);
        self.asked_behind.remove(session_id);
        self.generated.remove(session_id);
        self.heard.remove(session_id);
    }

    pub(crate) fn set_bots(&mut self, bots: Roster) {
        self.bots = bots;
    }

    pub(crate) fn bots(&self) -> &Roster {
        &self.bots
    }

    /// Makes `change`, then answers each row it added or altered, and the id of each it dropped.
    fn changed(&mut self, change: impl FnOnce(&mut Self)) -> (Vec<SessionInfo>, Vec<String>) {
        let mut before = self.by_id();
        change(self);
        self.note_ended();
        if !self.ended.is_empty() {
            self.woken.notify_one();
        }
        let changed = self
            .by_id()
            .into_iter()
            .filter(|(id, row)| before.remove(id).as_ref() != Some(row))
            .map(|(_, row)| row)
            .collect();
        (changed, before.into_keys().collect())
    }

    fn by_id(&self) -> BTreeMap<String, SessionInfo> {
        self.summaries()
            .into_iter()
            .map(|row| (row.id.clone(), row))
            .collect()
    }

    pub(crate) fn contains(&self, session_id: &str) -> bool {
        self.rows
            .get(session_id)
            .is_some_and(|row| self.lists(session_id, row))
    }

    pub(crate) fn ids(&self) -> Vec<String> {
        self.rows.keys().cloned().collect()
    }

    pub(crate) fn agents(&self) -> BTreeSet<String> {
        self.rows
            .values()
            .filter_map(|row| row["agent"].as_str().map(ToString::to_string))
            .collect()
    }

    pub(crate) fn summaries(&self) -> Vec<SessionInfo> {
        self.listed()
            .filter_map(|row| {
                let mut summed = summary(row, &self.names, &self.places)?;
                summed.uniji.unread_since = self.unread(row);
                self.describe_made(row, &mut summed);
                Some(summed)
            })
            .map(|mut row| {
                row.uniji.capabilities.steer =
                    self.takes_steer(&row.id).then_some(SteerCapability {});
                row.uniji.capabilities.rewind = self.rewind_capability(&row.id);
                row.uniji.capabilities.fork = self.fork_capability(&row.id);
                row.uniji.usage = self.usage(&row.id);
                if let Some(origin) = &mut row.uniji.origin {
                    origin.through_message_id = self.fork_point(&row.id).map(ToString::to_string);
                }
                row.uniji.needs_user = needs_user(None, self.asked_behind(&row.id));
                self.bots.dress(&mut row);
                row
            })
            .collect()
    }
}

/// Makes `change` and sends each row it moved.
pub(crate) fn publish(sessions: &ListFeed<Sessions>, change: impl FnOnce(&mut Sessions)) {
    publish_in(&mut sessions.lock(), change);
}

pub(crate) fn publish_in(sessions: &mut Listed<'_, Sessions>, change: impl FnOnce(&mut Sessions)) {
    let (changed, dropped) = sessions.changed(change);
    for session in changed {
        sessions.send_changed(session);
    }
    for session_id in dropped {
        sessions.send_deleted(session_id);
    }
}

fn rows(sessions: &Value) -> BTreeMap<String, Value> {
    sessions
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| Some((row["sessionId"].as_str()?.to_string(), row.clone())))
        .collect()
}

/// `working` and `attention` are a turn; the rest is idle, since the host owns the agent.
fn state(row: &Value) -> SessionState {
    match row["status"].as_str() {
        Some("working") => SessionState::Running,
        Some("attention") => SessionState::RequiresAction,
        _ => SessionState::Idle,
    }
}

fn title(row: &Value, names: &HashMap<String, String>) -> String {
    row["conversationName"]
        .as_str()
        .or_else(|| names.get(row["sessionId"].as_str()?).map(String::as_str))
        .or_else(|| uniji_server::headline::first_line(row["latestPrompt"].as_str()?))
        .unwrap_or_default()
        .to_string()
}

pub(crate) fn prompt_capabilities() -> PromptCapabilities {
    PromptCapabilities::new().image(PromptImageCapabilities::new())
}

/// The row's background work still running, sub-agents included; `None` at none.
fn running_tasks(tasks: &Value) -> Option<u32> {
    let running = tasks
        .as_array()?
        .iter()
        .filter(|task| !matches!(task["state"].as_str(), Some("done" | "idle")))
        .count();
    u32::try_from(running).ok().filter(|&running| running > 0)
}

/// Orca collapses the reply to one line, so a fence opening it leaves a client an empty code block.
fn preview(row: &Value) -> Option<String> {
    let said = row["lastAssistantMessage"].as_str()?;
    let line = uniji_server::headline::first_line(said).map_or_else(
        || {
            said.replace("```", "")
                .replace("~~~", "")
                .trim()
                .to_string()
        },
        ToString::to_string,
    );
    (!line.is_empty()).then_some(line)
}

/// A row grants image prompts and cancel, and `summaries` adds what the chat's options and its
/// agent grant.
fn summary(
    row: &Value,
    names: &HashMap<String, String>,
    places: &HashMap<String, Place>,
) -> Option<SessionInfo> {
    let id = row["sessionId"].as_str().filter(|id| !id.is_empty())?;
    let agent = row["agent"].as_str()?;
    let updated_at = row["updatedAt"].as_u64();
    let created_at = row["statusStartedAt"].as_u64().or(updated_at)?;
    let place = row["workspaceId"].as_str().and_then(|id| places.get(id));
    let cwd = row["launchDirectory"]
        .as_str()
        .map(PathBuf::from)
        .or_else(|| place.map(|place| place.path.clone()));
    let checkout = place
        .filter(|place| place.git)
        .and_then(|place| Checkout::of(None, place.repo.clone()));
    let summed = SessionInfo {
        id: id.to_string(),
        title: title(row, names),
        cwd,
        updated_at: updated_at.map(uniji_server::rfc3339_from_millis),
        additional_directories: Vec::new(),
        archived: Some(false),
        uniji: SessionInfoMeta {
            adapter: agent.to_string(),
            created_at,
            checkout,
            state: Some(state(row)),
            headline: preview(row),
            capabilities: SessionInfoCapabilities {
                cancel: Some(CancelCapability {}),
                ..SessionInfoCapabilities::default()
            },
            prompt_capabilities: Box::new(prompt_capabilities()),
            agent_session_id: row["providerSession"]["id"]
                .as_str()
                .map(ToString::to_string),
            background: running_tasks(&row["backgroundTasks"]),
            unattended: row["keepRunningOnClose"] == true,
            ..SessionInfoMeta::default()
        },
        extensions: serde_json::Map::new(),
    };
    let source = row["forkedFrom"]["sessionId"]
        .as_str()
        .map(SessionOrigin::forked);
    Some(uniji_server::origin::starts_under(summed, source))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recorded() -> Vec<Value> {
        let host: Value =
            serde_json::from_str(include_str!("../tests/fixtures/host.json")).expect("fixture");
        host["sessionFrames"].as_array().expect("frames").clone()
    }

    fn folded(frames: &[Value]) -> Sessions {
        let mut sessions = Sessions::default();
        for frame in frames {
            sessions.apply(frame);
        }
        sessions
    }

    #[test]
    fn the_recorded_stream_lists_the_bots_chat() {
        let rows = folded(&recorded()).summaries();

        let [row] = rows.as_slice() else {
            panic!("one session: {rows:?}");
        };
        assert_eq!(row.title, "Home");
        assert_eq!(row.uniji.adapter, "claude");
        assert_eq!(row.uniji.state, Some(SessionState::Idle));
        assert!(
            row.uniji.unattended,
            "a bot's home chat keeps running unwatched"
        );
    }

    #[test]
    fn running_background_tasks_are_counted_until_a_row_drops_them() {
        let mut sessions = folded(&recorded());
        let mut row = json!({"sessionId": "s2", "workspaceId": "wt:2", "agent": "claude",
        "status": "idle", "latestPrompt": "Go", "updatedAt": 1,
        "backgroundTasks": [
            {"id": "a", "kind": "agent", "state": "working"},
            {"id": "b", "kind": "command"},
            {"id": "c", "kind": "monitor", "state": "monitoring"},
            {"id": "d", "kind": "command", "state": "done"},
            {"id": "e", "kind": "agent", "state": "idle"},
        ]});
        let count = |sessions: &Sessions| {
            let rows = sessions.summaries();
            let row = rows.iter().find(|row| row.id == "s2").expect("s2");
            row.uniji.background
        };
        sessions.apply(&json!({"type": "status", "session": row}));
        assert_eq!(count(&sessions), Some(3));

        row.as_object_mut()
            .expect("a row")
            .remove("backgroundTasks");
        sessions.apply(&json!({"type": "status", "session": row}));
        assert_eq!(count(&sessions), None);
    }

    fn home_after(turn_end: Option<u64>) -> Sessions {
        let mut sessions = Sessions::default();
        sessions.set_marks(
            Marks::read(&json!({"marks": {"acknowledgedAgentsByPaneKey": {}}})).expect("marks"),
        );
        sessions.set_bots(Roster::read(&json!({"bots": [
            {"id": "b", "name": "Scout", "chatSessionId": "home"}]})));
        run_ends(&mut sessions, turn_end);
        sessions
    }

    fn run_ends(sessions: &mut Sessions, turn_end: Option<u64>) {
        sessions.changed(|rows| {
            rows.apply(&json!({"type": "status", "session": {"sessionId": "home",
                "agent": "claude", "status": "idle", "statusStartedAt": turn_end}}));
        });
    }

    fn judge_all(sessions: &mut Sessions, quiet: bool) {
        for ended in sessions.take_ended() {
            sessions.judged(&ended, quiet);
        }
    }

    fn unread_home(sessions: &Sessions) -> Option<u64> {
        sessions.unread(&sessions.rows["home"])
    }

    #[test]
    fn reading_an_unread_reply_covers_the_quiet_runs_behind_it() {
        let mut sessions = home_after(Some(10));
        judge_all(&mut sessions, false);
        run_ends(&mut sessions, Some(20));
        assert_eq!(sessions.read_through("home"), Some(10), "20 is not judged");
        judge_all(&mut sessions, true);

        assert_eq!(unread_home(&sessions), Some(10));
        assert_eq!(sessions.read_through("home"), Some(20));
    }

    #[test]
    fn readings_that_come_out_of_order_keep_the_latest_reply() {
        let mut sessions = home_after(Some(10));
        run_ends(&mut sessions, Some(20));
        let ended = sessions.take_ended();
        let [first, second] = ended.as_slice() else {
            panic!("two runs");
        };
        sessions.judged(second, true);
        assert_eq!(unread_home(&sessions), None);
        sessions.judged(first, false);

        assert_eq!(unread_home(&sessions), Some(10));
        assert_eq!(sessions.read_through("home"), Some(20));
    }

    #[test]
    fn a_rewound_reply_never_comes_back_unread() {
        for back_to in [Some(10), None] {
            let mut sessions = home_after(Some(10));
            judge_all(&mut sessions, true);
            run_ends(&mut sessions, Some(20));
            judge_all(&mut sessions, false);
            run_ends(&mut sessions, Some(30));
            let late = sessions.take_ended();

            run_ends(&mut sessions, back_to);
            judge_all(&mut sessions, true);
            run_ends(&mut sessions, Some(40));
            sessions.judged(&late[0], false);
            judge_all(&mut sessions, true);

            assert_eq!(unread_home(&sessions), None, "{back_to:?}");
        }
    }

    #[test]
    fn a_status_adds_a_row_and_removed_drops_it() {
        let mut sessions = folded(&recorded());
        sessions.apply(&json!({"type": "status", "session": {
            "sessionId": "s2", "workspaceId": "wt:2", "agent": "codex", "status": "working",
            "latestPrompt": "Run the tests\nthen report", "updatedAt": 1_797_505_070_600_u64,
        }}));
        let added = sessions.summaries();
        assert_eq!(added.len(), 2);
        let s2 = added.iter().find(|row| row.id == "s2").expect("s2");
        assert_eq!(s2.title, "Run the tests");
        assert_eq!(s2.uniji.state, Some(SessionState::Running));

        sessions.apply(&json!({"type": "removed", "sessionIds": ["s2"]}));
        assert!(!sessions.contains("s2"));
    }

    #[test]
    fn a_naming_snapshot_keeps_the_rows() {
        let mut sessions = folded(&recorded());
        sessions.apply(&json!({"type": "snapshot", "sessions": [], "namingActiveSessionIds": []}));

        assert_eq!(sessions.summaries().len(), 1);
    }

    #[test]
    fn only_the_snapshot_without_naming_fields_is_the_rows() {
        let frames = recorded();
        let rows: Vec<bool> = frames.iter().map(is_rows_snapshot).collect();

        assert_eq!(rows, [false, false, true]);
    }

    #[test]
    fn an_unnamed_row_takes_the_snapshots_name() {
        let mut sessions = Sessions::default();
        sessions.apply(&json!({"type": "snapshot", "sessions": [],
            "conversationNames": [{"sessionId": "s3", "conversationName": "Named"}]}));
        sessions.apply(&json!({"type": "status", "session": {
            "sessionId": "s3", "agent": "claude", "status": null, "latestPrompt": "",
            "updatedAt": 1}}));

        assert_eq!(sessions.summaries()[0].title, "Named");
    }
}
