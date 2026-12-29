//! The session list as the client reads it: the merge's rows filed in
//! sections, narrowed by a query, and what a row says.

use std::collections::{BTreeSet, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

use uniji_client::merge::{
    BackendId, Capability, LinkState, ListState, Merge, MergedSession, SessionKey,
};
use uniji_protocol::account::Account;
use uniji_protocol::initialize::AgentCapabilitiesExt as _;
use uniji_protocol::session::{SessionInfo, SessionMark, SessionState};

use crate::LOCAL;
use crate::markdown;
use crate::new_session::Backend;
use crate::text::Ink;

/// A backend whose link is down, or a server it relays that is not live.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Down {
    /// The backend, as the merge names it.
    pub backend: BackendId,
    /// The name of the server the backend relays, when it is that one that is down.
    pub relayed: Option<String>,
    /// The agents that relayed server runs; none for a backend.
    pub agents: Vec<String>,
    /// Why, when the link did not end in order.
    pub reason: Option<String>,
    /// The merge is dialling it again.
    pub reconnecting: bool,
    /// It is being dialled again after it said it was stopping.
    pub restarting: bool,
    /// It is closed, and nothing is wrong: no line names it.
    pub away: bool,
}

impl Down {
    /// What a person is shown for it.
    pub fn name(&self) -> &str {
        self.relayed.as_deref().unwrap_or(&self.backend.0)
    }

    fn holds(&self, row: &MergedSession) -> bool {
        self.backend == row.key.backend
            && (self.relayed.is_none() || self.agents.contains(&row.info.uniji.adapter))
    }
}

/// What a prompt kept on a row drawn as last known says: the server it waits for.
pub(crate) fn unreached_words(down: &[Down], row: &MergedSession) -> String {
    let server = down
        .iter()
        .find(|down| down.holds(row))
        .map_or(row.key.backend.0.as_str(), Down::name);
    format!("{server} is not reached: send once it is")
}

/// What the merge reads at one instant.
#[derive(Debug, Clone, PartialEq)]
pub struct Reading {
    /// Loading until any backend has answered, and failed once every one has.
    pub list: ListState,
    /// The backends whose link is down, in declared order.
    pub down: Vec<Down>,
    /// When it was read, in Unix epoch milliseconds: what a row's age counts to.
    pub now: u64,
    /// What each backend offers a new session, in declared order.
    pub backends: Vec<Backend>,
    /// The sessions whose backend archives and unarchives them.
    pub archivable: HashSet<SessionKey>,
    /// The sessions whose backend deletes them.
    pub deletable: HashSet<SessionKey>,
    /// The sessions whose backend takes the dismissal of a request.
    pub dismissable: HashSet<SessionKey>,
    /// Every backend's accounts, or `None` while no backend advertises them.
    pub accounts: Option<Vec<Account>>,
    /// The backends that list a directory, which an `@` path completes from.
    pub browsable: HashSet<BackendId>,
    /// The local daemon runs other agents than the configuration declares.
    pub unapplied: bool,
}

impl Default for Reading {
    fn default() -> Self {
        Self {
            list: ListState::Loading,
            down: Vec::new(),
            now: 0,
            backends: Vec::new(),
            archivable: HashSet::new(),
            deletable: HashSet::new(),
            dismissable: HashSet::new(),
            accounts: None,
            browsable: HashSet::new(),
            unapplied: false,
        }
    }
}

impl Reading {
    /// Reads `merge` as it stands, on this machine's clock.
    pub fn of(merge: &Merge) -> Self {
        let down = merge
            .down()
            .into_iter()
            .map(|missing| {
                let (reason, reconnecting, restarting) = match missing.link {
                    LinkState::Reconnecting { reason } => (reason, true, false),
                    LinkState::Restarting { .. } => (None, true, true),
                    LinkState::Down { reason } => (reason, false, false),
                    _ => (None, false, false),
                };
                Down {
                    backend: missing.backend,
                    relayed: missing.relayed,
                    agents: missing.agents,
                    reason,
                    reconnecting,
                    restarting,
                    away: missing.away,
                }
            })
            .collect();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| {
                u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
            });
        let list = merge.list();
        let offering = |capability| {
            let rows = match &list {
                ListState::Loaded(rows) => rows.as_slice(),
                _ => &[],
            };
            rows.iter()
                .filter(|row| merge.offers(&row.key, capability))
                .map(|row| row.key.clone())
                .collect()
        };
        let archivable = offering(Capability::Archive);
        let deletable = offering(Capability::Delete);
        let dismissable = offering(Capability::DismissAttention);
        let browsable = merge
            .backends()
            .into_iter()
            .filter(|backend| {
                merge
                    .initialized(backend)
                    .is_some_and(|answered| answered.capabilities.directories())
            })
            .collect();
        Self {
            list,
            down,
            now,
            backends: Backend::of(merge),
            archivable,
            deletable,
            dismissable,
            accounts: merge.accounts(),
            browsable,
            unapplied: false,
        }
    }

    /// The rows read so far, archived ones included: none until a backend has answered.
    pub fn rows(&self) -> &[MergedSession] {
        match &self.list {
            ListState::Loaded(rows) => rows,
            _ => &[],
        }
    }

    /// How many sessions need their reader, wherever a mark files them.
    pub fn waiting(&self) -> usize {
        self.asking(Section::NeedsYou, None)
    }

    /// How many sessions other than `open` ask `asked` of their reader,
    /// wherever a mark files them.
    pub fn asking(&self, asked: Section, open: Option<&SessionKey>) -> usize {
        self.rows()
            .iter()
            .filter(|row| Some(&row.key) != open)
            .filter(|row| !archived(&row.info) && asks(&row.info) == asked)
            .count()
    }
}

/// A section of the list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Section {
    /// What a person pinned, whatever it asks.
    Pinned,
    /// Blocked on a person.
    NeedsYou,
    /// A turn or background work is running.
    Working,
    /// A turn ended that no client has read.
    Unread,
    /// Nothing asked, nothing running.
    Idle,
    /// What a person set aside, until it is blocked on them.
    SetAside,
    /// Closed and filed away, and listed only when asked for.
    Archived,
}

impl Section {
    /// Every section, in the order the list draws them.
    pub const ORDER: [Self; 7] = [
        Self::Pinned,
        Self::NeedsYou,
        Self::Working,
        Self::Unread,
        Self::Idle,
        Self::SetAside,
        Self::Archived,
    ];

    /// The words of its header.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Pinned => "Pinned",
            Self::NeedsYou => "Needs you",
            Self::Working => "Working",
            Self::Unread => "Unread",
            Self::Idle => "Idle",
            Self::SetAside => "Set Aside",
            Self::Archived => "Archived",
        }
    }

    const fn word(self) -> &'static str {
        match self {
            Self::Pinned => "pinned",
            Self::NeedsYou => "needs you",
            Self::Working => "working",
            Self::Unread => "unread",
            Self::Idle => "idle",
            Self::SetAside => "set aside",
            Self::Archived => "archived",
        }
    }
}

pub(crate) fn archived(info: &SessionInfo) -> bool {
    info.uniji.archived_at.is_some()
}

/// What a session asks of its reader, whatever its mark: *Needs you*,
/// *Working*, *Unread* or *Idle*, by the first rule that matches. A session
/// set aside awaiting a person asks nothing until a request blocks it.
pub fn asks(info: &SessionInfo) -> Section {
    let meta = &info.uniji;
    let awaited = meta.needs_user.is_some() && meta.mark != SessionMark::SetAside;
    match info.status() {
        SessionState::RequiresAction => Section::NeedsYou,
        SessionState::Running => Section::Working,
        SessionState::Idle | SessionState::Asleep if awaited => Section::NeedsYou,
        SessionState::Idle if meta.background.unwrap_or(0) > 0 => Section::Working,
        _ if meta.unread_since.is_some() => Section::Unread,
        _ => Section::Idle,
    }
}

/// The section a session is filed in: the archive, where its mark places it,
/// or what it asks.
pub fn section(info: &SessionInfo) -> Section {
    if archived(info) {
        return Section::Archived;
    }
    match (&info.uniji.mark, asks(info)) {
        (SessionMark::Pinned, _) => Section::Pinned,
        (SessionMark::SetAside, asked) if asked != Section::NeedsYou => Section::SetAside,
        (_, asked) => asked,
    }
}

/// A drawn section and the rows under its header, most recent first.
#[derive(Debug, Clone, PartialEq)]
pub struct Filed<'a> {
    /// The header these rows are drawn under.
    pub section: Section,
    /// Most recent first; an archived row counts from its archiving.
    pub rows: Vec<&'a MergedSession>,
}

/// Files `rows` into the sections the list draws, keeping only those whose
/// title or working directory holds `query`, whatever its case. A blank query
/// keeps every row. A section with no row is left out, and the archive is
/// listed only when `archive` asks for it, empty or not.
pub fn file<'a>(rows: &'a [MergedSession], query: &str, archive: bool) -> Vec<Filed<'a>> {
    let query = query.trim().to_lowercase();
    Section::ORDER
        .into_iter()
        .filter(|&listed| archive || listed != Section::Archived)
        .filter_map(|listed| {
            let mut filed: Vec<&MergedSession> = rows
                .iter()
                .filter(|row| section(&row.info) == listed && matches(&row.info, &query))
                .collect();
            filed.sort_by(|a, b| {
                recency(&b.info)
                    .cmp(&recency(&a.info))
                    .then_with(|| a.info.id.cmp(&b.info.id))
            });
            (!filed.is_empty() || listed == Section::Archived).then_some(Filed {
                section: listed,
                rows: filed,
            })
        })
        .collect()
}

fn matches(info: &SessionInfo, query: &str) -> bool {
    query.is_empty()
        || info.title.to_lowercase().contains(query)
        || info
            .cwd
            .as_ref()
            .is_some_and(|cwd| cwd.to_string_lossy().to_lowercase().contains(query))
}

/// An archived session counts from its archiving, any other from its last
/// activity, and one with no activity from its creation, which also breaks a tie.
fn recency(info: &SessionInfo) -> (u64, u64) {
    let meta = &info.uniji;
    let since = meta
        .archived_at
        .or_else(|| updated_at(info))
        .unwrap_or(meta.created_at);
    (since, meta.created_at)
}

fn updated_at(info: &SessionInfo) -> Option<u64> {
    let at: jiff::Timestamp = info.updated_at.as_deref()?.parse().ok()?;
    u64::try_from(at.as_millisecond()).ok()
}

const MINUTE: u64 = 60_000;

/// The largest whole unit that fits, never rounded up, and `now` under a
/// minute or for a stamp ahead of the clock.
pub(crate) fn age(info: &SessionInfo, now: u64) -> String {
    let minutes = now.saturating_sub(recency(info).0) / MINUTE;
    [(10_080, 'w'), (1_440, 'd'), (60, 'h'), (1, 'm')]
        .into_iter()
        .find(|(unit, _)| minutes >= *unit)
        .map_or_else(
            || "now".to_string(),
            |(unit, letter)| format!("{}{letter}", minutes / unit),
        )
}

/// Which words a row needs to tell it from the rows around it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Marks {
    adapter: bool,
    backend: bool,
}

impl Marks {
    /// An adapter or a backend is named once the rows hold two of them.
    pub(crate) fn among<'a>(rows: impl Iterator<Item = &'a MergedSession> + Clone) -> Self {
        let adapters: BTreeSet<&str> = rows
            .clone()
            .map(|row| row.info.uniji.adapter.as_str())
            .collect();
        let backends: BTreeSet<&BackendId> = rows.map(|row| &row.key.backend).collect();
        Self {
            adapter: adapters.len() > 1,
            backend: backends.len() > 1,
        }
    }
}

/// Where the session is: its backend and its adapter when `marks` asks for
/// them, then its repository, else its working directory's last component,
/// else its adapter.
pub(crate) fn place(row: &MergedSession, marks: Marks) -> Vec<String> {
    let info = &row.info;
    let checkout = info.repo().map(ToString::to_string).or_else(|| {
        info.cwd
            .as_ref()
            .and_then(|cwd| cwd.file_name())
            .map(|tail| tail.to_string_lossy().into_owned())
    });
    let mut said = Vec::new();
    if marks.backend {
        said.push(row.key.backend.to_string());
    }
    if marks.adapter || checkout.is_none() {
        said.push(info.uniji.adapter.clone());
    }
    said.extend(checkout);
    said
}

/// The state a row's section header does not already say: what a marked
/// session asks, and that no agent stands behind it.
pub(crate) fn state_words(info: &SessionInfo, filed: Section) -> Vec<String> {
    let mut said = Vec::new();
    if filed == Section::Archived {
        return said;
    }
    if matches!(filed, Section::Pinned | Section::SetAside) {
        said.push(asks(info).word().to_string());
    }
    match info.status() {
        SessionState::Asleep => said.push("asleep".to_string()),
        SessionState::Other(word) => said.push(word.clone()),
        _ => {}
    }
    said
}

/// How the last turn ended, when it did not end well. A running or blocked
/// session says none: its error is the turn before's.
pub(crate) fn outcome(info: &SessionInfo) -> Option<&'static str> {
    match info.status() {
        SessionState::Lost => Some("agent exited"),
        SessionState::Idle | SessionState::Asleep if info.uniji.last_error.is_some() => {
            Some("failed")
        }
        _ => None,
    }
}

/// What the session is doing: its open background work, then what it waits on
/// a person for, else its headline's first line, read as inline Markdown.
pub(crate) fn span(info: &SessionInfo) -> Vec<String> {
    let meta = &info.uniji;
    let resting = matches!(info.status(), SessionState::Idle | SessionState::Asleep);
    let mut said = Vec::new();
    if *info.status() == SessionState::Idle {
        said.extend(crate::background::Counts::of(meta).words());
    }
    let awaited = meta.needs_user.as_deref().filter(|_| resting);
    let headline = awaited
        .or(meta.headline.as_deref())
        .and_then(|words| words.lines().next())
        .map(str::trim)
        .filter(|line| !line.is_empty());
    said.extend(headline.map(|line| {
        markdown::inline(line, Ink::PROSE)
            .iter()
            .map(|run| run.text.as_str())
            .collect::<String>()
    }));
    said
}

pub(crate) fn waiting_words(waiting: usize) -> Option<String> {
    match waiting {
        0 => None,
        1 => Some("1 needs you".to_string()),
        several => Some(format!("{several} need you")),
    }
}

/// The links being dialled again: one or two by name, more by count. They are
/// restarting only when every one of them is.
pub(crate) fn reconnecting_words(down: &[Down]) -> Option<String> {
    let reconnecting: Vec<&Down> = down.iter().filter(|down| down.reconnecting).collect();
    let doing = if reconnecting.iter().all(|down| down.restarting) {
        "Restarting"
    } else {
        "Reconnecting to"
    };
    match reconnecting.as_slice() {
        [] => None,
        [one] => Some(format!("{doing} {}…", one.name())),
        [first, second] => Some(format!("{doing} {} and {}…", first.name(), second.name())),
        several => Some(format!("{doing} {} servers…", several.len())),
    }
}

/// That the local daemon has not applied the configuration, and what would.
pub(crate) fn unapplied_words(unapplied: bool) -> Option<String> {
    unapplied.then(|| {
        format!("{LOCAL}: agents differ from the configuration, restart the daemon to apply it")
    })
}

/// The links not dialled again: one with its reason, two by name, more by count.
pub(crate) fn down_words(down: &[Down]) -> Option<String> {
    let down: Vec<&Down> = down
        .iter()
        .filter(|down| !down.reconnecting && !down.away)
        .collect();
    match down.as_slice() {
        [] => None,
        [one] => Some(match &one.reason {
            Some(reason) => format!("{}: link down, {reason}", one.name()),
            None => format!("{}: link down", one.name()),
        }),
        [first, second] => Some(format!(
            "{} and {}: links down",
            first.name(),
            second.name()
        )),
        several => Some(format!("{} servers: links down", several.len())),
    }
}

/// One loop of *Next session that waits*: the sessions it has reached, which
/// it forgets once the list comes to the front.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Walk {
    visited: HashSet<SessionKey>,
}

impl Walk {
    /// Remembers `session` as reached in this loop.
    pub fn visit(&mut self, session: SessionKey) {
        self.visited.insert(session);
    }

    /// Ends the loop.
    pub fn forget(&mut self) {
        self.visited.clear();
    }

    /// The next session that waits, down `sections` from `current` and
    /// wrapping: one that needs the reader and has not been reached in this
    /// loop, else one that is unread and has not been, else the first that
    /// needs the reader or is unread. `None` when no other does.
    pub fn next(&self, current: Option<&SessionKey>, sections: &[Filed<'_>]) -> Option<SessionKey> {
        let ordered: Vec<&MergedSession> = sections
            .iter()
            .filter(|filed| filed.section != Section::Archived)
            .flat_map(|filed| filed.rows.iter().copied())
            .collect();
        let here = ordered.iter().position(|row| Some(&row.key) == current);
        let rotated: Vec<&MergedSession> = match here {
            Some(at) => ordered[at + 1..]
                .iter()
                .chain(&ordered[..at])
                .copied()
                .collect(),
            None => ordered,
        };
        let waits = |row: &&MergedSession, asked: Section| asks(&row.info) == asked;
        let fresh = |row: &&MergedSession| !self.visited.contains(&row.key);
        [Section::NeedsYou, Section::Unread]
            .into_iter()
            .find_map(|asked| rotated.iter().find(|row| waits(row, asked) && fresh(row)))
            .or_else(|| {
                rotated
                    .iter()
                    .find(|row| waits(row, Section::NeedsYou) || waits(row, Section::Unread))
            })
            .map(|row| row.key.clone())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use serde_json::{Value, json};
    use uniji_client::merge::SessionKey;

    use super::*;

    const NOW: u64 = 1_800_000_000_000;

    pub(crate) fn row(id: &str, meta: &Value) -> MergedSession {
        row_on("local", id, None, meta)
    }

    fn row_on(backend: &str, id: &str, cwd: Option<&str>, meta: &Value) -> MergedSession {
        let mut session = json!({
            "agent": "claude",
            "createdAt": NOW - 90 * 24 * 60 * MINUTE,
            "state": "idle",
            "capabilities": {},
            "promptCapabilities": {},
            "lastError": null,
        });
        let mut updated_at = None;
        for (key, value) in meta.as_object().expect("an object") {
            if key == "updatedAt" {
                updated_at = value.as_u64().map(|ms| {
                    let at = jiff::Timestamp::from_millisecond(i64::try_from(ms).expect("fits"))
                        .expect("in range");
                    format!("{at:.3}")
                });
            } else {
                session[key] = value.clone();
            }
        }
        let info = serde_json::from_value(json!({
            "sessionId": id,
            "title": id,
            "cwd": cwd,
            "updatedAt": updated_at,
            "_meta": {"sh.uniji/session": session},
        }))
        .expect("a row decodes");
        MergedSession {
            key: SessionKey {
                backend: backend.into(),
                id: id.to_string(),
            },
            info,
            last_known: false,
        }
    }

    fn filed(rows: &[MergedSession], query: &str, archive: bool) -> Vec<(Section, Vec<String>)> {
        file(rows, query, archive)
            .into_iter()
            .map(|filed| {
                let ids = filed.rows.iter().map(|row| row.info.id.clone()).collect();
                (filed.section, ids)
            })
            .collect()
    }

    #[test]
    fn a_session_is_filed_by_the_first_rule_that_matches() {
        use Section::{Archived, Idle, NeedsYou, Pinned, SetAside, Unread, Working};
        for (meta, asked, filed) in [
            (json!({"state": "requires_action"}), NeedsYou, NeedsYou),
            (
                json!({"state": "requires_action", "background": 2}),
                NeedsYou,
                NeedsYou,
            ),
            (json!({"state": "running"}), Working, Working),
            (json!({"needsUser": "review it"}), NeedsYou, NeedsYou),
            (
                json!({"needsUser": "review it", "background": 1}),
                NeedsYou,
                NeedsYou,
            ),
            (
                json!({"state": "_sh.uniji/asleep", "needsUser": "review it"}),
                NeedsYou,
                NeedsYou,
            ),
            (json!({"background": 1}), Working, Working),
            (json!({"background": 0}), Idle, Idle),
            (json!({"unreadSince": NOW}), Unread, Unread),
            (
                json!({"state": "_sh.uniji/asleep", "unreadSince": NOW}),
                Unread,
                Unread,
            ),
            (json!({"state": "_sh.uniji/asleep"}), Idle, Idle),
            (json!({"state": "_sh.uniji/lost"}), Idle, Idle),
            (json!({"state": "napping"}), Idle, Idle),
            (json!({}), Idle, Idle),
            (json!({"mark": "starred"}), Idle, Idle),
            (json!({"mark": "pinned"}), Idle, Pinned),
            (
                json!({"mark": "pinned", "state": "requires_action"}),
                NeedsYou,
                Pinned,
            ),
            (
                json!({"mark": "set_aside", "state": "running"}),
                Working,
                SetAside,
            ),
            (
                json!({"mark": "set_aside", "needsUser": "review it"}),
                Idle,
                SetAside,
            ),
            (
                json!({"mark": "set_aside", "state": "requires_action"}),
                NeedsYou,
                NeedsYou,
            ),
            (
                json!({"archivedAt": NOW, "state": "_sh.uniji/asleep", "unreadSince": NOW}),
                Unread,
                Archived,
            ),
        ] {
            let info = row("s", &meta).info;
            assert_eq!(asks(&info), asked, "{meta}");
            assert_eq!(section(&info), filed, "{meta}");
        }
    }

    #[test]
    fn a_section_runs_most_recent_first_and_creation_breaks_a_tie() {
        let rows = [
            row("silent-old", &json!({"createdAt": NOW - 50 * MINUTE})),
            row("silent-new", &json!({"createdAt": NOW - 10 * MINUTE})),
            row(
                "old-but-active",
                &json!({"createdAt": NOW - 500 * MINUTE, "updatedAt": NOW - MINUTE}),
            ),
            row(
                "tied-older",
                &json!({"createdAt": NOW - 40 * MINUTE, "updatedAt": NOW - 20 * MINUTE}),
            ),
            row(
                "tied-newer",
                &json!({"createdAt": NOW - 30 * MINUTE, "updatedAt": NOW - 20 * MINUTE}),
            ),
        ];
        assert_eq!(
            filed(&rows, "", false),
            [(
                Section::Idle,
                [
                    "old-but-active",
                    "silent-new",
                    "tied-newer",
                    "tied-older",
                    "silent-old"
                ]
                .map(str::to_string)
                .to_vec()
            )]
        );
    }

    #[test]
    fn the_waiting_count_is_the_blocked_sessions_wherever_they_are_filed() {
        let rows = vec![
            row("blocked", &json!({"state": "requires_action"})),
            row(
                "pinned-blocked",
                &json!({"state": "requires_action", "mark": "pinned"}),
            ),
            row("awaited", &json!({"needsUser": "review it"})),
            row(
                "set-aside-awaited",
                &json!({"needsUser": "review it", "mark": "set_aside"}),
            ),
            row("waking", &json!({"background": 1})),
            row("unread", &json!({"unreadSince": NOW})),
            row(
                "archived",
                &json!({"archivedAt": NOW, "needsUser": "review it"}),
            ),
        ];
        let reading = Reading {
            list: ListState::Loaded(rows),
            ..Reading::default()
        };
        assert_eq!(reading.waiting(), 3);
        assert_eq!(waiting_words(3).as_deref(), Some("3 need you"));
        assert_eq!(waiting_words(1).as_deref(), Some("1 needs you"));
        assert_eq!(waiting_words(0), None);
    }

    #[test]
    fn an_age_is_the_largest_whole_unit_never_rounded_up() {
        let aged = |minutes: u64, seconds: u64| {
            let since = NOW - minutes * MINUTE - seconds * 1000;
            age(&row("s", &json!({"updatedAt": since})).info, NOW)
        };
        assert_eq!(aged(0, 59), "now");
        assert_eq!(aged(1, 0), "1m");
        assert_eq!(aged(59, 59), "59m");
        assert_eq!(aged(60, 0), "1h");
        assert_eq!(aged(23 * 60 + 59, 0), "23h");
        assert_eq!(aged(24 * 60, 0), "1d");
        assert_eq!(aged(7 * 24 * 60 - 1, 0), "6d");
        assert_eq!(aged(7 * 24 * 60, 0), "1w");
        assert_eq!(aged(100 * 24 * 60, 0), "14w");

        let ahead = row("s", &json!({"updatedAt": NOW + 5 * MINUTE})).info;
        assert_eq!(age(&ahead, NOW), "now");
        let silent = row("s", &json!({"createdAt": NOW - 3 * MINUTE})).info;
        assert_eq!(age(&silent, NOW), "3m");
        let closed = row(
            "s",
            &json!({"updatedAt": NOW - 500 * MINUTE, "archivedAt": NOW - 2 * MINUTE}),
        )
        .info;
        assert_eq!(age(&closed, NOW), "2m");
    }

    #[test]
    fn a_row_says_how_its_last_turn_ended_and_what_it_is_doing() {
        let said = |meta: Value| {
            let info = row("s", &meta).info;
            (outcome(&info), span(&info).join(" · "))
        };
        assert_eq!(said(json!({})), (None, String::new()));
        assert_eq!(
            said(json!({"headline": "cargo build\nand more"})),
            (None, "cargo build".to_string())
        );
        assert_eq!(
            said(json!({"headline": "allow `cargo nextest run` in **uniji**"})),
            (None, "allow cargo nextest run in uniji".to_string())
        );
        assert_eq!(
            said(json!({"lastError": "boom", "headline": "drafted"})),
            (Some("failed"), "drafted".to_string())
        );
        assert_eq!(
            said(json!({"state": "_sh.uniji/asleep", "lastError": "boom"})),
            (Some("failed"), String::new())
        );
        assert_eq!(
            said(json!({"state": "_sh.uniji/lost", "headline": "drafted"})),
            (Some("agent exited"), "drafted".to_string())
        );
        for mid_turn in ["running", "requires_action"] {
            assert_eq!(
                said(json!({"state": mid_turn, "lastError": "boom", "headline": "building"})),
                (None, "building".to_string())
            );
        }
        assert_eq!(
            said(json!({"background": 2, "headline": "drafted"})),
            (None, "2 running · drafted".to_string())
        );
        assert_eq!(
            said(json!({"background": 3, "backgroundPaused": 1, "headline": "drafted"})),
            (None, "2 running · 1 paused · drafted".to_string())
        );
        assert_eq!(
            said(json!({"background": 1, "backgroundPaused": 1})),
            (None, "1 paused".to_string())
        );
        assert_eq!(
            said(json!({"background": 2, "needsUser": "review it", "headline": "drafted"})),
            (None, "2 running · review it".to_string())
        );
        assert_eq!(
            said(json!({"state": "running", "background": 2, "needsUser": "stale"})),
            (None, String::new())
        );
    }

    #[test]
    fn a_marked_or_unbound_row_says_its_state_in_words() {
        let said = |meta: Value| {
            let info = row("s", &meta).info;
            state_words(&info, section(&info)).join(" · ")
        };
        assert_eq!(said(json!({})), "");
        assert_eq!(said(json!({"state": "running"})), "");
        assert_eq!(said(json!({"state": "_sh.uniji/asleep"})), "asleep");
        assert_eq!(said(json!({"state": "napping"})), "napping");
        assert_eq!(said(json!({"mark": "pinned"})), "idle");
        assert_eq!(
            said(json!({"mark": "pinned", "state": "requires_action"})),
            "needs you"
        );
        assert_eq!(
            said(json!({"mark": "set_aside", "state": "_sh.uniji/asleep", "unreadSince": NOW})),
            "unread · asleep"
        );
        assert_eq!(
            said(json!({"mark": "set_aside", "state": "running"})),
            "working"
        );
        assert_eq!(
            said(json!({"archivedAt": NOW, "state": "_sh.uniji/asleep"})),
            ""
        );
    }

    #[test]
    fn a_row_names_its_repository_then_its_directory_then_its_adapter() {
        let alone = Marks::default();
        let repo = row_on(
            "local",
            "a",
            Some("/work/task-slug"),
            &json!({"checkout": {"isGit": true, "repo": "uniji"}}),
        );
        let directory = row_on("local", "b", Some("/work/notes"), &json!({}));
        let neither = row("c", &json!({}));
        assert_eq!(place(&repo, alone), ["uniji"]);
        assert_eq!(place(&directory, alone), ["notes"]);
        assert_eq!(place(&neither, alone), ["claude"]);

        let one_adapter = [repo.clone(), directory.clone()];
        assert_eq!(Marks::among(one_adapter.iter()), alone);

        let codex = row_on("south", "d", Some("/work/site"), &json!({"agent": "codex"}));
        let mixed = [repo.clone(), codex.clone(), neither.clone()];
        let marks = Marks::among(mixed.iter());
        assert_eq!(place(&repo, marks), ["local", "claude", "uniji"]);
        assert_eq!(place(&codex, marks), ["south", "codex", "site"]);
        assert_eq!(place(&neither, marks), ["local", "claude"]);
    }

    #[test]
    fn a_query_keeps_the_rows_whose_title_or_directory_holds_it() {
        let rows = [
            row_on(
                "local",
                "Fix the Parser",
                Some("/work/uniji"),
                &json!({"state": "requires_action"}),
            ),
            row_on("local", "Release notes", Some("/work/Site"), &json!({})),
            row_on("local", "Site screenshots", None, &json!({})),
            row_on(
                "local",
                "Old parser spike",
                Some("/work/uniji"),
                &json!({"archivedAt": NOW}),
            ),
        ];
        let titles = |query: &str, archive: bool| filed(&rows, query, archive);
        let named = |ids: &[&str]| ids.iter().map(ToString::to_string).collect::<Vec<_>>();

        assert_eq!(
            titles("  PARSER ", true),
            [
                (Section::NeedsYou, named(&["Fix the Parser"])),
                (Section::Archived, named(&["Old parser spike"])),
            ]
        );
        assert_eq!(
            titles("site", false),
            [(Section::Idle, named(&["Release notes", "Site screenshots"]))]
        );
        assert_eq!(
            titles("uniji", false),
            [(Section::NeedsYou, named(&["Fix the Parser"]))]
        );
        assert_eq!(titles("   ", false).len(), 2);
        assert_eq!(titles("nothing holds this", false), []);
        assert_eq!(
            titles("nothing holds this", true),
            [(Section::Archived, Vec::new())]
        );
    }

    #[test]
    fn down_links_are_named_then_counted() {
        let down = |backend: &str, reason: Option<&str>| Down {
            backend: backend.into(),
            relayed: None,
            agents: Vec::new(),
            reason: reason.map(str::to_string),
            reconnecting: false,
            restarting: false,
            away: false,
        };
        assert_eq!(down_words(&[]), None);
        assert_eq!(
            down_words(&[down("north", Some("connection reset"))]).as_deref(),
            Some("north: link down, connection reset")
        );
        assert_eq!(
            down_words(&[down("north", None)]).as_deref(),
            Some("north: link down")
        );
        assert_eq!(
            down_words(&[down("north", Some("reset")), down("south", None)]).as_deref(),
            Some("north and south: links down")
        );
        assert_eq!(
            down_words(&[
                down("north", None),
                down("south", None),
                down("local", None)
            ])
            .as_deref(),
            Some("3 servers: links down")
        );
    }

    #[test]
    fn a_closed_server_is_no_failure_and_its_rows_still_wait_for_it() {
        let editor = Down {
            backend: LOCAL.into(),
            relayed: Some("VS Code".to_string()),
            agents: vec!["vscode/claude".to_string()],
            reason: Some("VS Code is not running".to_string()),
            reconnecting: false,
            restarting: false,
            away: true,
        };
        assert_eq!(down_words(std::slice::from_ref(&editor)), None);
        assert_eq!(reconnecting_words(std::slice::from_ref(&editor)), None);
        assert_eq!(
            unreached_words(&[editor], &row("s", &json!({"agent": "vscode/claude"}))),
            "VS Code is not reached: send once it is"
        );
    }

    #[test]
    fn a_prompt_kept_on_a_relayed_servers_row_names_that_server() {
        let lean = Down {
            backend: LOCAL.into(),
            relayed: Some("Lean".to_string()),
            agents: vec!["lean/claude".to_string()],
            reason: None,
            reconnecting: true,
            restarting: false,
            away: false,
        };
        let relayed = row("s", &json!({"agent": "lean/claude"}));
        let own = row("t", &json!({}));
        assert_eq!(
            unreached_words(std::slice::from_ref(&lean), &relayed),
            "Lean is not reached: send once it is"
        );
        assert_eq!(
            unreached_words(&[lean], &own),
            "local is not reached: send once it is"
        );
    }

    #[test]
    fn a_relayed_server_is_named_by_its_own_name() {
        let relayed = |reconnecting| Down {
            backend: LOCAL.into(),
            relayed: Some("Build host".to_string()),
            agents: Vec::new(),
            reason: Some("the connection closed".to_string()),
            reconnecting,
            restarting: false,
            away: false,
        };
        assert_eq!(
            down_words(&[relayed(false)]).as_deref(),
            Some("Build host: link down, the connection closed")
        );
        assert_eq!(
            reconnecting_words(&[relayed(true)]).as_deref(),
            Some("Reconnecting to Build host…")
        );
    }

    #[test]
    fn reconnecting_links_are_named_then_counted_apart_from_down_ones() {
        let link = |backend: &str, reconnecting: bool| Down {
            backend: backend.into(),
            relayed: None,
            agents: Vec::new(),
            reason: Some("connection refused".to_string()),
            reconnecting,
            restarting: false,
            away: false,
        };
        let refused = link("attic", false);
        assert_eq!(reconnecting_words(std::slice::from_ref(&refused)), None);
        assert_eq!(
            reconnecting_words(&[link("north", true), refused.clone()]).as_deref(),
            Some("Reconnecting to north…")
        );
        assert_eq!(
            down_words(&[link("north", true), refused.clone()]).as_deref(),
            Some("attic: link down, connection refused")
        );
        assert_eq!(
            reconnecting_words(&[link("north", true), link("south", true)]).as_deref(),
            Some("Reconnecting to north and south…")
        );
        assert_eq!(
            reconnecting_words(&[
                link("north", true),
                link("south", true),
                link("local", true)
            ])
            .as_deref(),
            Some("Reconnecting to 3 servers…")
        );
    }

    #[test]
    fn restarting_links_are_named_then_counted() {
        let link = |backend: &str| Down {
            backend: backend.into(),
            relayed: None,
            agents: Vec::new(),
            reason: None,
            reconnecting: true,
            restarting: true,
            away: false,
        };
        for (down, said) in [
            (vec![link("north")], "Restarting north…"),
            (
                vec![link("north"), link("south")],
                "Restarting north and south…",
            ),
            (
                vec![link("north"), link("south"), link("local")],
                "Restarting 3 servers…",
            ),
        ] {
            assert_eq!(reconnecting_words(&down).as_deref(), Some(said));
        }
    }

    #[test]
    fn one_link_lost_unannounced_keeps_the_reconnecting_words() {
        let link = |backend: &str, restarting: bool| Down {
            backend: backend.into(),
            relayed: None,
            agents: Vec::new(),
            reason: None,
            reconnecting: true,
            restarting,
            away: false,
        };
        assert_eq!(
            reconnecting_words(&[link("north", true), link("south", false)]).as_deref(),
            Some("Reconnecting to north and south…")
        );
    }

    fn walked(rows: &[MergedSession], walk: &Walk, from: Option<&str>) -> Option<String> {
        let sections = file(rows, "", false);
        let current = rows.iter().find(|row| Some(row.key.id.as_str()) == from);
        walk.next(current.map(|row| &row.key), &sections)
            .map(|key| key.id)
    }

    #[test]
    fn the_walk_takes_who_waits_first_then_what_is_unread_and_wraps() {
        let rows = [
            row(
                "waiting",
                &json!({"needsUser": "allow", "updatedAt": NOW - MINUTE}),
            ),
            row(
                "also-waiting",
                &json!({"needsUser": "allow", "updatedAt": NOW - 2 * MINUTE}),
            ),
            row(
                "unread",
                &json!({"unreadSince": NOW, "updatedAt": NOW - 3 * MINUTE}),
            ),
            row("idle", &json!({"updatedAt": NOW - 4 * MINUTE})),
        ];
        let mut walk = Walk::default();
        let mut at = Some("idle".to_string());
        let mut reached = Vec::new();
        for _ in 0..4 {
            at = walked(&rows, &walk, at.as_deref());
            let key = rows
                .iter()
                .find(|row| Some(row.key.id.as_str()) == at.as_deref())
                .expect("a row")
                .key
                .clone();
            walk.visit(key);
            reached.push(at.clone().expect("a session"));
        }
        assert_eq!(reached, ["waiting", "also-waiting", "unread", "waiting"]);

        assert_eq!(
            walked(&rows, &walk, Some("also-waiting")).as_deref(),
            Some("unread"),
            "every one reached, it takes the next that waits or is unread"
        );
        walk.forget();
        assert_eq!(
            walked(&rows, &walk, Some("also-waiting")).as_deref(),
            Some("waiting"),
            "a forgotten loop takes who needs the reader first again"
        );
        assert_eq!(
            walked(&rows[3..], &walk, Some("idle")),
            None,
            "nobody waits"
        );
    }
}
