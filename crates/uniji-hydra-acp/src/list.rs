//! hydra's session list, read from `GET /v1/sessions?since=` and pushed on
//! the Uniji protocol's `sessions` stream.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use anyhow::Context;
use serde_json::{Value, json};
use uniji_protocol::event::Event;
use uniji_protocol::sequence::Seq;
use uniji_protocol::session::{
    Checkout, ListSessionsRequest, ListSessionsRequestExt, ListSessionsResponse,
    SessionChangedNotification, SessionDeletedNotification, SessionInfo, SessionInfoMeta,
    SessionOrigin, SessionState, SettingReading, SettingValue, WorktreeKind,
};
use uniji_protocol::session_options::{
    SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory,
};

use uniji_server::backend::Emitted;
use uniji_server::state::{bound_status, needs_user};
use uniji_server::time::{millis, now_ms};

use crate::archive::{Archive, Standing};

/// hydra hides a session that is not `interactive` unless asked, and every
/// fork is one until prompted; [`SessionList::admits`] applies the rule instead.
/// `PROTOCOL.md` § `GET /v1/sessions`
pub(crate) const FULL_PAGE: &str = "/v1/sessions?includeNonInteractive=1";

/// A launch finds every cold session's turn unread, and a page holds a whole turn.
const READS_PER_POLL: usize = 8;

#[derive(Debug, Default)]
pub(crate) struct SessionList {
    rows: HashMap<String, SessionInfo>,
    warm: HashSet<String>,
    /// Read off each session this translator holds a transcript of; hydra's
    /// rows carry none.
    headlines: HashMap<String, String>,
    /// hydra's last row of each session, so an archive change can re-derive it.
    raw: HashMap<String, Value>,
    turn_taken_for_reading: HashMap<String, u64>,
    archive: Archive,
    cursor: Option<String>,
    seq: Seq,
    rewind: Option<uniji_protocol::session::RewindCapability>,
    fork: Option<uniji_protocol::session::ForkCapability>,
    /// The options each session declared to this translator, as hydra sent them.
    declared: HashMap<String, Vec<SessionConfigOption>>,
    /// The last options declared by any session of each agent, so a row never
    /// opened here can name its `currentModel`.
    agent_options: HashMap<String, Vec<SessionConfigOption>>,
}

/// hydra rewinds the conversation and never the files
/// (`session-manager.ts` `rewindSession`).
pub(crate) fn rewind_capability(served: bool) -> Option<uniji_protocol::session::RewindCapability> {
    served.then(|| uniji_protocol::session::RewindCapability {
        modes: vec![uniji_protocol::session::RewindMode::Conversation],
        during_turn: uniji_protocol::session::RewindDuringTurn::Refuse,
    })
}

impl SessionList {
    pub(crate) fn with_archive(archive: Archive) -> Self {
        Self {
            archive,
            ..Self::default()
        }
    }

    /// Each row's rewind and fork, as the connection's `initialize` advertised them.
    pub(crate) fn serving(&mut self, hello: &crate::upstream::Hello) {
        self.rewind = rewind_capability(hello.rewinds);
        self.fork = crate::fork::grant(hello.fork);
    }

    pub(crate) fn query(&self) -> String {
        match &self.cursor {
            Some(cursor) => format!("{FULL_PAGE}&since={cursor}"),
            None => FULL_PAGE.to_string(),
        }
    }

    /// A full page names every session hydra holds, so a held row it leaves
    /// out is gone, whether or not hydra ever listed it in `removed`.
    pub(crate) fn replace(&mut self, page: &Value) -> anyhow::Result<Vec<Emitted>> {
        let rows = page
            .get("sessions")
            .and_then(Value::as_array)
            .context("a full page with no `sessions` array")?;
        let listed: HashSet<&str> = rows
            .iter()
            .filter_map(|row| row.get("sessionId").and_then(Value::as_str))
            .collect();
        let mut out = self.merge(page)?;
        self.archive.retain(&listed);
        let gone: Vec<String> = self
            .rows
            .keys()
            .filter(|id| !listed.contains(id.as_str()))
            .cloned()
            .collect();
        out.extend(gone.iter().filter_map(|id| self.remove(id)));
        Ok(out)
    }

    /// hydra's merge rule: the page's warm rows replace the warm set, its cold
    /// rows are upserted, and `removed` is deleted.
    /// `PROTOCOL.md` § `GET /v1/sessions`, `since=`
    pub(crate) fn merge(&mut self, page: &Value) -> anyhow::Result<Vec<Emitted>> {
        let mut out = Vec::new();
        let rows = page
            .get("sessions")
            .and_then(Value::as_array)
            .context("a page with no `sessions` array")?;
        let removed: HashSet<&str> = page
            .get("removed")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        let mut warm = HashSet::new();
        for row in rows {
            let Some(id) = row.get("sessionId").and_then(Value::as_str) else {
                continue;
            };
            if row.get("status").and_then(Value::as_str) == Some("warm") {
                warm.insert(id.to_string());
                if self.admits(id, row) {
                    self.archive.record(id, now_ms());
                }
            }
            self.raw.insert(id.to_string(), row.clone());
            self.learn_agent_options(id);
            self.rederive(id, &mut out);
        }
        let cooled: Vec<String> = self
            .warm
            .difference(&warm)
            .filter(|id| !removed.contains(id.as_str()))
            .cloned()
            .collect();
        for id in cooled {
            if let Some(row) = self.raw.get_mut(&id).and_then(Value::as_object_mut) {
                row.insert("status".into(), json!("cold"));
                row.remove("busy");
                row.remove("awaitingInput");
            }
            self.rederive(&id, &mut out);
        }
        out.extend(removed.into_iter().filter_map(|id| self.remove(id)));
        self.warm = warm;
        if let Some(cursor) = page.get("cursor").filter(|cursor| cursor.is_number()) {
            self.cursor = Some(cursor.to_string());
        }
        Ok(out)
    }

    pub(crate) fn remove(&mut self, session_id: &str) -> Option<Emitted> {
        self.raw.remove(session_id);
        self.declared.remove(session_id);
        self.turn_taken_for_reading.remove(session_id);
        self.archive.forget(session_id);
        self.rows.remove(session_id)?;
        self.warm.remove(session_id);
        self.seq += 1;
        Some((
            Event::SessionDeleted(SessionDeletedNotification {
                session_id: session_id.to_string(),
            }),
            Some(self.seq),
        ))
    }

    /// A row pushed only when its headline moved.
    pub(crate) fn set_headline(
        &mut self,
        session_id: &str,
        headline: Option<String>,
    ) -> Option<Emitted> {
        match &headline {
            Some(phrase) => self
                .headlines
                .insert(session_id.to_string(), phrase.clone()),
            None => self.headlines.remove(session_id),
        };
        let held = self.rows.get(session_id)?;
        if held.uniji.headline == headline {
            return None;
        }
        let mut row = held.clone();
        row.uniji.headline = headline;
        let mut out = Vec::new();
        self.changed(row, &mut out);
        out.pop()
    }

    /// Rows of the same agent are re-derived too, since these options may be
    /// the first to name their `currentModel`.
    pub(crate) fn declare(
        &mut self,
        session_id: &str,
        options: Vec<SessionConfigOption>,
    ) -> Vec<Emitted> {
        if self.declared.get(session_id) == Some(&options) {
            return Vec::new();
        }
        self.declared.insert(session_id.to_string(), options);
        self.learn_agent_options(session_id);
        let agent = self.raw.get(session_id).and_then(agent_id);
        let affected: Vec<String> = self
            .raw
            .iter()
            .filter(|(id, row)| *id == session_id || (agent.is_some() && agent_id(row) == agent))
            .map(|(id, _)| id.clone())
            .collect();
        let mut out = Vec::new();
        for id in affected {
            self.rederive(&id, &mut out);
        }
        out
    }

    fn learn_agent_options(&mut self, session_id: &str) {
        if let (Some(agent), Some(options)) = (
            self.raw.get(session_id).and_then(agent_id),
            self.declared.get(session_id),
        ) {
            self.agent_options
                .insert(agent.to_string(), options.clone());
        }
    }

    /// Only the model: hydra's row carries `currentModel` and no other option's
    /// value.
    fn model_reading(&self, session_id: &str, row: &Value) -> Option<Vec<SettingReading>> {
        let current = row.get("currentModel").and_then(Value::as_str);
        let options = self
            .declared
            .get(session_id)
            .or_else(|| agent_id(row).and_then(|agent| self.agent_options.get(agent)));
        let Some(mut options) = options.cloned() else {
            return current.map(|model| vec![unlabelled_model(model)]);
        };
        if let Some(model) = current {
            for option in &mut options {
                if option.category == Some(SessionConfigOptionCategory::Model)
                    && let SessionConfigKind::Select(select) = &mut option.kind
                {
                    select.current_value = model.into();
                }
            }
        }
        let readings: Vec<SettingReading> = uniji_server::model_config::readings(&options)
            .into_iter()
            .filter(|reading| reading.category == Some(SessionConfigOptionCategory::Model))
            .collect();
        match (readings.is_empty(), current) {
            (true, Some(model)) => Some(vec![unlabelled_model(model)]),
            (true, None) => None,
            (false, _) => Some(readings),
        }
    }

    /// Never earlier than the activity hydra last reported, which its own
    /// clock stamped, so the close cannot reopen the session it closes.
    pub(crate) fn close(&mut self, session_id: &str, at: u64) -> Vec<Emitted> {
        let reported = self.raw.get(session_id).and_then(activity).unwrap_or(0);
        self.archive.close(session_id, at.max(reported));
        self.rederived(session_id)
    }

    /// Only a session hydra lists, so that a stray id leaves no record.
    pub(crate) fn reopen(&mut self, session_id: &str) -> Vec<Emitted> {
        if !self.raw.contains_key(session_id) {
            return Vec::new();
        }
        self.archive.reopen(session_id, now_ms());
        self.rederived(session_id)
    }

    /// The last turns to fetch now, newest first: of cold sessions whose record
    /// stands open, each marked read as it is taken so that overlapping polls
    /// fetch it once.
    pub(crate) fn take_unread_turns(&mut self) -> Vec<(String, u64)> {
        let mut unread: Vec<(String, u64)> = self
            .raw
            .iter()
            .filter(|(_, row)| is_cold(row))
            .filter_map(|(id, row)| Some((id.clone(), turn_ended(row)?)))
            .filter(|(id, ended)| self.turn_taken_for_reading.get(id) != Some(ended))
            .filter(|(id, ended)| self.archive.open_before(id, *ended))
            .collect();
        unread.sort_by_key(|(_, ended)| std::cmp::Reverse(*ended));
        unread.truncate(READS_PER_POLL);
        for (id, ended) in &unread {
            self.turn_taken_for_reading.insert(id.clone(), *ended);
        }
        unread
    }

    /// A failed read, for the next poll to retry.
    pub(crate) fn unread(&mut self, session_id: &str, ended: u64) {
        if self.turn_taken_for_reading.get(session_id) == Some(&ended) {
            self.turn_taken_for_reading.remove(session_id);
        }
    }

    /// Stamped with the turn's end, which a cold row's activity never passes, so
    /// the close does not clear itself. Judged here, after the fetch, because
    /// the row or the record may have moved during it. A signal after `ended` is
    /// in a turn this row has not reported yet, and its own read will come.
    pub(crate) fn signalled_archive(
        &mut self,
        session_id: &str,
        ended: u64,
        signal_at: u64,
    ) -> Vec<Emitted> {
        let same_turn = self
            .raw
            .get(session_id)
            .is_some_and(|row| is_cold(row) && turn_ended(row) == Some(ended));
        if same_turn && signal_at <= ended && self.archive.open_before(session_id, signal_at) {
            self.close(session_id, ended)
        } else {
            Vec::new()
        }
    }

    pub(crate) fn merge_archive(&mut self, arrived: Archive) -> Vec<Emitted> {
        self.archive.merge(arrived);
        let mut out = Vec::new();
        let ids: Vec<String> = self.raw.keys().cloned().collect();
        for id in ids {
            self.rederive(&id, &mut out);
        }
        out
    }

    /// The whole record, when it moved since the last call.
    pub(crate) fn take_archive_change(&mut self) -> Option<String> {
        self.archive.take_change()
    }

    pub(crate) fn record(&mut self, session_id: &str) -> Vec<Emitted> {
        self.archive.record(session_id, now_ms());
        self.rederived(session_id)
    }

    pub(crate) fn cold(&self, session_id: &str) -> bool {
        self.raw.get(session_id).is_some_and(is_cold)
    }

    /// Cold or closed: either way, no agent runs it and nothing should start one.
    pub(crate) fn dormant(&self, session_id: &str) -> bool {
        self.closed(session_id) == Some(true) || self.cold(session_id)
    }

    fn rederived(&mut self, session_id: &str) -> Vec<Emitted> {
        let mut out = Vec::new();
        self.rederive(session_id, &mut out);
        out
    }

    /// A session Uniji recorded is closed only by Uniji's close; one it never
    /// recorded is closed when cold, ACP's "not currently active".
    fn rederive(&mut self, session_id: &str, out: &mut Vec<Emitted>) {
        let Some(row) = self
            .raw
            .get(session_id)
            .filter(|row| self.admits(session_id, row))
        else {
            return;
        };
        let Some(mut session) = row_summary(row) else {
            return;
        };
        session.uniji.capabilities.rewind.clone_from(&self.rewind);
        session.uniji.capabilities.fork.clone_from(&self.fork);
        session.uniji.archived_at = match self.archive.standing(session_id, activity(row)) {
            Standing::Unrecorded => is_cold(row).then(|| archived_at(&session)),
            Standing::Open => None,
            Standing::ClosedAt(at) => Some(at),
        };
        session.archived = Some(session.uniji.archived_at.is_some());
        if session.uniji.archived_at.is_some()
            && let Some(checkout) = session.uniji.checkout.as_deref_mut()
        {
            checkout.kept = Some(HYDRA_KEEPS.to_string());
        }
        session.uniji.settings = self.model_reading(session_id, row);
        self.upsert(session, out);
    }

    /// hydra's own listing rule, widened to the sessions Uniji recorded, such as
    /// the fork it made and has not prompted yet.
    fn admits(&self, session_id: &str, row: &Value) -> bool {
        row.get("interactive") == Some(&Value::Bool(true)) || self.archive.holds(session_id)
    }

    fn upsert(&mut self, mut summary: SessionInfo, out: &mut Vec<Emitted>) {
        summary.uniji.headline = self.headlines.get(&summary.id).cloned();
        if self.rows.get(&summary.id) != Some(&summary) {
            self.changed(summary, out);
        }
    }

    fn changed(&mut self, summary: SessionInfo, out: &mut Vec<Emitted>) {
        self.rows.insert(summary.id.clone(), summary.clone());
        self.seq += 1;
        out.push((
            Event::SessionChanged(SessionChangedNotification { session: summary }),
            Some(self.seq),
        ));
    }

    /// Whether the session is closed, or `None` when hydra does not list it.
    pub(crate) fn closed(&self, session_id: &str) -> Option<bool> {
        self.rows
            .get(session_id)
            .map(|session| session.uniji.archived_at.is_some())
    }

    pub(crate) fn adapters(&self) -> HashSet<String> {
        self.rows
            .values()
            .map(|session| session.uniji.adapter.clone())
            .collect()
    }

    /// `None` for a session not listed.
    pub(crate) fn title_of(&self, session_id: &str) -> Option<String> {
        self.rows.get(session_id).map(|row| row.title.clone())
    }

    pub(crate) fn cwd_of(&self, session_id: &str) -> Option<PathBuf> {
        self.rows.get(session_id).and_then(|row| row.cwd.clone())
    }

    pub(crate) fn listed(&self, params: &ListSessionsRequest) -> ListSessionsResponse {
        let admits = params.admits();
        let mut sessions: Vec<SessionInfo> = self
            .rows
            .values()
            .filter(|session| admits(session))
            .cloned()
            .collect();
        uniji_server::most_recent_first(&mut sessions);
        ListSessionsResponse::new(sessions, self.seq)
    }
}

fn status(row: &Value) -> SessionState {
    match bound_status(flag(row, "awaitingInput"), flag(row, "busy")) {
        SessionState::Idle if is_cold(row) => SessionState::Asleep,
        status => status,
    }
}

fn flag(row: &Value, key: &str) -> bool {
    row.get(key).and_then(Value::as_bool).unwrap_or(false)
}

/// hydra records no time a session went cold.
fn archived_at(session: &SessionInfo) -> u64 {
    session
        .updated_at
        .as_deref()
        .and_then(millis)
        .unwrap_or(session.uniji.created_at)
}

fn is_cold(row: &Value) -> bool {
    row.get("status").and_then(Value::as_str) == Some("cold")
}

/// A turn's end, or a warm row's `updatedAt`: hydra also moves `updatedAt` on
/// a rename or a detach, which must not bring a closed session back.
fn activity(row: &Value) -> Option<u64> {
    let turn_ended = turn_ended(row);
    let updated = (!is_cold(row))
        .then(|| {
            row.get("updatedAt")
                .and_then(Value::as_str)
                .and_then(millis)
        })
        .flatten();
    updated.max(turn_ended)
}

fn agent_id(row: &Value) -> Option<&str> {
    row.get("agentId").and_then(Value::as_str)
}

/// hydra's own model option (`session.ts` `buildConfigOptions`), named by its
/// id until a session of its agent declares the choices.
fn unlabelled_model(model: &str) -> SettingReading {
    SettingReading {
        config_id: "model".into(),
        name: "Model".to_string(),
        category: Some(SessionConfigOptionCategory::Model),
        value: SettingValue::Label(model.to_string()),
    }
}

fn turn_ended(row: &Value) -> Option<u64> {
    row.get("lastTurnEndedAt").and_then(Value::as_u64)
}

fn row_summary(row: &Value) -> Option<SessionInfo> {
    let text = |key: &str| row.get(key).and_then(Value::as_str);
    let updated_at = text("updatedAt");
    let last_activity_at = updated_at.and_then(millis);
    let row = uniji_server::grants::bound_only(SessionInfo {
        id: text("sessionId")?.to_string(),
        title: text("title").unwrap_or_default().to_string(),
        cwd: text("cwd").map(PathBuf::from),
        updated_at: updated_at.map(ToString::to_string),
        additional_directories: Vec::new(),
        archived: Some(false),
        uniji: SessionInfoMeta {
            adapter: text("agentId").unwrap_or("hydra").to_string(),
            created_at: text("createdAt")
                .and_then(millis)
                .or(last_activity_at)
                .unwrap_or_default(),
            state: Some(status(row)),
            last_error: None,
            headline: None,
            capabilities: uniji_protocol::session::SessionInfoCapabilities::bound(true),
            prompt_capabilities: Box::new(
                uniji_protocol::prompt::PromptCapabilities::new()
                    .image(uniji_protocol::prompt::PromptImageCapabilities::new()),
            ),
            archived_at: None,
            usage: None,
            account: None,
            settings: None,
            checkout: row
                .get("workspace")
                .map(|workspace| Box::new(checkout(workspace))),
            last_prompt_at: None,
            turn_started_at: None,
            agent_session_id: text("upstreamSessionId").map(ToString::to_string),
            background: None,
            background_paused: None,
            unread_since: unread_since(row),
            mark: uniji_protocol::session::SessionMark::Unmarked,
            needs_user: needs_user(None, flag(row, "awaitingInput") && !flag(row, "busy")),
            attention: None,
            pending_archive: None,
            unattended: false,
            parent: None,
            origin: None,
            subagent: false,
        },
        extensions: serde_json::Map::new(),
    });
    let source = text("forkedFromSessionId").map(SessionOrigin::forked);
    Some(uniji_server::origin::starts_under(row, source))
}

/// hydra has no verb to hand a workspace back, so an archived session's tree is reported
/// as hydra's.
const HYDRA_KEEPS: &str = "hydra made this worktree and removes it itself; Uniji leaves it alone";

/// A session in a hydra workspace runs in a worktree hydra made for it; any
/// other row's checkout is unread.
fn checkout(workspace: &Value) -> Checkout {
    let vcs = |key: &str| {
        workspace
            .pointer(&format!("/vcs/{key}"))
            .and_then(Value::as_str)
            .map(ToString::to_string)
    };
    Checkout {
        is_git: workspace.get("provider").and_then(Value::as_str) == Some("git"),
        repo: repo(workspace),
        branch: vcs("branch"),
        dirty: None,
        worktree: Some(WorktreeKind::Managed),
        // hydra's `repoRoot` is `--show-toplevel` of the source, which is a
        // linked worktree's own root when the source is one (`git-provider.ts`).
        main_checkout: None,
        base: None,
        upstream: None,
        kept: None,
    }
}

/// `sourceCwd` is the only edge back to the repository, since a workspace
/// shares no path prefix with it (`PROTOCOL.md` § Workspace isolation).
fn repo(workspace: &Value) -> Option<String> {
    let root = workspace
        .pointer("/vcs/repoRoot")
        .or_else(|| workspace.get("sourceCwd"))
        .and_then(Value::as_str)?;
    Path::new(root)
        .file_name()?
        .to_str()
        .map(ToString::to_string)
}

/// hydra keeps one read state per session and sends `unread` with the turn
/// end it is measured from.
fn unread_since(row: &Value) -> Option<u64> {
    let unread = row.get("unread").and_then(Value::as_bool) == Some(true);
    unread
        .then(|| row.get("lastTurnEndedAt").and_then(Value::as_u64))
        .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_page_with_no_sessions_array_replaces_nothing() {
        let mut list = SessionList::default();
        list.merge(
            &json!({"sessions": [{"sessionId": "kept", "status": "cold", "interactive": true}]}),
        )
        .expect("a page");

        for page in [Value::Null, json!({}), json!({"sessions": "none"})] {
            assert!(list.replace(&page).is_err(), "{page}");
        }

        assert_eq!(list.closed("kept"), Some(true));
    }

    #[test]
    fn an_incremental_page_with_no_sessions_array_cools_nothing() {
        let mut list = SessionList::default();
        list.merge(&page("warm", &json!({"busy": true})))
            .expect("a page");

        for page in [
            Value::Null,
            json!({"cursor": 7}),
            json!({"sessions": "none"}),
        ] {
            assert!(list.merge(&page).is_err(), "{page}");
        }

        assert_eq!(*held(&list).status(), SessionState::Running);
    }

    const UPDATED_AT_MS: u64 = 1_792_173_683_000;

    fn page(status: &str, extra: &Value) -> Value {
        let mut row = json!({
            "sessionId": "s",
            "status": status,
            "updatedAt": "2026-10-16T18:01:23.000Z",
            "interactive": true,
        });
        if let (Some(row), Some(extra)) = (row.as_object_mut(), extra.as_object()) {
            row.extend(extra.clone());
        }
        json!({"sessions": [row]})
    }

    fn held(list: &SessionList) -> SessionInfo {
        list.rows.get("s").cloned().expect("held")
    }

    fn archived(list: &mut SessionList) -> Value {
        let record = list.take_archive_change().expect("the archive moved");
        serde_json::from_str(&record).expect("json")
    }

    #[test]
    fn a_recorded_cold_row_is_asleep_without_archived_at() {
        let mut list = SessionList::default();
        list.merge(&page("warm", &json!({}))).expect("a page");

        list.merge(&page("cold", &json!({}))).expect("a page");

        assert_eq!(*held(&list).status(), SessionState::Asleep);
        assert_eq!(held(&list).uniji.archived_at, None);
        assert_eq!(list.closed("s"), Some(false));
    }

    #[test]
    fn a_session_that_cools_out_of_the_warm_set_is_asleep_when_recorded() {
        let mut list = SessionList::default();
        list.merge(&page("warm", &json!({}))).expect("a page");

        list.merge(&json!({"sessions": []})).expect("a page");

        assert_eq!(*held(&list).status(), SessionState::Asleep);
        assert_eq!(list.closed("s"), Some(false));
    }

    #[test]
    fn an_unrecorded_cold_row_is_still_closed() {
        let mut list = SessionList::default();

        list.merge(&page("cold", &json!({}))).expect("a page");

        assert_eq!(list.closed("s"), Some(true));
        assert_eq!(list.take_archive_change(), None);
    }

    #[test]
    fn a_closed_row_stays_closed_until_activity_after_the_close() {
        let mut list = SessionList::default();
        list.merge(&page("warm", &json!({}))).expect("a page");
        let at = now_ms() + 1_000;

        list.close("s", at);
        list.merge(&page("cold", &json!({}))).expect("a page");

        assert_eq!(held(&list).uniji.archived_at, Some(at));
        assert_eq!(
            archived(&mut list)["sessions"]["s"],
            json!({"at": at, "closed": true})
        );

        list.merge(&page("cold", &json!({"lastTurnEndedAt": at + 1})))
            .expect("a page");

        assert_eq!(held(&list).uniji.archived_at, None);
        assert_eq!(archived(&mut list)["sessions"]["s"].get("closed"), None);
    }

    #[test]
    fn a_closed_workspace_session_reports_its_tree_as_hydras() {
        let workspace =
            json!({"workspace": {"provider": "git", "vcs": {"branch": "hydra/uniji-1"}}});
        let mut list = SessionList::default();
        list.merge(&page("warm", &workspace)).expect("a page");
        let kept =
            |list: &SessionList| held(list).uniji.checkout.and_then(|checkout| checkout.kept);

        assert_eq!(kept(&list), None);

        list.close("s", now_ms() + 1_000);
        list.merge(&page("cold", &workspace)).expect("a page");

        assert_eq!(kept(&list).as_deref(), Some(HYDRA_KEEPS));
    }

    #[test]
    fn a_close_is_never_earlier_than_the_activity_hydra_reports() {
        let mut list = SessionList::default();
        list.merge(&page(
            "cold",
            &json!({"lastTurnEndedAt": UPDATED_AT_MS + 60_000}),
        ))
        .expect("a page");

        list.close("s", UPDATED_AT_MS);

        assert_eq!(held(&list).uniji.archived_at, Some(UPDATED_AT_MS + 60_000));
    }

    #[test]
    fn reopening_clears_the_close() {
        let mut list = SessionList::default();
        list.merge(&page("cold", &json!({}))).expect("a page");

        let events = list.reopen("s");

        assert_eq!(events.len(), 1);
        assert_eq!(list.closed("s"), Some(false));
        assert_eq!(archived(&mut list)["sessions"]["s"].get("closed"), None);
    }

    #[test]
    fn an_arrived_archive_rederives_held_rows() {
        let mut list = SessionList::default();
        list.merge(&page("cold", &json!({}))).expect("a page");

        let events =
            list.merge_archive(Archive::parse(r#"{"sessions":{"s":{"at":1}}}"#).expect("parses"));

        assert_eq!(events.len(), 1);
        assert_eq!(held(&list).uniji.archived_at, None);
    }

    #[test]
    fn an_arrived_archive_keeps_ids_only_this_side_recorded() {
        let mut list = SessionList::default();
        list.merge(&page("warm", &json!({}))).expect("a page");
        let _ = list.take_archive_change();

        list.merge_archive(
            Archive::parse(r#"{"sessions":{"other":{"at":5,"closed":true}}}"#).expect("parses"),
        );

        let record = archived(&mut list);
        assert_eq!(
            record["sessions"]["other"],
            json!({"at": 5, "closed": true})
        );
        assert!(record["sessions"]["s"].is_object(), "{record}");
    }

    #[test]
    fn a_full_page_without_a_recorded_id_forgets_it() {
        let mut list = SessionList::default();
        list.merge(&page("warm", &json!({}))).expect("a page");
        let _ = list.take_archive_change();

        list.replace(&json!({"sessions": []})).expect("a full page");

        assert_eq!(archived(&mut list), json!({"sessions": {}}));
    }

    const LONG_AFTER_ANY_CLOSE: &str = "2099-01-01T00:00:00.000Z";

    #[test]
    fn a_rename_of_a_closed_cold_session_keeps_it_closed() {
        let mut list = SessionList::default();
        list.merge(&page("warm", &json!({}))).expect("a page");
        list.close("s", UPDATED_AT_MS + 1_000);

        list.merge(&page("cold", &json!({"updatedAt": LONG_AFTER_ANY_CLOSE})))
            .expect("a page");

        assert_eq!(list.closed("s"), Some(true));
    }

    #[test]
    fn a_warm_row_active_after_the_close_reopens_it() {
        let mut list = SessionList::default();
        list.merge(&page("warm", &json!({}))).expect("a page");
        list.close("s", UPDATED_AT_MS + 1_000);

        list.merge(&page("warm", &json!({"updatedAt": LONG_AFTER_ANY_CLOSE})))
            .expect("a page");

        assert_eq!(list.closed("s"), Some(false));
    }

    #[test]
    fn a_full_page_drops_ids_only_the_record_held() {
        let mut list = SessionList::with_archive(
            Archive::parse(r#"{"sessions":{"gone":{"at":1,"closed":true}}}"#).expect("parses"),
        );

        list.replace(&page("warm", &json!({})))
            .expect("a full page");

        assert_eq!(archived(&mut list)["sessions"].get("gone"), None);
    }

    #[test]
    fn a_signalled_close_stands_against_the_turn_it_was_stamped_with() {
        let mut list = SessionList::default();
        list.merge(&page("warm", &json!({}))).expect("a page");
        let signal_at = now_ms() + 1_000;
        let ended = signal_at + 1_170;
        list.merge(&page("cold", &json!({"lastTurnEndedAt": ended})))
            .expect("a page");

        list.signalled_archive("s", ended, signal_at);

        let row = list.raw.get("s").cloned().expect("held");
        assert_eq!(
            list.archive.standing("s", activity(&row)),
            Standing::ClosedAt(ended)
        );
    }

    #[test]
    fn a_signal_is_judged_against_the_record_as_it_stands_after_the_fetch() {
        let mut list = SessionList::default();
        list.merge(&page("warm", &json!({}))).expect("a page");
        let signal_at = now_ms() + 1_000;
        let ended = signal_at + 1;
        list.merge(&page("cold", &json!({"lastTurnEndedAt": ended})))
            .expect("a page");
        assert_eq!(list.take_unread_turns(), vec![("s".to_string(), ended)]);

        list.archive.reopen("s", signal_at);
        list.signalled_archive("s", ended, signal_at);

        assert_eq!(list.closed("s"), Some(false));
    }

    #[test]
    fn reopening_an_unheld_session_records_nothing() {
        let mut list = SessionList::default();

        list.reopen("ghost");

        assert_eq!(list.take_archive_change(), None);
    }
}
