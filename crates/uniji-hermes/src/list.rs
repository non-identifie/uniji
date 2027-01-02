//! A `session.list` row as a Uniji protocol session row.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};
use uniji_protocol::prompt::{PromptCapabilities, PromptImageCapabilities};
use uniji_protocol::session::{
    Checkout, ForkCapability, ForkHistory, RewindCapability, RewindMode, SessionInfo,
    SessionInfoCapabilities, SessionInfoMeta, SessionMark, SessionOrigin, SessionState,
    SettingReading,
};
use uniji_server::state::{bound_status, needs_user};

pub(crate) const ADAPTER: &str = "hermes";

/// Where a bot row holds the headline read off its chat's rows, absent when they could not be read.
pub(crate) const HEADLINE_KEY: &str = "headline";

/// Where a bot row holds when its chat's latest shown reply was written, in epoch seconds: null
/// for a chat that shows none, absent when its rows do not say.
pub(crate) const REPLIED_KEY: &str = "replied_at";

/// What the translator knows of a session it has resumed.
#[derive(Debug, Clone, Default)]
pub(crate) struct Standing {
    pub running: bool,
    /// A request holds up the running turn.
    pub blocking: bool,
    /// A request waits on background work's behalf.
    pub background_ask: bool,
    /// What its `session/open` serves, read as settings.
    pub settings: Option<Vec<SettingReading>>,
}

/// Hermes lists every session ever started; Hermex shows those with a message,
/// and its scheduled runs apart from them.
pub(crate) fn shown(row: &Value) -> bool {
    let has_messages = row
        .get("message_count")
        .and_then(Value::as_u64)
        .is_some_and(|count| count > 0);
    has_messages && row.get("source").and_then(Value::as_str) != Some("cron")
}

/// What the dashboard's own `session.list` leaves out besides relayed socket
const INTERNAL_SOURCES: &[&str] = &["kanban", "tool", "oneshot"];

/// The gateway's `session.list` answers the runtimes clients hold, and names its scope;
/// the dashboard's own socket answers every stored session, and names none.
pub(crate) fn live_only(listed: &Value) -> bool {
    listed["scope"] == "live"
}

/// A dashboard row the relayed socket's list leaves out, shown as the dashboard's own socket
/// would have listed it: the dashboard backfills archived pins, which that socket never listed.
pub(crate) fn shown_unheld(row: &Value) -> bool {
    shown_stored(row) && !is_archived(row)
}

/// A dashboard row the archive shows: Hermes backfills pins it never archived into that answer.
pub(crate) fn shown_archived(row: &Value) -> bool {
    shown_stored(row) && is_archived(row)
}

fn shown_stored(row: &Value) -> bool {
    let source = row["source"].as_str().unwrap_or_default();
    shown(row) && !INTERNAL_SOURCES.contains(&source)
}

/// `GET /api/sessions` answers the flag as a boolean, `GET /api/sessions/{id}` as 0 or 1.
pub(crate) fn is_archived(row: &Value) -> bool {
    match &row["archived"] {
        Value::Bool(archived) => *archived,
        Value::Number(archived) => archived.as_u64().is_some_and(|archived| archived > 0),
        _ => false,
    }
}

/// Hermes branches every stored session whole and fork
pub(crate) fn rewind_capability() -> RewindCapability {
    RewindCapability {
        modes: vec![RewindMode::Conversation],
        during_turn: uniji_protocol::session::RewindDuringTurn::Refuse,
    }
}

pub(crate) fn fork_capability() -> ForkCapability {
    ForkCapability::carrying(vec![ForkHistory::Verbatim])
}

pub(crate) fn prompt_capabilities() -> PromptCapabilities {
    PromptCapabilities::new().image(PromptImageCapabilities::new())
}

/// What the dashboard's `GET /api/sessions` row adds to a `session.list` row.
pub(crate) const PLACED: &[&str] = &[
    "cwd",
    "model",
    "git_repo_root",
    "last_active",
    "pinned",
    "last_read_at",
    "last_activity_at",
    BRANCHED_FROM,
];

/// Copies onto `row` where `stored` says its session works, and when it last did.
pub(crate) fn place(row: &mut Value, stored: &Value) {
    for key in PLACED {
        if let Some(value) = stored.get(key).filter(|value| !value.is_null()) {
            row[*key] = value.clone();
        }
    }
}

pub(crate) fn mark(row: &Value) -> SessionMark {
    let pinned = match &row["pinned"] {
        Value::Bool(pinned) => *pinned,
        Value::Number(pinned) => pinned.as_u64().is_some_and(|pinned| pinned > 0),
        _ => false,
    };
    if pinned {
        SessionMark::Pinned
    } else {
        SessionMark::Unmarked
    }
}

/// A hidden row's `unread` is not reported, so it is worked out for every row alike: an
/// empty watermark reads as read.
pub(crate) fn unread_since(row: &Value) -> Option<u64> {
    let watermark = row["last_read_at"].as_f64()?;
    latest_activity(row)
        .filter(|activity| *activity > watermark)
        .and_then(epoch_millis)
}

/// A bot's chat is unread from its latest reply, since a scheduled job the agent answered
/// `[SILENT]` moves the row's activity and shows nothing.
fn bot_unread_since(row: &Value) -> Option<u64> {
    let Some(replied) = row.get(REPLIED_KEY) else {
        return unread_since(row).or_else(|| never_read(row));
    };
    replied
        .as_f64()
        .filter(|replied| {
            row["last_read_at"]
                .as_f64()
                .is_none_or(|read| *replied > read)
        })
        .and_then(epoch_millis)
}

/// `last_activity_at` is a heartbeat up to a minute behind the newest message, so a reply can
/// land after the watermark with the stamp still before it.
// The Hermes backend page § Pin and read state
fn latest_activity(row: &Value) -> Option<f64> {
    ["last_activity_at", "last_active"]
        .iter()
        .filter_map(|key| row[*key].as_f64())
        .reduce(f64::max)
}

fn epoch_millis(seconds: f64) -> Option<u64> {
    let elapsed = Duration::try_from_secs_f64(seconds).ok()?;
    u64::try_from(elapsed.as_millis()).ok()
}

/// A bot's chat nobody has marked yet reads as unread: its first read is what sets the
/// watermark, and a chat that never read as unread would never be marked.
fn never_read(row: &Value) -> Option<u64> {
    if !row["last_read_at"].is_null() {
        return None;
    }
    latest_activity(row).and_then(epoch_millis)
}

/// A session nobody holds reads its stored model alone: its effort, tier and mode are known
/// only once it is resumed.
pub(crate) fn stored_settings(row: &Value) -> Option<Vec<SettingReading>> {
    model_settings(&row["model"])
}

fn profile_default_settings(row: &Value) -> Option<Vec<SettingReading>> {
    model_settings(&row["bot_model"])
}

fn model_settings(model: &Value) -> Option<Vec<SettingReading>> {
    let model = model.as_str().filter(|model| !model.is_empty())?;
    let settings = crate::options::Settings::read(&json!({"model": model}), &Value::Null);
    Some(uniji_server::model_config::readings(&settings.options()))
}

/// The row member naming the session a branch was copied from.
pub(crate) const BRANCHED_FROM: &str = "_branched_from";

pub(crate) fn summary(row: &Value, standing: Option<Standing>) -> Option<SessionInfo> {
    let background_ask = standing
        .as_ref()
        .is_some_and(|standing| standing.background_ask);
    let text = |key: &str| {
        row.get(key)
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
    };
    let id = text("id")?.to_string();
    let title = text("title")
        .map(ToString::to_string)
        .or_else(|| text("preview").and_then(crate::translate::preview))
        .unwrap_or_default();
    let millis = |key: &str| row[key].as_f64().and_then(epoch_millis);
    let created_at = millis("started_at").unwrap_or_default();
    let last_activity_at = millis("last_active");
    // Hermes stores no archive time.
    let archived_at = is_archived(row).then(|| last_activity_at.unwrap_or(created_at));
    let repo = text("git_repo_root")
        .and_then(|root| Path::new(root).file_name()?.to_str())
        .map(ToString::to_string);
    let mut summary = uniji_server::grants::bound_only(SessionInfo {
        id,
        title,
        cwd: text("cwd").map(PathBuf::from),
        updated_at: last_activity_at.map(uniji_server::rfc3339_from_millis),
        additional_directories: Vec::new(),
        archived: Some(archived_at.is_some()),
        uniji: SessionInfoMeta {
            adapter: crate::profiles::agent_of(row),
            created_at,
            state: Some(status(standing.as_ref())),
            headline: crate::bots::is_bot(row)
                .then(|| match row.get(HEADLINE_KEY) {
                    Some(read) => read.as_str().map(ToString::to_string),
                    None => text("preview").and_then(crate::translate::preview),
                })
                .flatten(),
            capabilities: SessionInfoCapabilities {
                rewind: Some(rewind_capability()),
                fork: Some(fork_capability()),
                ..SessionInfoCapabilities::bound(true)
            },
            prompt_capabilities: Box::new(prompt_capabilities()),
            archived_at,
            settings: standing
                .and_then(|standing| standing.settings)
                .or_else(|| stored_settings(row))
                .or_else(|| profile_default_settings(row)),
            checkout: Checkout::of(None, repo),
            unread_since: if crate::bots::is_bot(row) {
                bot_unread_since(row)
            } else {
                unread_since(row)
            },
            mark: mark(row),
            needs_user: needs_user(None, background_ask),
            ..SessionInfoMeta::default()
        },
        extensions: serde_json::Map::new(),
    });
    if let Some(bot) = crate::bots::bot(row) {
        uniji_server::bot::mark(&mut summary, &bot);
    }
    let source = text(BRANCHED_FROM).map(SessionOrigin::forked);
    Some(uniji_server::origin::starts_under(summary, source))
}

fn status(standing: Option<&Standing>) -> SessionState {
    standing.map_or(SessionState::Asleep, |standing| {
        bound_status(standing.blocking, standing.running)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn an_empty_watermark_reads_as_read() {
        let row = json!({"last_read_at": null, "last_activity_at": 200.0});
        assert_eq!(unread_since(&row), None);
    }

    #[test]
    fn activity_after_the_watermark_is_unread() {
        let row = json!({"last_read_at": 100.0, "last_activity_at": 200.5});
        assert_eq!(unread_since(&row), Some(200_500));
    }

    #[test]
    fn activity_before_the_watermark_is_read() {
        let row = json!({"last_read_at": 300.0, "last_activity_at": 200.0});
        assert_eq!(unread_since(&row), None);
    }

    #[test]
    fn a_reply_after_the_watermark_is_unread_though_the_activity_stamp_lags() {
        let row = json!({"last_read_at": 100.0, "last_activity_at": 99.5, "last_active": 108.0});
        assert_eq!(unread_since(&row), Some(108_000));
    }

    #[test]
    fn a_watermark_of_zero_is_unread_until_marked() {
        let row = json!({"last_read_at": 0.0, "last_activity_at": 200.0});
        assert_eq!(unread_since(&row), Some(200_000));
    }

    #[test]
    fn a_quiet_job_after_the_watermark_leaves_a_bot_read() {
        let row = json!({"last_read_at": 100.0, "last_active": 200.0, "replied_at": 90.0});
        assert_eq!(bot_unread_since(&row), None);
        let never_replied = json!({"last_read_at": null, "last_active": 200.0, "replied_at": null});
        assert_eq!(bot_unread_since(&never_replied), None);
    }

    #[test]
    fn a_reply_the_quiet_jobs_follow_stays_unread_from_its_own_time() {
        let row = json!({"last_read_at": 100.0, "last_active": 200.0, "replied_at": 150.0});
        assert_eq!(bot_unread_since(&row), Some(150_000));
        let unmarked = json!({"last_read_at": null, "last_active": 200.0, "replied_at": 150.0});
        assert_eq!(bot_unread_since(&unmarked), Some(150_000));
    }

    #[test]
    fn a_bot_whose_rows_do_not_say_reads_by_its_activity() {
        let row = json!({"last_read_at": 100.0, "last_active": 200.0});
        assert_eq!(bot_unread_since(&row), Some(200_000));
    }

    #[test]
    fn a_stored_model_reads_as_its_display_name() {
        let settings = stored_settings(&json!({"model": "claude-opus-5-5"})).expect("a model");
        assert_eq!(settings.len(), 1);
        assert_eq!(
            settings[0].category,
            Some(uniji_protocol::session_options::SessionConfigOptionCategory::Model)
        );
        assert_eq!(
            settings[0].value,
            uniji_protocol::session::SettingValue::Label("Opus 5.5".into())
        );
        assert_eq!(stored_settings(&json!({"model": null})), None);
    }

    #[test]
    fn pinned_reads_as_either_of_hermes_spellings() {
        assert_eq!(mark(&json!({"pinned": 1})), SessionMark::Pinned);
        assert_eq!(mark(&json!({"pinned": true})), SessionMark::Pinned);
        assert_eq!(mark(&json!({"pinned": 0})), SessionMark::Unmarked);
        assert_eq!(mark(&json!({})), SessionMark::Unmarked);
    }

    #[test]
    fn an_untitled_session_takes_its_preview_as_the_transcript_reads_it() {
        let title = |preview: &str| {
            summary(&json!({"id": "s1", "title": "", "preview": preview}), None)
                .expect("a row")
                .title
        };
        assert_eq!(title("Rename the files"), "Rename the files");
        assert_eq!(
            title(
                "[OUT-OF-BAND USER MESSAGE — a direct message from the user, delivered once at..."
            ),
            ""
        );
        assert_eq!(title("[System: The active model for this chat has"), "");
        assert_eq!(
            summary(
                &json!({"id": "s1", "title": "Kept", "preview": "[System: x"}),
                None
            )
            .expect("a row")
            .title,
            "Kept"
        );
    }
}
