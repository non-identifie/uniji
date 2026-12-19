//! The typed failure claude-agent-acp and codex-acp send a client that declares
//! AIR's `sessionFailure`, under `_meta.jetbrains.air.sessionFailure` of a
//! `session_info_update` or of the prompt response.
//! Specified in the ACP backend page, § claude-agent-acp's AIR extension.

use std::sync::Arc;

use agent_client_protocol::v1::schema::{Meta, SessionNotification, SessionUpdate};
use serde::Deserialize;
use serde_json::{Value, json};
use uniji_protocol::entry::EntryId;
use uniji_protocol::entry::{EntryBody, ErrorBody, SESSION_FAILURE, SessionFailure};
use uniji_protocol::time::millis;
use uniji_server::air::AirName;

use crate::session_file::{Transcript, record_entry};
use crate::state::SharedState;

const ERROR_SEVERITY: &str = "error";
pub(crate) const ERROR_DATA_KEY: &str = "sessionFailure";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Payload {
    category: String,
    title: String,
    #[serde(default = "error_severity")]
    severity: String,
    #[serde(default)]
    details: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    actions: Vec<String>,
    /// RFC 3339.
    #[serde(default)]
    resets_at: Option<Value>,
}

fn error_severity() -> String {
    ERROR_SEVERITY.to_string()
}

/// A failure as the agent worded it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Reported {
    pub(crate) title: String,
    pub(crate) failure: SessionFailure,
}

impl Reported {
    #[must_use]
    pub(crate) fn entry(&self) -> EntryBody {
        EntryBody::Error(ErrorBody {
            message: self.title.clone(),
            code: Some(SESSION_FAILURE.to_string()),
            failure: Some(self.failure.clone()),
        })
    }

    /// The error a failed turn ends with, carrying the payload so
    /// `fail_turn` records the same `_sh.uniji/error` a mid-turn failure does.
    #[must_use]
    pub(crate) fn turn_error(&self) -> agent_client_protocol::Error {
        let mut error = agent_client_protocol::Error::internal_error()
            .data(json!({ ERROR_DATA_KEY: self.failure }));
        error.message.clone_from(&self.title);
        error
    }
}

/// The failure `meta` carries, when it is an error: a warning is a retry
/// still in progress, which ends nothing and leaves nothing to act on.
#[must_use]
pub(crate) fn read(meta: &Meta) -> Option<Reported> {
    let value = AirName::SessionFailure.read(meta)?;
    let payload = Payload::deserialize(value).ok()?;
    if payload.severity != ERROR_SEVERITY {
        return None;
    }
    Some(Reported {
        title: payload.title,
        failure: SessionFailure {
            category: payload.category,
            reason: payload.reason,
            details: payload.details,
            actions: payload.actions,
            resets_at: payload
                .resets_at
                .as_ref()
                .and_then(Value::as_str)
                .and_then(millis),
        },
    })
}

/// The failure a [`Reported::turn_error`] carries.
#[must_use]
pub(crate) fn from_error(error: &agent_client_protocol::Error) -> Option<SessionFailure> {
    let value: &Value = error.data.as_ref()?.get(ERROR_DATA_KEY)?;
    serde_json::from_value(value.clone()).ok()
}

/// Records the failure an update carries as an `_sh.uniji/error`, where it happened,
/// and returns its entry for the turn to interpose.
pub(crate) async fn take(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
    notification: &SessionNotification,
) -> Option<EntryId> {
    let SessionUpdate::SessionInfoUpdate(info) = &notification.update else {
        return None;
    };
    let reported = info.meta.as_ref().and_then(read)?;
    Some(record_entry(state, session_id, transcript, |_| reported.entry()).await)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(payload: &Value) -> Meta {
        let mut meta = Meta::new();
        meta.insert(
            "jetbrains".to_string(),
            json!({"air": {"version": 1, "sessionFailure": payload}}),
        );
        meta
    }

    fn rate_limited() -> Value {
        json!({
            "id": "s:session-error:e:1", "revision": 1, "category": "limit",
            "severity": "error", "title": "Claude is temporarily rate limited.",
            "reason": "rate_limit", "actions": ["retry"]
        })
    }

    #[test]
    fn an_error_payload_reads_into_its_category_and_actions() {
        let reported = read(&meta(&rate_limited())).expect("an error reads");
        assert_eq!(reported.title, "Claude is temporarily rate limited.");
        assert_eq!(reported.failure.category, "limit");
        assert_eq!(reported.failure.reason.as_deref(), Some("rate_limit"));
        assert_eq!(reported.failure.actions, ["retry"]);
    }

    #[test]
    fn a_refused_quota_keeps_when_it_resets() {
        let mut refused = rate_limited();
        refused["resetsAt"] = json!("2026-12-12T02:10:00.000Z");
        let reported = read(&meta(&refused)).expect("an error reads");
        assert_eq!(reported.failure.resets_at, Some(1_797_041_400_000));
        assert_eq!(
            from_error(&reported.turn_error()),
            Some(reported.failure.clone())
        );
    }

    #[test]
    fn a_failure_without_a_readable_reset_keeps_the_rest() {
        let resetting = |at: Value| {
            let mut payload = rate_limited();
            payload["resetsAt"] = at;
            payload
        };
        for payload in [
            rate_limited(),
            resetting(json!("noon")),
            resetting(json!(1_797_041_400)),
        ] {
            let reported = read(&meta(&payload)).expect("an error reads");
            assert_eq!(reported.failure.resets_at, None);
            assert_eq!(reported.failure.category, "limit");
        }
    }

    #[test]
    fn a_warning_is_not_a_failure() {
        let mut warning = rate_limited();
        warning["severity"] = json!("warning");
        assert_eq!(read(&meta(&warning)), None);
    }

    #[test]
    fn a_payload_without_a_title_is_not_read() {
        assert_eq!(
            read(&meta(&json!({"category": "limit", "actions": []}))),
            None
        );
    }

    #[test]
    fn meta_without_the_payload_is_not_a_failure() {
        let mut other = Meta::new();
        other.insert("jetbrains".to_string(), json!({"air": {"version": 1}}));
        assert_eq!(read(&other), None);
    }

    #[test]
    fn a_failed_turn_keeps_the_failure_in_its_error() {
        let reported = read(&meta(&rate_limited())).expect("an error reads");
        let error = reported.turn_error();
        assert_eq!(error.message, reported.title);
        assert_eq!(from_error(&error), Some(reported.failure));
    }

    #[test]
    fn an_error_without_the_payload_carries_no_failure() {
        let error = agent_client_protocol::Error::internal_error().data(json!({"x": 1}));
        assert_eq!(from_error(&error), None);
    }
}
