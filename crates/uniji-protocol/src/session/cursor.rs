//! ACP's draft session cursors and the rewind that takes one. The protocol specification's
//! *Rewind* page states the rules.

use agent_client_protocol_schema::v2::{CursorUpdate, RewindSessionRequest};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{RewindMode, SessionId};
use crate::entry::v2;
use crate::meta::{self, key};

/// Decodes `session/rewind`'s params. ACP's type reads `_meta` leniently, so Uniji's member is
/// checked here: a mode that does not decode must not read as `conversation`.
///
/// # Errors
///
/// When `params`, or Uniji's member of its `_meta`, does not decode.
pub fn decode_rewind_session(params: Value) -> Result<RewindSessionRequest, serde_json::Error> {
    let request: RewindSessionRequest = serde_json::from_value(params)?;
    if let Some(held) = request
        .meta
        .as_ref()
        .and_then(|meta| meta.get(key::SESSION_REWIND))
    {
        serde_json::from_value::<SessionRewindMeta>(held.clone()).map_err(|error| {
            serde::de::Error::custom(format!("_meta[\"{}\"]: {error}", key::SESSION_REWIND))
        })?;
    }
    Ok(request)
}

/// What Uniji adds to `session/rewind`, under [`key::SESSION_REWIND`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SessionRewindMeta {
    /// What is taken back. Absent is the conversation, all ACP's rewind takes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<RewindMode>,
}

/// What Uniji adds to a cursor's `capabilities.rewind`, under [`key::SESSION_REWIND`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CursorRewindMeta {
    /// The modes this position serves. Never empty.
    pub modes: Vec<RewindMode>,
}

/// What a server mints a prompt's cursor with. A client never parses it.
const BEFORE_PROMPT: &str = "before:";

/// The cursor before the prompt `message_id`, accepted by `session/fork` when `fork`, and by
/// `session/rewind` in `modes` when there is one.
#[must_use]
pub fn prompt_cursor(message_id: &str, fork: bool, modes: &[RewindMode]) -> CursorUpdate {
    let rewind = (!modes.is_empty()).then(|| {
        let mut held = None;
        meta::put(
            &mut held,
            key::SESSION_REWIND,
            &CursorRewindMeta {
                modes: modes.to_vec(),
            },
        );
        v2::CursorRewindCapabilities::new().meta(held)
    });
    CursorUpdate::new(format!("{BEFORE_PROMPT}{message_id}"))
        .capabilities(
            v2::CursorCapabilities::new()
                .fork(fork.then(v2::CursorForkCapabilities::new))
                .rewind(rewind),
        )
        .anchor(v2::CursorAnchor::UserMessage(v2::CursorMessageAnchor::new(
            message_id.to_owned(),
            v2::CursorAnchorPosition::Before,
        )))
}

/// The prompt `cursor_id` lies before; `None` for an id [`prompt_cursor`] never mints.
#[must_use]
pub fn cursor_prompt(cursor_id: &str) -> Option<&str> {
    cursor_id
        .strip_prefix(BEFORE_PROMPT)
        .filter(|message_id| !message_id.is_empty())
}

/// ACP's draft `cursor_update` beside its session's id, live and never recorded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CursorUpdateNotification {
    /// The session the cursor is in.
    pub session_id: SessionId,
    /// ACP's upsert, unchanged, flattened beside the id.
    #[serde(flatten)]
    pub cursor: CursorUpdate,
}

/// ACP's draft `session_rewound` beside its session's id, live and never recorded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionRewoundNotification {
    /// The session that was rewound.
    pub session_id: SessionId,
    /// ACP's report, unchanged, flattened beside the id.
    #[serde(flatten)]
    pub rewound: v2::SessionRewound,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_prompt_cursor_is_anchored_before_its_prompt() {
        assert_eq!(
            serde_json::to_value(prompt_cursor("m1", true, &[RewindMode::Conversation])).unwrap(),
            json!({
                "cursorId": "before:m1",
                "capabilities": {
                    "fork": {},
                    "rewind": {"_meta": {"sh.uniji/sessionRewind": {"modes": ["conversation"]}}},
                },
                "anchor": {"type": "user_message", "messageId": "m1", "position": "before"},
            })
        );
        assert_eq!(
            serde_json::to_value(prompt_cursor("m1", true, &[])).unwrap()["capabilities"],
            json!({"fork": {}}),
            "a position no mode can rewind to advertises no rewind"
        );
    }

    #[test]
    fn a_cursor_names_its_prompt_and_nothing_else_does() {
        assert_eq!(cursor_prompt("before:m1"), Some("m1"));
        assert_eq!(cursor_prompt("before:before:m1"), Some("before:m1"));
        for foreign in ["after:m1", "before:", "m1", ""] {
            assert_eq!(cursor_prompt(foreign), None, "{foreign}");
        }
    }

    #[test]
    fn a_rewind_whose_mode_does_not_decode_is_refused_whole() {
        let rewind = |meta: Value| {
            decode_rewind_session(json!({
                "sessionId": "s", "cursorId": "before:m1",
                "_meta": {"sh.uniji/sessionRewind": meta},
            }))
        };
        assert!(rewind(json!({"mode": 3})).is_err());
        assert!(rewind(json!({"mode": "both"})).is_ok());
        assert!(rewind(json!({})).is_ok());
    }

    #[test]
    fn a_cursor_that_is_no_string_is_refused() {
        for cursor in [json!(1), json!(true), json!({"id": "c"})] {
            let params = json!({"sessionId": "s", "cursorId": cursor});
            assert!(
                crate::session::decode_fork_session(params.clone()).is_err(),
                "{params}"
            );
            assert!(decode_rewind_session(params.clone()).is_err(), "{params}");
        }
    }
}
