//! A bot's canonical chat, marked on its row under `_meta["sh.uniji/bot"]`.

use serde::{Deserialize, Serialize};
use uniji_protocol::RpcError;
use uniji_protocol::session::SessionInfo;

/// The row's `_meta` key, beside `sh.uniji/session`.
pub const BOT_KEY: &str = "sh.uniji/bot";

/// A persistent conversation kept for a named agent; the row's title is the bot's name.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Bot {
    /// A `uniji://media/` uri `_sh.uniji/file/fetch` resolves; absent when the bot has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avatar: Option<String>,
}

/// Marks `row` as a bot's chat.
pub fn mark(row: &mut SessionInfo, bot: &Bot) {
    row.set_extension(BOT_KEY, bot);
}

/// `None` for an ordinary session, and for a `sh.uniji/bot` this build cannot read.
#[must_use]
pub fn of(row: &SessionInfo) -> Option<Bot> {
    row.extension(BOT_KEY)
}

/// The refusal of a write a bot's chat does not take.
pub fn session_is_bot(message: impl Into<String>) -> RpcError {
    RpcError::invalid_params(message).with_member("reason", "sessionIsBot")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn row(meta: &serde_json::Value) -> SessionInfo {
        serde_json::from_value(json!({
            "sessionId": "s", "title": "Marcel", "cwd": null,
            "_meta": meta,
        }))
        .expect("a row")
    }

    fn session() -> serde_json::Value {
        json!({
            "agent": "hermes", "createdAt": 1, "state": "idle",
            "lastError": null, "headline": null, "capabilities": {}, "promptCapabilities": {},
            "archivedAt": null, "usage": null, "account": null, "settings": null,
            "checkout": null, "lastPromptAt": null, "turnStartedAt": null,
            "agentSessionId": null,
        })
    }

    #[test]
    fn a_bot_sits_beside_the_session_key() {
        let mut read = row(&json!({"sh.uniji/session": session()}));
        assert_eq!(of(&read), None);
        mark(
            &mut read,
            &Bot {
                avatar: Some("uniji://media/a".into()),
            },
        );
        let written = serde_json::to_value(&read).expect("serializes");
        assert_eq!(
            written["_meta"]["sh.uniji/bot"],
            json!({"avatar": "uniji://media/a"})
        );
        assert!(written["_meta"]["sh.uniji/session"].get("bot").is_none());
        assert_eq!(of(&row(&written["_meta"])), of(&read));
    }

    #[test]
    fn an_undecodable_bot_is_no_bot() {
        assert_eq!(
            of(&row(
                &json!({"sh.uniji/session": session(), "sh.uniji/bot": 3})
            )),
            None
        );
    }

    #[test]
    fn the_refusal_names_its_reason() {
        assert_eq!(session_is_bot("m").reason(), Some("sessionIsBot"));
    }
}
