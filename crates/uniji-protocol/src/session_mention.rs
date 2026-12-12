//! Session mentions: the spans of an agent's text that name another session. The protocol
//! specification's *Transcript* page, § Session mentions, states the rules.

use agent_client_protocol_schema::MaybeUndefined;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::entry::{EntryBody, MessageMeta};
use crate::meta::{self, key};

/// A span of text that names a session, and the session it names.
/// `start` and `end` are UTF-8 byte offsets into the message's text blocks
/// concatenated in order, `end` exclusive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionMention {
    /// Where the span starts.
    pub start: u32,
    /// Where the span ends, exclusive.
    pub end: u32,
    /// The session, one the server lists.
    pub session_id: String,
}

/// The sessions an agent message names; empty for every other kind.
#[must_use]
pub fn message_mentions(body: &EntryBody) -> Vec<SessionMention> {
    let EntryBody::AgentMessage(message) = body else {
        return Vec::new();
    };
    let MaybeUndefined::Value(held) = &message.meta else {
        return Vec::new();
    };
    let Some(Value::Array(items)) = meta::member(Some(held), key::MESSAGE, "sessionLinks") else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| serde_json::from_value(item.clone()).ok())
        .collect()
}

/// Sets the sessions an agent message names, clearing them when `mentions` is empty.
pub fn set_message_mentions(body: &mut EntryBody, mentions: &[SessionMention]) {
    let EntryBody::AgentMessage(message) = body else {
        return;
    };
    let mut meta = match std::mem::take(&mut message.meta) {
        MaybeUndefined::Value(meta) => Some(meta),
        _ => None,
    };
    meta::update::<MessageMeta>(&mut meta, key::MESSAGE, |held| {
        held.session_links = (!mentions.is_empty()).then(|| mentions.to_vec());
    });
    message.meta = meta.map_or(MaybeUndefined::Undefined, MaybeUndefined::Value);
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::entry::v2;
    use crate::file_link::{FileLink, message_links, set_message_links};

    fn mention(start: u32, end: u32, session_id: &str) -> SessionMention {
        SessionMention {
            start,
            end,
            session_id: session_id.to_string(),
        }
    }

    fn message() -> EntryBody {
        EntryBody::AgentMessage(v2::AgentMessage::new("m1"))
    }

    fn meta_of(body: &EntryBody) -> Value {
        serde_json::to_value(body).expect("encodes")["_meta"].clone()
    }

    #[test]
    fn mentions_survive_a_round_trip() {
        let mentions = vec![mention(0, 8, "a:1:x"), mention(12, 20, "a:1:y")];
        let mut body = message();
        set_message_mentions(&mut body, &mentions);
        assert_eq!(message_mentions(&body), mentions);
        assert_eq!(
            meta_of(&body),
            json!({"sh.uniji/message": {"sessionLinks": [
                {"start": 0, "end": 8, "sessionId": "a:1:x"},
                {"start": 12, "end": 20, "sessionId": "a:1:y"},
            ]}})
        );
    }

    #[test]
    fn an_undecodable_mention_leaves_the_others() {
        let body: EntryBody = serde_json::from_value(json!({
            "sessionUpdate": "agent_message",
            "messageId": "m1",
            "_meta": {"sh.uniji/message": {"sessionLinks": [
                {"start": "x"},
                {"start": 1, "end": 3, "sessionId": "a:1:x"},
            ]}},
        }))
        .expect("decodes");
        assert_eq!(message_mentions(&body), vec![mention(1, 3, "a:1:x")]);
    }

    #[test]
    fn setting_mentions_keeps_the_file_links() {
        let link = FileLink {
            start: 0,
            end: 3,
            uri: "uniji://file/a.b".to_string(),
            mime_type: None,
            line: None,
            heading: None,
        };
        let mut body = message();
        set_message_links(&mut body, std::slice::from_ref(&link));
        set_message_mentions(&mut body, &[mention(4, 12, "a:1:x")]);
        assert_eq!(message_links(&body), vec![link]);
        assert_eq!(message_mentions(&body), vec![mention(4, 12, "a:1:x")]);
    }

    #[test]
    fn clearing_mentions_drops_the_member() {
        let mut body = message();
        set_message_mentions(&mut body, &[mention(0, 8, "a:1:x")]);
        assert_eq!(message_mentions(&body).len(), 1);
        set_message_mentions(&mut body, &[]);
        assert_eq!(meta_of(&body), Value::Null);
    }
}
