//! External links: the spans of a message's text that lead to another system. The protocol
//! specification's *Transcript* page, § External links, states the rules.

use agent_client_protocol_schema::MaybeUndefined;
use agent_client_protocol_schema::v2::Meta;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::entry::{EntryBody, MessageMeta, v2};
use crate::meta::{self, key};

/// A span of text that refers to another system, and how to draw it.
/// `start` and `end` are UTF-8 byte offsets into the message's text blocks
/// concatenated in order, `end` exclusive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ExternalLink {
    /// Where the span starts.
    pub start: u32,
    /// Where the span ends, exclusive.
    pub end: u32,
    /// Where it leads, an `http` or `https` address.
    pub url: String,
    /// The short form to draw.
    pub label: String,
    /// The name of the mark to draw beside it.
    pub glyph: String,
    /// The name of the rule that matched.
    pub rule: String,
}

/// The external links a user's or an agent's message carries; empty for every other kind.
#[must_use]
pub fn message_external_links(body: &EntryBody) -> Vec<ExternalLink> {
    let (EntryBody::UserMessage(v2::UserMessage { meta, .. })
    | EntryBody::AgentMessage(v2::AgentMessage { meta, .. })) = body
    else {
        return Vec::new();
    };
    let MaybeUndefined::Value(held) = meta else {
        return Vec::new();
    };
    let Some(Value::Array(items)) = meta::member(Some(held), key::MESSAGE, "externalLinks") else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| serde_json::from_value(item.clone()).ok())
        .collect()
}

/// Sets the external links of a user's or an agent's message, clearing them when `links` is empty.
pub fn set_message_external_links(body: &mut EntryBody, links: &[ExternalLink]) {
    let (EntryBody::UserMessage(v2::UserMessage { meta, .. })
    | EntryBody::AgentMessage(v2::AgentMessage { meta, .. })) = body
    else {
        return;
    };
    let mut held: Option<Meta> = match std::mem::take(meta) {
        MaybeUndefined::Value(held) => Some(held),
        _ => None,
    };
    meta::update::<MessageMeta>(&mut held, key::MESSAGE, |marks| {
        marks.external_links = (!links.is_empty()).then(|| links.to_vec());
    });
    *meta = held.map_or(MaybeUndefined::Undefined, MaybeUndefined::Value);
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::entry::{Delivery, delivery, mark_delivery};

    fn link(start: u32, end: u32) -> ExternalLink {
        ExternalLink {
            start,
            end,
            url: "https://example.com/items/7".to_string(),
            label: "items#7".to_string(),
            glyph: "example".to_string(),
            rule: "example-item".to_string(),
        }
    }

    #[test]
    fn external_links_survive_a_round_trip_on_a_prompt_and_a_reply() {
        for mut body in [
            EntryBody::UserMessage(v2::UserMessage::new("m1")),
            EntryBody::AgentMessage(v2::AgentMessage::new("m1")),
        ] {
            set_message_external_links(&mut body, &[link(0, 27)]);
            assert_eq!(message_external_links(&body), [link(0, 27)]);
            assert_eq!(
                serde_json::to_value(&body).expect("encodes")["_meta"],
                json!({"sh.uniji/message": {"externalLinks": [{
                    "start": 0, "end": 27, "url": "https://example.com/items/7",
                    "label": "items#7", "glyph": "example", "rule": "example-item",
                }]}})
            );
            set_message_external_links(&mut body, &[]);
            assert!(
                serde_json::to_value(&body)
                    .expect("encodes")
                    .get("_meta")
                    .is_none()
            );
        }
    }

    #[test]
    fn a_thought_carries_no_external_link() {
        let mut body = EntryBody::AgentThought(v2::AgentThought::new("m1"));
        set_message_external_links(&mut body, &[link(0, 27)]);
        assert_eq!(message_external_links(&body), []);
    }

    #[test]
    fn an_undecodable_external_link_leaves_the_others() {
        let body: EntryBody = serde_json::from_value(json!({
            "sessionUpdate": "agent_message",
            "messageId": "m1",
            "_meta": {"sh.uniji/message": {"externalLinks": [{"start": "x"}, link(1, 28)]}},
        }))
        .expect("decodes");
        assert_eq!(message_external_links(&body), [link(1, 28)]);
    }

    #[test]
    fn setting_external_links_keeps_a_prompts_delivery() {
        let nightly = Delivery {
            name: "nightly".to_string(),
            hook: false,
        };
        let mut body = EntryBody::UserMessage(mark_delivery(v2::UserMessage::new("m1"), &nightly));
        set_message_external_links(&mut body, &[link(0, 27)]);
        let EntryBody::UserMessage(message) = &body else {
            panic!("a user message, not {body:?}");
        };
        assert_eq!(delivery(message), Some(nightly));
    }
}
