//! File links: the spans of an agent's text that name a file, and the
//! address a tool call's location is read through. The protocol specification's
//! *Transcript* page, § File links, and its *Tool calls* page state the rules.

use crate::meta::{self, key};
use agent_client_protocol_schema::MaybeUndefined;
use agent_client_protocol_schema::v2::{BlobResourceContents, Meta, ToolCallLocation};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::entry::{EntryBody, MessageMeta};

/// A span of text that names a file, and the file it names. A span may sit on a
/// URL, whose target is then the file. `start` and `end` are UTF-8 byte offsets into
/// the message's text blocks concatenated in order, `end` exclusive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct FileLink {
    /// Where the span starts.
    pub start: u32,
    /// Where the span ends, exclusive.
    pub end: u32,
    /// The file's `uniji://file/` address, of its canonical path, when it is text; its
    /// `uniji://media/` address otherwise.
    pub uri: String,
    /// The type read from the file's bytes, on a `uniji://media/` link; absent on a
    /// `uniji://file/` one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    /// The 1-based line the path named; absent when it named none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    /// The heading the link named; absent when it named none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heading: Option<String>,
}

/// The file links an agent message carries; empty for every other kind.
#[must_use]
pub fn message_links(body: &EntryBody) -> Vec<FileLink> {
    let EntryBody::AgentMessage(message) = body else {
        return Vec::new();
    };
    let MaybeUndefined::Value(meta) = &message.meta else {
        return Vec::new();
    };
    links_in(Some(meta), key::MESSAGE)
}

/// Sets an agent message's file links, clearing them when `links` is empty.
pub fn set_message_links(body: &mut EntryBody, links: &[FileLink]) {
    let EntryBody::AgentMessage(message) = body else {
        return;
    };
    let mut meta = match std::mem::take(&mut message.meta) {
        MaybeUndefined::Value(meta) => Some(meta),
        _ => None,
    };
    meta::update::<MessageMeta>(&mut meta, key::MESSAGE, |held| {
        held.links = (!links.is_empty()).then(|| links.to_vec());
    });
    message.meta = meta.map_or(MaybeUndefined::Undefined, MaybeUndefined::Value);
}

/// What Uniji marks on a resource's contents, under `sh.uniji/resource`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ResourceMeta {
    /// The file links in the resource's decoded text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub links: Option<Vec<FileLink>>,
}

/// What Uniji marks on a tool call's location, under `sh.uniji/location`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LocationMeta {
    /// The `uniji://file/` uri a client reads the location through.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
}

/// The links a `_sh.uniji/file/fetch` answer carries, offsets into the file's decoded text.
#[must_use]
pub fn blob_links(blob: &BlobResourceContents) -> Vec<FileLink> {
    links_in(blob.meta.as_ref(), key::RESOURCE)
}

/// Sets a `_sh.uniji/file/fetch` answer's file links, clearing them when `links` is empty.
pub fn set_blob_links(blob: &mut BlobResourceContents, links: &[FileLink]) {
    meta::update::<ResourceMeta>(&mut blob.meta, key::RESOURCE, |held| {
        held.links = (!links.is_empty()).then(|| links.to_vec());
    });
}

/// Each link read on its own, so one undecodable item leaves the others.
fn links_in(held: Option<&Meta>, object: &str) -> Vec<FileLink> {
    let Some(Value::Array(items)) = meta::member(held, object, "links") else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| serde_json::from_value(item.clone()).ok())
        .collect()
}

/// The `uniji://file/` uri a tool call's location carries, if any.
#[must_use]
pub fn location_uri(location: &ToolCallLocation) -> Option<&str> {
    meta::member(location.meta.as_ref(), key::LOCATION, "uri")?.as_str()
}

/// Sets the `uniji://file/` uri a client reads a tool call's location through.
pub fn set_location_uri(location: &mut ToolCallLocation, uri: &str) {
    meta::update::<LocationMeta>(&mut location.meta, key::LOCATION, |held| {
        held.uri = Some(uri.to_string());
    });
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::entry::v2;

    fn link(start: u32, end: u32, uri: &str, line: Option<u32>) -> FileLink {
        FileLink {
            start,
            end,
            uri: uri.to_string(),
            mime_type: None,
            line,
            heading: None,
        }
    }

    fn message() -> EntryBody {
        EntryBody::AgentMessage(v2::AgentMessage::new("m1"))
    }

    #[test]
    fn a_message_links_round_trip_through_meta() {
        let links = vec![
            link(3, 15, "uniji://file/a/b.rs", Some(12)),
            link(20, 24, "uniji://file/c.md", None),
        ];
        let mut body = message();
        set_message_links(&mut body, &links);
        assert_eq!(message_links(&body), links);
        assert_eq!(
            serde_json::to_value(&body).expect("encodes")["_meta"],
            json!({"sh.uniji/message": {"links": [
                {"start": 3, "end": 15, "uri": "uniji://file/a/b.rs", "line": 12},
                {"start": 20, "end": 24, "uri": "uniji://file/c.md"},
            ]}})
        );
    }

    #[test]
    fn setting_no_links_removes_the_key_and_keeps_other_meta() {
        let mut body: EntryBody = serde_json::from_value(json!({
            "sessionUpdate": "agent_message",
            "messageId": "m1",
            "_meta": {"sh.uniji/message": {"progressUpdate": true}},
        }))
        .expect("decodes");
        set_message_links(&mut body, &[link(0, 1, "uniji://file/a", None)]);
        set_message_links(&mut body, &[]);
        assert_eq!(message_links(&body), Vec::<FileLink>::new());
        assert_eq!(
            serde_json::to_value(&body).expect("encodes")["_meta"],
            json!({"sh.uniji/message": {"progressUpdate": true}})
        );
    }

    #[test]
    fn removing_the_only_links_leaves_no_meta() {
        let mut body = message();
        set_message_links(&mut body, &[link(0, 1, "uniji://file/a", None)]);
        set_message_links(&mut body, &[]);
        assert!(
            serde_json::to_value(&body)
                .expect("encodes")
                .get("_meta")
                .is_none()
        );
    }

    #[test]
    fn a_location_uri_round_trips_and_keeps_other_meta() {
        let mut location = v2::ToolCallLocation::new("/a/b.rs");
        assert_eq!(location_uri(&location), None);
        let mut meta = Meta::new();
        meta.insert("zed.dev/x".to_string(), json!(1));
        location.meta = Some(meta);
        set_location_uri(&mut location, "uniji://file/a/b.rs");
        assert_eq!(location_uri(&location), Some("uniji://file/a/b.rs"));
        assert_eq!(
            serde_json::to_value(&location).expect("encodes")["_meta"],
            json!({"zed.dev/x": 1, "sh.uniji/location": {"uri": "uniji://file/a/b.rs"}})
        );
    }

    #[test]
    fn a_heading_round_trips_and_a_path_link_writes_none() {
        let linked = FileLink {
            heading: Some("Setup".to_string()),
            ..link(0, 9, "uniji://file/a.md", None)
        };
        let mut body = message();
        set_message_links(
            &mut body,
            &[linked.clone(), link(10, 12, "uniji://file/b", None)],
        );
        assert_eq!(message_links(&body)[0], linked);
        assert_eq!(
            serde_json::to_value(&body).expect("encodes")["_meta"]["sh.uniji/message"]["links"],
            json!([
                {"start": 0, "end": 9, "uri": "uniji://file/a.md", "heading": "Setup"},
                {"start": 10, "end": 12, "uri": "uniji://file/b"},
            ])
        );
    }

    #[test]
    fn a_blob_links_round_trip_through_meta() {
        let links = vec![link(3, 15, "uniji://file/a/b.md", None)];
        let mut blob = BlobResourceContents::new("", "uniji://file/a.md");
        set_blob_links(&mut blob, &links);
        assert_eq!(blob_links(&blob), links);
        assert!(
            serde_json::to_value(&blob).expect("encodes")["_meta"]["sh.uniji/resource"]["links"]
                .is_array()
        );
        set_blob_links(&mut blob, &[]);
        assert!(blob.meta.is_none());
    }

    #[test]
    fn an_unreadable_links_member_reads_as_none() {
        let body: EntryBody = serde_json::from_value(json!({
            "sessionUpdate": "agent_message",
            "messageId": "m1",
            "_meta": {"sh.uniji/message": {"links": "x"}},
        }))
        .expect("decodes");
        assert_eq!(message_links(&body), Vec::<FileLink>::new());
    }

    #[test]
    fn an_unreadable_item_leaves_the_others() {
        let body: EntryBody = serde_json::from_value(json!({
            "sessionUpdate": "agent_message",
            "messageId": "m1",
            "_meta": {"sh.uniji/message": {"links": [
                {"start": 0},
                {"start": 1, "end": 2, "uri": "uniji://file/a"},
            ]}},
        }))
        .expect("decodes");
        assert_eq!(
            message_links(&body),
            vec![link(1, 2, "uniji://file/a", None)]
        );
    }
}
