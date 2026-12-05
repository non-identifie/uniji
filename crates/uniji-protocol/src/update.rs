//! ACP's `session/update`, as a Uniji server sends it: ACP's update, with
//! Uniji's sequencing and entry envelope in the notification's `_meta`. The
//! protocol specification's *Transcript* page, § Notifications, states the
//! rules.

use std::borrow::Cow;

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::entry::{self, BodyPatch, EntryBody, EntryId, TranscriptEntry, TurnIndex, v2};
use crate::sequence::SeqMeta;
use crate::session::SessionId;

/// The method every session update rides.
pub const SESSION_UPDATE: &str = "session/update";

/// `session/update`'s params.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionUpdateNotification {
    /// The session the update belongs to.
    pub session_id: SessionId,
    /// ACP's update: an entry's body, an item's chunk or patch, or a session update.
    #[schemars(schema_with = "update_schema")]
    pub update: Value,
    /// Uniji's members, absent on an update that carries none.
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<SessionUpdateMeta>,
}

fn update_schema(generator: &mut SchemaGenerator) -> Schema {
    json_schema!({
        "anyOf": [
            generator.subschema_for::<EntryBody>(),
            generator.subschema_for::<BodyPatch>(),
            generator.subschema_for::<v2::SessionUpdate>(),
        ]
    })
}

/// The `_meta` of a `session/update`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SessionUpdateMeta {
    /// Where the update sits on its topic, when it was recorded.
    #[serde(
        rename = "sh.uniji/seq",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub seq: Option<SeqMeta>,
    /// The transcript entry the update adds, grows or patches.
    #[serde(
        rename = "sh.uniji/entry",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub entry: Option<EntryMeta>,
}

/// What a `session/update` carrying an entry's envelope does to the transcript.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum EntryOp {
    /// Adds `update`, whole, as a new entry.
    Add,
    /// Appends `update`, the item's chunk, to the entry.
    Append,
    /// Patches the entry's body with `update`.
    Patch,
    /// An operation this version does not know, kept as received. Its update is ignored.
    #[serde(untagged)]
    Other(String),
}

/// An entry's envelope: which entry, what `op` does to it, and its times. An
/// `add` carries the entry's four stamps, an `append` or a `patch` when it was made.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntryMeta {
    /// The entry's id within its transcript.
    #[serde(deserialize_with = "entry::minted_id")]
    pub id: EntryId,
    /// What the update does to the entry.
    pub op: EntryOp,
    /// A whole entry's turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<TurnIndex>,
    /// When a whole entry was opened.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recorded_at: Option<u64>,
    /// When a whole entry last moved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<u64>,
    /// When a chunk or a patch was made; 0 when unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<u64>,
}

impl EntryMeta {
    /// The envelope of a whole entry, added.
    #[must_use]
    pub fn add(entry: &TranscriptEntry) -> Self {
        Self {
            id: entry.id,
            op: EntryOp::Add,
            turn: Some(entry.turn),
            recorded_at: Some(entry.recorded_at),
            updated_at: Some(entry.updated_at),
            at: None,
        }
    }

    /// The envelope of a chunk appended to the entry `id`.
    #[must_use]
    pub fn append(id: EntryId, at: u64) -> Self {
        Self::mutation(EntryOp::Append, id, at)
    }

    /// The envelope of a patch to the entry `id`.
    #[must_use]
    pub fn patch(id: EntryId, at: u64) -> Self {
        Self::mutation(EntryOp::Patch, id, at)
    }

    fn mutation(op: EntryOp, id: EntryId, at: u64) -> Self {
        Self {
            id,
            op,
            turn: None,
            recorded_at: None,
            updated_at: None,
            at: Some(at),
        }
    }
}

impl JsonSchema for EntryMeta {
    fn schema_name() -> Cow<'static, str> {
        "EntryMeta".into()
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "description": "An entry's envelope: which entry, what `op` does to it, and its times. An `add` carries `turn`, `recordedAt` and `updatedAt`; an `append` or a `patch` carries `at`.",
            "type": "object",
            "properties": {
                "id": { "type": "integer", "minimum": 1 },
                "op": generator.subschema_for::<EntryOp>(),
                "turn": { "type": "integer", "minimum": 0 },
                "recordedAt": { "type": "integer", "minimum": 0 },
                "updatedAt": { "type": "integer", "minimum": 0 },
                "at": { "type": "integer", "minimum": 0 }
            },
            "required": ["id", "op"]
        })
    }
}

/// What Uniji adds to ACP's `usage_update`, under the update's `sh.uniji/usage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct UsageMeta {
    /// When the reading was taken, in Unix epoch milliseconds.
    pub measured_at: u64,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn entry() -> TranscriptEntry {
        serde_json::from_value(json!({
            "id": 8, "turn": 1, "recordedAt": 1_758_870_005_000_u64, "updatedAt": 0,
            "body": {"sessionUpdate": "agent_message", "messageId": "msg_3", "content": []}
        }))
        .unwrap()
    }

    #[test]
    fn an_added_entrys_envelope_is_its_op_and_its_four_stamps() {
        assert_eq!(
            serde_json::to_value(EntryMeta::add(&entry())).unwrap(),
            json!({"id": 8, "op": "add", "turn": 1,
                   "recordedAt": 1_758_870_005_000_u64, "updatedAt": 0})
        );
    }

    #[test]
    fn a_mutations_envelope_is_its_op_and_when_it_was_made() {
        for (meta, op) in [
            (EntryMeta::append(8, 5), "append"),
            (EntryMeta::patch(8, 5), "patch"),
        ] {
            assert_eq!(
                serde_json::to_value(&meta).unwrap(),
                json!({"id": 8, "op": op, "at": 5})
            );
        }
    }

    #[test]
    fn an_unknown_op_is_kept_as_received() {
        let sent = json!({"id": 8, "op": "reorder", "at": 5});
        let meta: EntryMeta = serde_json::from_value(sent.clone()).unwrap();
        assert_eq!(meta.op, EntryOp::Other("reorder".to_string()));
        assert_eq!(serde_json::to_value(&meta).unwrap(), sent);
    }

    #[test]
    fn an_envelope_without_an_op_does_not_decode() {
        assert!(serde_json::from_value::<EntryMeta>(json!({"id": 8, "recordedAt": 5})).is_err());
    }

    #[test]
    fn an_update_naming_no_positive_entry_id_does_not_decode() {
        for envelope in [
            json!({"id": 0, "op": "patch", "at": 1}),
            json!({"op": "append", "at": 1}),
            json!({"op": "add", "turn": 0, "recordedAt": 1, "updatedAt": 0}),
        ] {
            assert!(
                serde_json::from_value::<EntryMeta>(envelope.clone()).is_err(),
                "{envelope}"
            );
        }
    }

    #[test]
    fn a_session_update_round_trips_the_first_example_frame() {
        let params = json!({
            "sessionId": "s1",
            "update": {"sessionUpdate": "agent_message", "messageId": "msg_3",
                       "content": [{"type": "text", "text": "Sure — "}]},
            "_meta": {
                "sh.uniji/seq": {"seq": 41, "topic": "session:s1"},
                "sh.uniji/entry": {"id": 8, "op": "add", "turn": 1, "recordedAt": 1_758_870_005_000_u64, "updatedAt": 0}
            }
        });
        let decoded: SessionUpdateNotification = serde_json::from_value(params.clone()).unwrap();
        assert_eq!(
            decoded
                .meta
                .as_ref()
                .and_then(|m| m.seq.as_ref())
                .map(|s| s.seq),
            Some(41)
        );
        assert_eq!(serde_json::to_value(&decoded).unwrap(), params);
    }
}
