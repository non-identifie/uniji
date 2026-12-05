//! An opened session's transcript, read one entry at a time and folded live.
//!
//! The rules are the protocol's: an entry this client cannot read costs that
//! entry only, a pushed update the snapshot already holds is dropped by its
//! sequence number, and a chunk or a patch reaches the entry its id names.

use serde_json::Value;

use uniji_protocol::entry::{
    BodyPatch, ChunkTarget, EntryBody, EntryId, TranscriptEntry, UnknownBody,
};
use uniji_protocol::sequence::Seq;
use uniji_protocol::update::{EntryMeta, EntryOp, SessionUpdateNotification};

/// A session's transcript as its backend last sent it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Transcript {
    entries: Vec<TranscriptEntry>,
    seq: Seq,
}

impl Transcript {
    /// Reads the result of `_sh.uniji/session/open`, each entry on its own.
    ///
    /// # Errors
    ///
    /// When the result lacks a member every snapshot carries.
    pub fn opened(result: &Value) -> Result<Self, String> {
        fn held<'a, T>(
            result: &'a Value,
            member: &str,
            read: impl Fn(&'a Value) -> Option<T>,
        ) -> Result<T, String> {
            result
                .get(member)
                .and_then(read)
                .ok_or_else(|| format!("the answer holds no {member}"))
        }
        let entries = held(result, "transcript", Value::as_array)?;
        let seq = held(result, "seq", Value::as_u64)?;
        held(result, "state", Value::as_str)?;
        held(result, "pendingPermissions", Value::as_array)?;
        held(result, "pendingElicitations", Value::as_array)?;
        Ok(Self {
            entries: entries.iter().filter_map(read_entry).collect(),
            seq,
        })
    }

    /// The entries, oldest first. One this client could not read is held as
    /// [`EntryBody::Unknown`], with what was sent, unless it carried no id.
    pub fn entries(&self) -> &[TranscriptEntry] {
        &self.entries
    }

    /// The sequence number the snapshot reflects.
    pub(crate) fn seq(&self) -> Seq {
        self.seq
    }

    /// Folds a `session/update` in. Returns whether the transcript changed: an
    /// update the snapshot already reflects, one that carries no entry, and a
    /// chunk or a patch no held entry takes all change nothing.
    pub fn fold(&mut self, update: SessionUpdateNotification) -> bool {
        let Some(meta) = update.meta else {
            return false;
        };
        let Some(entry) = meta.entry else {
            return false;
        };
        if meta.seq.is_some_and(|sequenced| sequenced.seq <= self.seq) {
            return false;
        }
        match entry.op {
            EntryOp::Add => self.add(&entry, &update.update),
            EntryOp::Append => self.held(entry.id).is_some_and(|held| {
                let moved = ChunkTarget::of_update(&update.update).is_some_and(|target| {
                    let chunk = update.update.get(target.member());
                    chunk.is_some_and(|chunk| held.body.append(&target, chunk).is_ok())
                });
                stamp(held, &entry, moved)
            }),
            EntryOp::Patch => self.held(entry.id).is_some_and(|held| {
                let moved = serde_json::from_value::<BodyPatch>(update.update)
                    .is_ok_and(|patch| held.body.patch(&patch).is_ok());
                stamp(held, &entry, moved)
            }),
            _ => false,
        }
    }

    fn add(&mut self, entry: &EntryMeta, body: &Value) -> bool {
        if self.entries.iter().any(|held| held.id == entry.id) {
            return false;
        }
        self.entries.push(TranscriptEntry {
            id: entry.id,
            turn: entry.turn.unwrap_or_default(),
            recorded_at: entry.recorded_at.unwrap_or_default(),
            updated_at: entry.updated_at.unwrap_or_default(),
            body: read_body(body),
        });
        true
    }

    /// Searched from the newest: the entry a turn streams into is among the last.
    fn held(&mut self, id: EntryId) -> Option<&mut TranscriptEntry> {
        self.entries.iter_mut().rev().find(|held| held.id == id)
    }
}

impl FromIterator<TranscriptEntry> for Transcript {
    fn from_iter<Entries: IntoIterator<Item = TranscriptEntry>>(entries: Entries) -> Self {
        Self {
            entries: entries.into_iter().collect(),
            seq: 0,
        }
    }
}

fn stamp(held: &mut TranscriptEntry, entry: &EntryMeta, moved: bool) -> bool {
    if moved {
        held.updated_at = entry.at.unwrap_or_default();
    }
    moved
}

/// One entry of a transcript as sent, `None` without a positive id. An entry that
/// does not decode keeps the stamps that do, and holds its body whole as
/// [`EntryBody::Unknown`]; one whose body is no object, or a stamp no number, is
/// held whole the same way.
pub fn read_entry(sent: &Value) -> Option<TranscriptEntry> {
    if let Ok(entry) = serde_json::from_value(sent.clone()) {
        return Some(entry);
    }
    let id = sent
        .get("id")
        .and_then(Value::as_u64)
        .filter(|id| *id > 0)?;
    let stamp = |name: &str| sent.get(name).and_then(Value::as_u64).unwrap_or(0);
    let stamped = ["turn", "recordedAt", "updatedAt"]
        .iter()
        .all(|name| sent.get(*name).is_none_or(Value::is_u64));
    let body = match sent.get("body") {
        Some(body) if body.is_object() && stamped => read_body(body),
        _ => unreadable(sent),
    };
    Some(TranscriptEntry {
        id,
        turn: stamp("turn"),
        recorded_at: stamp("recordedAt"),
        updated_at: stamp("updatedAt"),
        body,
    })
}

fn read_body(sent: &Value) -> EntryBody {
    serde_json::from_value(sent.clone()).unwrap_or_else(|_| unreadable(sent))
}

fn unreadable(sent: &Value) -> EntryBody {
    EntryBody::Unknown(UnknownBody::relayed(sent.clone()))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn opened(transcript: &Value, seq: u64) -> Transcript {
        Transcript::opened(&answer(transcript, seq)).expect("a transcript is read")
    }

    fn answer(transcript: &Value, seq: u64) -> Value {
        json!({
            "sessionId": "s", "transcript": transcript, "seq": seq, "state": "idle",
            "pendingPermissions": [], "pendingElicitations": [],
        })
    }

    fn message(id: u64, text: &str) -> Value {
        json!({
            "id": id, "turn": 0, "recordedAt": 5, "updatedAt": 0,
            "body": {
                "sessionUpdate": "agent_message",
                "messageId": format!("m{id}"),
                "content": [{"type": "text", "text": text}],
            },
        })
    }

    fn pushed(update: &Value, entry: &Value, seq: Option<u64>) -> SessionUpdateNotification {
        let mut meta = json!({"sh.uniji/entry": entry});
        if let Some(seq) = seq {
            meta["sh.uniji/seq"] = json!({"seq": seq, "topic": "session:s"});
        }
        serde_json::from_value(json!({"sessionId": "s", "update": update, "_meta": meta}))
            .expect("an update decodes")
    }

    fn texts(transcript: &Transcript) -> Vec<Option<String>> {
        transcript
            .entries()
            .iter()
            .map(|entry| entry.body.text())
            .collect()
    }

    #[test]
    fn an_entry_that_does_not_decode_costs_that_entry_only() {
        let undecodable = json!({
            "id": 2, "turn": 0, "recordedAt": 6,
            "body": {"sessionUpdate": "agent_message", "content": "no message id, no list"},
        });
        let transcript = opened(
            &json!([
                message(1, "before"),
                undecodable,
                {"id": 3, "body": 7},
                message(4, "after"),
            ]),
            9,
        );

        assert_eq!(
            texts(&transcript),
            [
                Some("before".to_string()),
                None,
                None,
                Some("after".to_string())
            ]
        );
        let unread = &transcript.entries()[1];
        assert_eq!(
            (unread.id, unread.recorded_at),
            (2, 6),
            "its stamps are kept"
        );
        assert_eq!(
            unread.body,
            EntryBody::Unknown(UnknownBody::relayed(undecodable["body"].clone()))
        );
        let unplaced = &transcript.entries()[2];
        assert_eq!(unplaced.id, 3);
        assert_eq!(
            unplaced.body,
            EntryBody::Unknown(UnknownBody::relayed(json!({"id": 3, "body": 7})))
        );

        let mut unstamped = message(5, "a body that would decode");
        unstamped["turn"] = json!("five");
        let read = read_entry(&unstamped).expect("it has an id");
        assert_eq!((read.id, read.recorded_at), (5, 5));
        assert_eq!(
            read.body,
            EntryBody::Unknown(UnknownBody::relayed(unstamped)),
            "an entry whose turn is no number is not drawn as the message it holds"
        );
    }

    #[test]
    fn an_entry_without_an_id_is_dropped_alone() {
        let with_id = |id: &Value| {
            let mut entry = message(2, "no id");
            entry["id"] = id.clone();
            entry
        };
        let mut without = message(2, "no id");
        without.as_object_mut().expect("an object").remove("id");
        let transcript = opened(
            &json!([
                message(1, "before"),
                without,
                with_id(&json!(0)),
                with_id(&json!("five")),
                message(6, "after"),
            ]),
            9,
        );
        let ids: Vec<_> = transcript.entries().iter().map(|entry| entry.id).collect();
        assert_eq!(ids, [1, 6]);
    }

    #[test]
    fn an_answer_without_a_member_every_snapshot_carries_is_refused() {
        for member in [
            "transcript",
            "seq",
            "state",
            "pendingPermissions",
            "pendingElicitations",
        ] {
            let mut partial = answer(&json!([]), 1);
            assert!(Transcript::opened(&partial).is_ok());
            partial.as_object_mut().expect("an object").remove(member);
            assert!(Transcript::opened(&partial).is_err(), "{member}");
        }
    }

    #[test]
    fn an_update_the_snapshot_holds_is_dropped_by_its_seq() {
        let mut transcript = opened(&json!([message(1, "held")]), 9);
        let chunk = json!({
            "sessionUpdate": "agent_message_chunk", "messageId": "m1",
            "content": {"type": "text", "text": " again"},
        });
        let mutation = json!({"id": 1, "op": "append", "at": 7});

        assert!(!transcript.fold(pushed(&chunk, &mutation, Some(9))));
        assert!(transcript.fold(pushed(&chunk, &mutation, Some(10))));
        assert!(
            transcript.fold(pushed(&chunk, &mutation, None)),
            "an update with no seq is live only, and no snapshot covers it"
        );
        assert_eq!(texts(&transcript), [Some("held again again".to_string())]);
        assert_eq!(transcript.entries()[0].updated_at, 7);
    }

    #[test]
    fn a_message_from_another_session_grows_by_its_chunk() {
        let sent = json!({"id": 1, "turn": 0, "recordedAt": 5, "updatedAt": 0, "body": {
            "sessionUpdate": "session_message", "messageId": "m1", "senderSessionId": "lead",
            "content": [{"type": "text", "text": "Review"}],
        }});
        let mut transcript = opened(&json!([sent]), 0);
        let chunk = json!({
            "sessionUpdate": "session_message_chunk", "messageId": "m1",
            "content": {"type": "text", "text": " the fix"},
        });

        assert!(transcript.fold(pushed(
            &chunk,
            &json!({"id": 1, "op": "append", "at": 7}),
            Some(1)
        )));
        assert!(matches!(
            transcript.entries()[0].body,
            EntryBody::SessionMessage(_)
        ));
        assert_eq!(texts(&transcript), [Some("Review the fix".to_string())]);
    }

    #[test]
    fn an_unknown_tag_relayed_raw_reads_as_unknown_live_and_in_a_snapshot() {
        let raw = json!({"sessionUpdate": "hologram", "shimmer": 4});
        let held = json!({"id": 1, "turn": 0, "recordedAt": 5, "updatedAt": 0, "body": raw});
        let mut transcript = opened(&json!([held]), 0);
        let whole = json!({"id": 2, "op": "add", "turn": 0, "recordedAt": 8, "updatedAt": 0});

        assert!(transcript.fold(pushed(&raw, &whole, Some(1))));

        for entry in transcript.entries() {
            assert_eq!(
                entry.body,
                EntryBody::Unknown(UnknownBody::relayed(raw.clone()))
            );
            assert_eq!(serde_json::to_value(&entry.body).unwrap(), raw);
        }
        assert_eq!(transcript.entries().len(), 2);
    }

    #[test]
    fn a_whole_entry_is_added_once_and_an_undecodable_one_is_kept() {
        let mut transcript = opened(&json!([message(1, "held")]), 0);
        let whole =
            |id: u64| json!({"id": id, "op": "add", "turn": 1, "recordedAt": 8, "updatedAt": 0});
        let body = message(2, "next")["body"].clone();

        assert!(transcript.fold(pushed(&body, &whole(2), Some(1))));
        assert!(
            !transcript.fold(pushed(&body, &whole(2), Some(2))),
            "a server mints an id once, so this is a repeat"
        );
        let newer = json!({"sessionUpdate": "agent_message", "content": 3});
        assert!(transcript.fold(pushed(&newer, &whole(3), Some(3))));

        assert_eq!(
            texts(&transcript),
            [Some("held".to_string()), Some("next".to_string()), None]
        );
        assert_eq!(transcript.entries()[1].turn, 1);
        assert!(matches!(
            transcript.entries()[2].body,
            EntryBody::Unknown(_)
        ));
    }

    #[test]
    fn a_patch_reaches_the_entry_its_id_names() {
        let call = json!({
            "id": 2, "turn": 0, "recordedAt": 5, "updatedAt": 0,
            "body": {
                "sessionUpdate": "tool_call_update", "toolCallId": "c1",
                "title": "Read src/lib.rs", "kind": "read", "status": "pending",
            },
        });
        let mut transcript = opened(&json!([message(1, "held"), call]), 0);
        let patch = json!({
            "sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "completed",
        });

        assert!(
            !transcript.fold(pushed(
                &patch,
                &json!({"id": 1, "op": "patch", "at": 9}),
                None
            )),
            "a patch of another kind is ignored"
        );
        assert!(
            !transcript.fold(pushed(
                &patch,
                &json!({"id": 7, "op": "patch", "at": 9}),
                None
            )),
            "so is one naming an entry not held"
        );
        assert!(transcript.fold(pushed(
            &patch,
            &json!({"id": 2, "op": "patch", "at": 9}),
            None
        )));

        let EntryBody::ToolCallUpdate(patched) = &transcript.entries()[1].body else {
            panic!("the call is still a call");
        };
        assert_eq!(
            serde_json::to_value(patched).expect("encodes")["status"],
            "completed"
        );
        assert_eq!(transcript.entries()[1].updated_at, 9);
    }

    #[test]
    fn an_unknown_op_and_an_unknown_chunk_leave_the_entry_as_it_was() {
        let mut transcript = opened(&json!([message(1, "held")]), 0);
        let before = transcript.entries().to_vec();
        let chunk = |tag: &str| {
            json!({
                "sessionUpdate": tag, "messageId": "m1",
                "content": {"type": "text", "text": " more"},
            })
        };
        let whole = message(1, "replaced")["body"].clone();

        for (update, op) in [
            (chunk("agent_message_chunk"), "reorder"),
            (whole.clone(), "reorder"),
            (whole, "append"),
            (chunk("agent_hologram_chunk"), "append"),
            (chunk("agent_hologram_chunk"), "patch"),
            (chunk("agent_message_chunk"), "patch"),
        ] {
            let entry = json!({"id": 1, "op": op, "recordedAt": 8, "at": 9});
            assert!(
                !transcript.fold(pushed(&update, &entry, Some(1))),
                "{op} {update}"
            );
            assert_eq!(transcript.entries(), before, "{op} {update}");
        }

        let append = json!({"id": 1, "op": "append", "at": 9});
        assert!(transcript.fold(pushed(&chunk("agent_message_chunk"), &append, Some(2))));
        assert_eq!(texts(&transcript), [Some("held more".to_string())]);
    }

    #[test]
    fn a_whole_entry_is_added_by_its_op_whatever_its_stamps() {
        let mut transcript = opened(&json!([]), 0);
        let body = message(1, "unstamped")["body"].clone();
        assert!(transcript.fold(pushed(&body, &json!({"id": 1, "op": "add"}), None)));
        assert_eq!(texts(&transcript), [Some("unstamped".to_string())]);
        assert_eq!(transcript.entries()[0].recorded_at, 0);
    }

    #[test]
    fn a_session_state_update_is_no_part_of_the_transcript() {
        let mut transcript = opened(&json!([message(1, "held")]), 0);
        let state: SessionUpdateNotification = serde_json::from_value(json!({
            "sessionId": "s",
            "update": {"sessionUpdate": "state_update", "state": "idle"},
        }))
        .expect("decodes");
        assert!(!transcript.fold(state));
    }
}
