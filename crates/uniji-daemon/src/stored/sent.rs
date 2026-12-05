//! A `session_message` is stored as the `user_message` it was before the daemon recorded the
//! entry, marked `uniji/message.sender`, so a file of either age reads as the entry. The mark
//! is `{}` when the message names no sender: an older daemon always wrote a `sessionId`.

use std::marker::PhantomData;

use serde_json::{Map, Value, json};
use uniji_protocol::entry::{EntryBody, v2};

use super::Acp;

const META: &str = "_meta";
const MESSAGE: &str = "sh.uniji/message";
const SENDER: &str = "sender";

/// Drops what the stored `user_message` has no member for: the views' other ids.
pub(super) fn stored(message: &v2::SessionMessage) -> serde_json::Result<Acp<v2::UserMessage>> {
    let user = v2::UserMessage::new(message.message_id.clone())
        .content(message.content.clone())
        .meta(message.meta.clone());
    let mut stored = Acp::of(&user)?;
    let mark = match message.sender_session_id.value() {
        Some(sender) => json!({ "sessionId": sender }),
        None => json!({}),
    };
    if let Some(marks) = stored
        .value
        .as_object_mut()
        .and_then(|message| object_at(message, META))
        .and_then(|meta| object_at(meta, MESSAGE))
    {
        marks.insert(SENDER.to_string(), mark);
    }
    Ok(stored)
}

/// A stored `user_message` with a `sender` mark reads as its `session_message`.
pub(super) fn read(stored: &Acp<v2::UserMessage>) -> serde_json::Result<EntryBody> {
    let mut value = stored.value.clone();
    let sender = take_sender(&mut value);
    let message = Acp::<v2::UserMessage> {
        value,
        reads_as: PhantomData,
    }
    .read()?;
    let Some(SenderMark { session_id }) = sender else {
        return Ok(EntryBody::UserMessage(message));
    };
    let v2::UserMessage {
        message_id,
        content,
        meta,
        ..
    } = message;
    let mut sent = v2::SessionMessage::new(message_id)
        .content(content)
        .meta(meta);
    if let Some(sender) = session_id {
        sent = sent.sender_session_id(v2::SessionId::new(sender));
    }
    Ok(EntryBody::SessionMessage(sent))
}

struct SenderMark {
    session_id: Option<String>,
}

/// A mark naming no `sessionId` that is not `{}` is left in place, so the message reads as it did.
fn take_sender(value: &mut Value) -> Option<SenderMark> {
    let meta = value.get_mut(META)?.as_object_mut()?;
    let marks = meta.get_mut(MESSAGE)?.as_object_mut()?;
    let mark = marks.get(SENDER)?.as_object()?;
    let session_id = mark.get("sessionId").and_then(Value::as_str);
    if session_id.is_none() && !mark.is_empty() {
        return None;
    }
    let sender = SenderMark {
        session_id: session_id.map(str::to_string),
    };
    marks.remove(SENDER);
    if marks.is_empty() {
        meta.remove(MESSAGE);
    }
    if meta.is_empty() {
        value.as_object_mut()?.remove(META);
    }
    Some(sender)
}

fn object_at<'a>(
    object: &'a mut Map<String, Value>,
    key: &str,
) -> Option<&'a mut Map<String, Value>> {
    let member = object
        .entry(key)
        .or_insert_with(|| Value::Object(Map::new()));
    if !member.is_object() {
        *member = Value::Object(Map::new());
    }
    member.as_object_mut()
}
