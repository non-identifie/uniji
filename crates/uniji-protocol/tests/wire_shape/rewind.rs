//! The shapes of a rewind and the cursor it takes.

use super::*;

pub(super) fn rewind_specimens(snap: &mut Snapshot) {
    snap.shape(
        "RewindRequest",
        &RewindRequest {
            session_id: sid(),
            message_id: "m1".to_string(),
            mode: RewindMode::Conversation,
        },
    );
    snap.shape("RewindResponse", &RewindResponse {});
    snap.shape("RewindSessionRequest", &rewind_to_cursor());
    snap.shape("CursorUpdate", &cursor());
    snap.literal("RewindMode::Files", &RewindMode::Files);
    snap.literal("RewindMode::Both", &RewindMode::Both);
    snap.shape(
        "RewindCapability",
        &RewindCapability {
            modes: vec![RewindMode::Conversation, RewindMode::Both],
            during_turn: RewindDuringTurn::Stop,
        },
    );
}

pub(super) fn cursor() -> CursorUpdate {
    prompt_cursor("m1", true, &[RewindMode::Conversation, RewindMode::Both])
}

fn rewind_to_cursor() -> RewindSessionRequest {
    let mut meta = serde_json::Map::new();
    meta.insert(
        uniji_protocol::meta::key::SESSION_REWIND.to_string(),
        json!({"mode": "both"}),
    );
    RewindSessionRequest::new(sid(), "before:m1").meta(meta)
}
