//! Where a pushed notification sits on its topic, as the merge orders it.

use serde_json::Value;
use uniji_protocol::sequence::SeqMeta;

/// `None` for a notification with no stamp, and for a malformed one, which cannot be ordered.
pub(crate) fn stamp_of(params: &Value) -> Option<SeqMeta> {
    SeqMeta::of(params).unwrap_or_else(|error| {
        tracing::warn!(%error, "dropped a notification whose sequence stamp does not decode");
        None
    })
}
