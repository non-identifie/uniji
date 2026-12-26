//! What push already told a phone, carried over a restart.

use std::sync::Arc;

use crate::state::SharedState;

/// What a phone was already told is not told again by a bind or a re-attach after
/// a restart. Runs before the re-attach, which marks the requests its hosts hold.
pub async fn seed_push_with_restored(state: &Arc<SharedState>) {
    let sessions = state.sessions.lock().await;
    for (id, entry) in sessions.iter() {
        if let Some(reason) = entry.attention.reason() {
            state.push.restored(
                id.clone(),
                crate::push::Waiting {
                    needs_user: Some(reason.to_string()),
                    asking: false,
                },
            );
        }
    }
}
