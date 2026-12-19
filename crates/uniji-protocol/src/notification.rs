//! The notification names on the wire, none of them answered. All but [`CLIENT_PRESENCE`] and
//! [`CANCEL`] go from the server to a client, and either side sends ACP's
//! [`CANCEL_REQUEST`](crate::question::CANCEL_REQUEST).

/// ACP's `session/cancel`: stop the running turn, or with none running withdraw the prompt
/// accepted first.
pub const CANCEL: &str = "session/cancel";
/// A client says whether it is on screen.
pub const CLIENT_PRESENCE: &str = "_sh.uniji/client/presence";
/// A transcript entry, its chunk or patch, or a session's state, usage,
/// options, commands, notice or suggestions.
pub const SESSION_UPDATE: &str = crate::update::SESSION_UPDATE;
/// A session's row in the session list changed.
pub const SESSION_CHANGED: &str = "_sh.uniji/session/changed";
/// A session and its transcript are gone for good, and its row has left the
/// list.
pub const SESSION_DELETED: &str = "_sh.uniji/session/deleted";
/// A session's transcript no longer extends the snapshot a client holds, which re-reads it with
/// `_sh.uniji/session/open`.
pub const SESSION_TRANSCRIPT_REPLACED: &str = "_sh.uniji/session/transcript_replaced";
/// One account's whole state, replacing the last one with its
/// `accountId`.
pub const ACCOUNT_CHANGED: &str = "_sh.uniji/account/changed";
/// An account left the set.
pub const ACCOUNT_REMOVED: &str = "_sh.uniji/account/removed";
/// An agent read its sign-in again.
pub const AUTH_CHANGED: &str = "_sh.uniji/auth/changed";
/// One backend's whole state, replacing the last one with its `id`.
pub const BACKEND_CHANGED: &str = "_sh.uniji/backend/changed";
/// The server is about to close every connection and stop. It does not say
/// whether it comes back.
pub const SERVER_STOPPING: &str = "_sh.uniji/server/stopping";
/// An agent asks for a permission, and its turn waits for the answer. A client filters on
/// `sessionId`.
pub const PERMISSION_REQUESTED: &str = "_sh.uniji/permission/requested";
/// A pending permission ended, however it did.
pub const PERMISSION_RESOLVED: &str = "_sh.uniji/permission/resolved";
/// An agent asks a person to fill in a form, and its turn waits for the answer. A client filters on
/// `sessionId`.
pub const ELICITATION_REQUESTED: &str = "_sh.uniji/elicitation/requested";
/// A pending elicitation ended: accepted, declined, or cancelled, here or
/// elsewhere.
pub const ELICITATION_RESOLVED: &str = "_sh.uniji/elicitation/resolved";

#[cfg(test)]
mod tests {
    use crate::notification;

    /// Cancelling names the session and nothing else: a session runs at most one turn, so a
    /// turn id could only disagree with it.
    #[test]
    fn a_cancel_is_acps_notification_naming_only_the_session() {
        let cancel = crate::prompt::CancelSessionNotification::new("abc".to_string());
        let envelope = crate::envelope::Envelope::notification(
            notification::CANCEL,
            serde_json::to_value(cancel).expect("serializes"),
        );
        assert_eq!(
            serde_json::to_value(envelope).expect("serializes"),
            serde_json::json!({
                "jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": "abc"},
            })
        );
    }

    #[test]
    fn session_status_pushes_take_uniji_method_names() {
        assert_eq!(notification::SESSION_CHANGED, "_sh.uniji/session/changed");
    }
}
