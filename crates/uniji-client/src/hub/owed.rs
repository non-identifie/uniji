//! The resumes a server dialled again is still owed: it refused them because the session was
//! archived while its link was down.

use serde_json::json;

use uniji_protocol::envelope::{ResponsePayload, RpcError};
use uniji_protocol::method;

use super::{Hub, Pending};

impl Hub {
    pub(super) fn resume_again(&mut self, server: usize, session: &str) {
        if let Some(resumes) = self.activity.repeats(session) {
            let pending = Pending::Restored(Some(session.to_string()));
            self.request(server, method::RESUME, Some(resumes), pending);
        }
    }

    /// Reads the answer to what the hub asked for itself, a resume when it names `resumed`.
    pub(super) fn restored(
        &mut self,
        server: usize,
        resumed: Option<String>,
        payload: &ResponsePayload,
    ) {
        let ResponsePayload::Error(refused) = payload else {
            return;
        };
        tracing::debug!(
            server = %self.servers[server].id,
            "a redialled server refused what the client held on it: {}",
            refused.message
        );
        if let Some(session) = resumed
            && refused.reason() == Some(RpcError::SESSION_ARCHIVED)
        {
            self.activity.owe(session);
        }
    }

    /// Resumes `session`, now unarchived, when its resume is owed.
    pub(super) fn resume_owed(&mut self, server: usize, session: &str) {
        if self.activity.owes(session) {
            self.resume_again(server, session);
        }
    }

    /// Brings `session` back ahead of a person's prompt when its resume is owed. The server
    /// serves one session's requests in the order they are sent.
    pub(super) fn unarchive_owed(&mut self, server: usize, session: &str) {
        if self.activity.owes(session) {
            let named = json!({"sessionId": session});
            self.request(
                server,
                method::UNARCHIVE,
                Some(named),
                Pending::Restored(None),
            );
            self.resume_again(server, session);
        }
    }
}
