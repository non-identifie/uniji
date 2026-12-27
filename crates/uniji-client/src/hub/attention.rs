//! What the daemon says a relayed session's agent asks of a person: written on the rows the hub
//! passes on, and dismissed through it.

use serde::Deserialize as _;
use serde_json::{Value, json};
use tokio::sync::mpsc;

use uniji_protocol::envelope::RpcError;
use uniji_protocol::initialize::{AgentCapabilities, SessionCapabilitiesExt as _};
use uniji_protocol::meta::key;
use uniji_protocol::notification;
use uniji_protocol::session::{
    AttentionRequest, DismissAttentionRequest, DismissAttentionResponse, SessionId,
};

use super::{CORE_INDEX, Hub};
use crate::merge::BackendId;

/// What a relayed session's row reads when its server says nothing of its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowAttention {
    /// The row's `needsUser`.
    pub reason: String,
    /// The row's `attention`.
    pub request: AttentionRequest,
}

/// The requests the daemon keeps for the sessions of the servers it relays.
pub trait Attentions: Send + Sync {
    /// The open request of `session` on `server`.
    fn on_row(&self, server: &BackendId, session: &str) -> Option<RowAttention>;

    /// Puts aside the open request `request` names; one that is not open changes nothing.
    ///
    /// # Errors
    ///
    /// When the dismissal could not be saved, which leaves the request open.
    fn dismiss(
        &self,
        server: &BackendId,
        request: &DismissAttentionRequest,
    ) -> Result<(), RpcError>;

    /// Each session whose request opens or ends from now on.
    fn changes(&self) -> mpsc::UnboundedReceiver<(BackendId, SessionId)>;
}

fn says_needs_user(row: &Value) -> bool {
    row["_meta"][key::SESSION]
        .get("needsUser")
        .is_some_and(|reason| !reason.is_null())
}

/// Whether the server answering a handshake with `capabilities` dismisses requests itself.
pub(super) fn serves_dismissal(capabilities: &Value) -> bool {
    AgentCapabilities::deserialize(capabilities)
        .ok()
        .and_then(|served| served.session)
        .is_some_and(|session| session.attention())
}

/// Says a dismissal is served, whichever server it is for.
pub(super) fn declare_dismissal(capabilities: &mut Value) {
    let mut at = capabilities;
    for member in ["session", "_meta"] {
        if !at[member].is_object() {
            at[member] = json!({});
        }
        at = &mut at[member];
    }
    at[key::ATTENTION] = json!({});
}

impl Hub {
    /// Writes the daemon's request on `row`, unless its server already says one.
    pub(super) fn mark_row(&self, server: &BackendId, row: &mut Value) {
        let Some(session) = row.get("sessionId").and_then(Value::as_str) else {
            return;
        };
        if says_needs_user(row) || !row["_meta"][key::SESSION].is_object() {
            return;
        }
        if let Some(held) = self.attentions.on_row(server, session) {
            let meta = &mut row["_meta"][key::SESSION];
            meta["needsUser"] = held.reason.into();
            meta["attention"] = json!(held.request);
        }
    }

    /// Sends the client the row of a session whose request opened or ended.
    pub(super) async fn attention_changed(&mut self, server: &BackendId, session: &str) -> bool {
        let subscribed = self
            .subscriptions
            .iter()
            .any(|(topic, _)| topic == "sessions");
        let row = self
            .servers
            .iter()
            .position(|held| held.id == *server)
            .filter(|index| subscribed && *index != CORE_INDEX)
            .and_then(|index| Some((index, self.known.get(&index)?.row(session)?.clone())));
        let Some((index, row)) = row else {
            return true;
        };
        // The sequencer orders what names its topic, and mints the `seq` itself.
        let seq = json!({"topic": "sessions", "seq": 0});
        let params = Some(json!({"session": row, "_meta": {key::SEQ: seq}}));
        self.pass_on(index, notification::SESSION_CHANGED, params)
            .await
    }

    /// Answers a dismissal the daemon keeps; `None` for one its server answers, which is that of
    /// a request the server raised itself.
    pub(super) fn dismissed_here(
        &self,
        server: usize,
        params: Option<&Value>,
    ) -> Option<Result<Value, RpcError>> {
        let relayed = self.relayed_id(server)?;
        let asked = params.cloned().unwrap_or_default();
        let request = match serde_json::from_value::<DismissAttentionRequest>(asked) {
            Ok(request) => request,
            Err(error) => return Some(Err(RpcError::invalid_params(error.to_string()))),
        };
        if self.servers[server].dismisses {
            let raised_there = self
                .known
                .get(&server)
                .and_then(|known| known.row(&request.session_id))
                .is_some_and(says_needs_user);
            let held = self.attentions.on_row(&relayed, &request.session_id);
            if raised_there || held.is_none() {
                return None;
            }
        }
        let answered = self.attentions.dismiss(&relayed, &request);
        Some(answered.map(|()| json!(DismissAttentionResponse::default())))
    }
}
