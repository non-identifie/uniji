//! What the host made of an action dispatched from here, read off its echo's `origin`.

use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use ahp_types::{ActionEnvelope, StateAction};
use tokio::sync::oneshot;
use uniji_protocol::envelope::RpcError;

use super::{Hub, locked};

/// How long a change waits for the host to echo it.
const CONFIRM: Duration = Duration::from_secs(10);
/// Echoes heard before their dispatch was watched: the host can answer before `dispatch` returns.
const EARLY: usize = 64;

/// The host's verdict on one dispatch.
#[derive(Debug, Clone)]
pub(super) enum Verdict {
    Accepted,
    Rejected(String),
    /// The connection dropped and came back without the host's echo of it.
    Lost,
}

#[derive(Default)]
pub(super) struct Outcomes {
    waiting: HashMap<i64, oneshot::Sender<Verdict>>,
    early: VecDeque<(i64, Verdict)>,
}

impl Hub {
    /// Dispatches `action` on `channel`, answering once the host accepts it.
    ///
    /// # Errors
    ///
    /// `INVALID_PARAMS` with the host's reason when it rejects the action, and `unreachable`
    /// when it cannot be sent or the host never echoes it.
    pub(super) async fn dispatch_confirmed(
        &self,
        channel: String,
        action: StateAction,
    ) -> Result<(), RpcError> {
        let verdict = self.dispatch_watched(channel, action).await?;
        match tokio::time::timeout(CONFIRM, verdict).await {
            Ok(Ok(Verdict::Accepted)) => Ok(()),
            Ok(Ok(Verdict::Rejected(reason))) => Err(refused(&reason)),
            Ok(Ok(Verdict::Lost)) => Err(lost()),
            Ok(Err(_)) | Err(_) => Err(RpcError::unreachable(
                "the AHP host did not confirm the change",
            )),
        }
    }

    /// Dispatches `action` on `channel`, answering what settles once the host echoes it.
    pub(super) async fn dispatch_watched(
        &self,
        channel: String,
        action: StateAction,
    ) -> Result<oneshot::Receiver<Verdict>, RpcError> {
        let handle = self
            .client()
            .dispatch(channel, action)
            .await
            .map_err(|error| RpcError::unreachable(error.to_string()))?;
        let (verdict, settles) = oneshot::channel();
        let mut outcomes = locked(&self.outcomes);
        let early = outcomes
            .early
            .iter()
            .position(|(seq, _)| *seq == handle.client_seq)
            .and_then(|at| outcomes.early.remove(at));
        match early {
            Some((_, heard)) => {
                let _ = verdict.send(heard);
            }
            None => {
                outcomes.waiting.insert(handle.client_seq, verdict);
            }
        }
        Ok(settles)
    }

    /// Settles the dispatch `envelope` echoes, when it is one sent from here.
    pub(super) fn settle(&self, envelope: &ActionEnvelope) {
        let Some(origin) = envelope
            .origin
            .as_ref()
            .filter(|origin| origin.client_id == self.client_id)
        else {
            return;
        };
        let heard = envelope
            .rejection_reason
            .clone()
            .map_or(Verdict::Accepted, Verdict::Rejected);
        let mut outcomes = locked(&self.outcomes);
        if let Some(waiting) = outcomes.waiting.remove(&origin.client_seq) {
            let _ = waiting.send(heard);
            return;
        }
        outcomes.early.push_back((origin.client_seq, heard));
        if outcomes.early.len() > EARLY {
            outcomes.early.pop_front();
        }
    }

    /// Settles every dispatch still waiting as lost: the connection came back without its echo.
    pub(super) fn lose_waiting(&self) {
        let mut outcomes = locked(&self.outcomes);
        for (_, waiting) in outcomes.waiting.drain() {
            let _ = waiting.send(Verdict::Lost);
        }
        outcomes.early.clear();
    }
}

/// What a dispatch whose echo a dropped connection lost answers with.
pub(super) fn lost() -> RpcError {
    RpcError::unreachable("the connection to the AHP host dropped before it confirmed")
}

/// The refusal a rejected dispatch answers with.
pub(super) fn refused(reason: &str) -> RpcError {
    RpcError::invalid_params(format!("the AHP host rejected it: {reason}"))
}
