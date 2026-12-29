//! `_sh.uniji/session/rewind`, by `agentSession.rewind`, whose cut comes back through the journal.
//! The Orca backend page § Fork and rewind

use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::event::Event;
use uniji_protocol::session::{RewindCapability, RewindDuringTurn, RewindMode, RewindRequest};
use uniji_server::backend::{Emitted, Reply};

use crate::follow::{self, Live};
use crate::fork::answer_lost;
use crate::hub::{Hub, Unwritten, request_failure};
use crate::link::LinkError;
use crate::write;

/// What a host lists once a rewind can put the files back too.
const REWIND_FILES: &str = "agent-session.rewind-files.v1";
/// How long a rewind Orca answered waits for the journal to lose what it cut.
const CUT_WAIT: Duration = Duration::from_secs(30);
const REASON_PREFIX: &str = "agent_session_rewind:";

impl Hub {
    /// What a chat whose options answer `rewind` as `support` grants.
    pub(crate) fn rewind_grant(&self, support: &Value) -> Option<RewindCapability> {
        (support["supported"] == true).then(|| RewindCapability {
            modes: if self.offers(REWIND_FILES) {
                vec![RewindMode::Conversation, RewindMode::Both]
            } else {
                vec![RewindMode::Conversation]
            },
            during_turn: RewindDuringTurn::Refuse,
        })
    }

    pub(crate) async fn rewind(&self, params: RewindRequest) -> Reply {
        let live = self.live(&params.session_id).await?;
        let grant = self.sessions.lock().rewind_capability(&params.session_id);
        let (running, target) = {
            let transcript = live.transcript.lock().await;
            let held = transcript.entries().iter().any(|entry| {
                matches!(&entry.body, EntryBody::UserMessage(message)
                    if message.message_id.0.as_ref() == params.message_id)
            });
            let target = held && transcript.own.is_rewind_target(&params.message_id);
            (transcript.running, target)
        };
        let busy = running || self.has_waiting(&params.session_id);
        uniji_server::rewind::admit(&params, grant.as_ref(), busy)?;
        if !target {
            return Err(no_prompt(&params.message_id));
        }
        let mut events = self.events();
        let rewound = self.write_rewind(&live, &params).await;
        let value = match rewound {
            Ok(value) => value,
            Err(Unwritten::Refused(refusal)) => {
                return self.refused(&live, &params, &refusal).await;
            }
            Err(Unwritten::Link(error)) => return Err(self.unsent(&live, &params, &error)),
        };
        let cut = tokio::time::timeout(CUT_WAIT, cut(&live, &mut events, &params.message_id)).await;
        if cut.is_err() {
            return Err(self.read_as_done(
                &live,
                "Orca rewound the chat, and its journal did not say so in time",
            ));
        }
        self.submissions.forget_answered(&live.id);
        self.refresh_options(&live).await;
        if params.mode == RewindMode::Both && value["filesRestored"] != true {
            return Err(RpcError::unanswered(
                "Orca rewound the conversation and could not put the files back",
            ));
        }
        Ok(json!({}))
    }

    async fn write_rewind(&self, live: &Live, params: &RewindRequest) -> Result<Value, Unwritten> {
        let position = live.position().clone();
        let epoch = position.cursor.map(|cursor| cursor["epoch"].clone());
        let mut fields = json!({"itemId": params.message_id, "expectedEpoch": epoch});
        if params.mode == RewindMode::Both {
            fields["restoreFiles"] = true.into();
        }
        let answer = self
            .try_write(
                "agentSession.rewind",
                "agentSession.rewind",
                &live.id,
                position.fence,
                &write::operation_id(),
                fields,
            )
            .await?;
        if let Some(fence) = answer["fence"].as_u64() {
            live.position().fence = Some(fence);
        }
        Ok(answer["value"].clone())
    }

    async fn refused(&self, live: &Live, params: &RewindRequest, refusal: &Value) -> Reply {
        let message = refusal["message"].as_str().unwrap_or_default();
        let reason = refusal["details"]["rewindReason"]
            .as_str()
            .or_else(|| message.strip_prefix(REASON_PREFIX));
        let failed = self.refusal(live, params, reason.unwrap_or(message));
        if reason == Some("outcome-unknown") {
            self.refresh_options(live).await;
        }
        Err(failed)
    }

    fn unsent(&self, live: &Live, params: &RewindRequest, error: &LinkError) -> RpcError {
        if answer_lost(error) {
            return self.read_as_done(
                live,
                &format!("Orca's answer to the rewind was lost: {error}"),
            );
        }
        match error {
            LinkError::Connect(_) => RpcError::unreachable(error.to_string()),
            LinkError::Refused(refused) => match refused.message.strip_prefix(REASON_PREFIX) {
                Some(reason) => self.refusal(live, params, reason),
                None => request_failure(&live.id, error),
            },
            LinkError::TimedOut(..) => request_failure(&live.id, error),
        }
    }

    /// Answers one of Orca's `AgentSessionRewindReason`s. `agent-session-rewind.ts`
    fn refusal(&self, live: &Live, params: &RewindRequest, reason: &str) -> RpcError {
        let words = match reason {
            "busy" => return RpcError::turn_running(&live.id),
            "invalid-target" => return no_prompt(&params.message_id),
            "outcome-unknown" => {
                return self.read_as_done(live, "Orca could not confirm the rewind");
            }
            "checkpoint-unavailable" => {
                "Orca kept no copy of the files from before this prompt, so only the conversation \
                 can be rewound"
            }
            "workspace-busy" => "another chat is working in the workspace, so its files stay",
            "git-index-locked" => "Git is busy in the workspace: its index is locked",
            "file-restore-failed" => "Orca could not put the files back, and rewound nothing",
            "stale-epoch" => "the chat changed meanwhile: read it again, then rewind",
            _ => "",
        };
        if words.is_empty() {
            RpcError::agent_failed(format!("Orca refused the rewind: {reason}"), None)
        } else {
            RpcError::agent_failed(words, Some(reason))
        }
    }

    /// The protocol specification's *Rewind* page has a rewind of unknown outcome read as done.
    fn read_as_done(&self, live: &Live, why: &str) -> RpcError {
        follow::announce_replaced(&self.events, &live.id);
        self.submissions.forget_answered(&live.id);
        RpcError::unanswered(why)
    }
}

fn no_prompt(message_id: &str) -> RpcError {
    RpcError::no_fork_point(
        format!("{message_id} is no prompt Orca can rewind before"),
        None,
    )
}

/// Resolves once the fold lost `item` and clients were told to read the transcript again.
async fn cut(live: &Live, events: &mut broadcast::Receiver<Emitted>, item: &str) {
    let mut told = false;
    loop {
        if told && !live.transcript.lock().await.own.holds(item) {
            return;
        }
        match events.recv().await {
            Ok((Event::TranscriptReplaced(replaced), _)) => told |= replaced.session_id == live.id,
            Ok(_) => {}
            Err(broadcast::error::RecvError::Lagged(_)) => told = true,
            Err(broadcast::error::RecvError::Closed) => std::future::pending::<()>().await,
        }
    }
}
