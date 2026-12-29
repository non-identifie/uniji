//! A person's answer to an approval or a question, sent as Orca's compare-and-set write on the
//! item's revision. The Orca backend page § Approvals and questions

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_protocol::elicitation::{ElicitationRequestedNotification, RespondElicitationRequest};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::permission::{
    PermissionAnswer, PermissionRequestedNotification, RespondPermissionRequest,
};
use uniji_server::asks::Request;
use uniji_server::backend::Reply;
use uniji_server::permission;
use uniji_server::questions::Pending;

use crate::asks::{self, Waiting};
use crate::follow::{self, Live};
use crate::hub::Hub;
use crate::write;

/// How long a refused answer waits for the journal to say another client answered first.
const ANSWERED_ELSEWHERE: Duration = Duration::from_secs(2);

/// An answer as Orca takes it: the method, the one its fingerprint names, and the fields.
type Write = (&'static str, &'static str, Value);

fn dismissal<A>(ask: &Waiting<A>) -> Write {
    let method = "agentSession.cancel";
    let prompt = json!({"itemId": ask.item_id, "expectedRevision": ask.revision});
    (method, method, json!({"prompt": prompt}))
}

fn verdict<A>(ask: &Waiting<A>, answer: PermissionAnswer) -> Write {
    match answer {
        PermissionAnswer::Selected(option) => (
            "agentSession.respondToApproval",
            "agentSession.respondTo:approval",
            json!({"itemId": ask.item_id, "expectedRevision": ask.revision, "optionId": option}),
        ),
        PermissionAnswer::Dismissed => dismissal(ask),
    }
}

impl Hub {
    pub(crate) fn pending_questions(&self, session_id: &str) -> Pending {
        self.followed_live(session_id)
            .map(|live| live.pending())
            .unwrap_or_default()
    }

    /// Only a followed session raises asks, so the one whose id prefixes `id` holds it.
    fn asking<Q: Request>(&self, id: &str) -> Result<Arc<Live>, RpcError> {
        self.followed_lives()
            .into_iter()
            .find(|live| uniji_server::question_id::minted(&live.id, id).is_some())
            .ok_or_else(|| Q::unknown(id, None))
    }

    /// Whether Orca took the answer. A refusal that the journal explains as an answer from
    /// elsewhere, after which nothing `waits`, reads as `false`.
    async fn sent(
        &self,
        live: &Live,
        (method, fingerprinted, fields): Write,
        waits: impl Fn() -> bool,
    ) -> Result<bool, RpcError> {
        let mut events = self.events.subscribe();
        let fence = live.position().fence;
        let operation = write::operation_id();
        let written = self
            .write_as(method, fingerprinted, &live.id, fence, &operation, fields)
            .await;
        let Err(error) = written else {
            return Ok(true);
        };
        let gone = async {
            while waits() {
                if let Err(broadcast::error::RecvError::Closed) = events.recv().await {
                    std::future::pending::<()>().await;
                }
            }
        };
        match tokio::time::timeout(ANSWERED_ELSEWHERE, gone).await {
            Ok(()) => Ok(false),
            Err(_) => Err(error),
        }
    }

    pub(crate) async fn respond_permission(&self, params: RespondPermissionRequest) -> Reply {
        let id = &params.permission_id;
        let answer = params.answer()?;
        let live = self.asking::<PermissionRequestedNotification>(id)?;
        let approvals = &live.waits.approvals;
        let outcome = permission::outcome(&answer);
        let (_turn, write) = approvals
            .answerable(id, &outcome, |ask| verdict(ask, answer))
            .await?;
        let waits = || approvals.scope_of(id).is_some();
        if !self.sent(&live, write, waits).await? {
            return Err(approvals.unknown(id));
        }
        follow::settle_approval(&live, &self.events, id, outcome).await;
        Ok(json!({}))
    }

    pub(crate) async fn respond_elicitation(&self, params: RespondElicitationRequest) -> Reply {
        let id = params.elicitation_id.0.as_ref();
        let response = params.response;
        let live = self.asking::<ElicitationRequestedNotification>(id)?;
        let questions = &live.waits.questions;
        let (_turn, write) = questions
            .answerable(id, &response, |ask| {
                let Some(answers) = asks::answers(&ask.asked.fields, &response) else {
                    return Ok(dismissal(ask));
                };
                let answers = answers.map_err(|refused| RpcError::answer_refused(refused, None))?;
                Ok::<Write, RpcError>((
                    "agentSession.respondToQuestion",
                    "agentSession.respondTo:question",
                    json!({"itemId": ask.item_id, "expectedRevision": ask.revision,
                        "answers": answers}),
                ))
            })
            .await?;
        let waits = || questions.scope_of(id).is_some();
        if !self.sent(&live, write?, waits).await? {
            return Err(questions.unknown(id));
        }
        follow::settle_question(&live, &self.events, id, response).await;
        Ok(json!({}))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use uniji_protocol::permission::RespondPermissionRequest;

    use crate::Hub;
    use crate::follow;
    use crate::testing::{FakeOrca, recording};

    #[tokio::test]
    async fn an_answer_sent_while_its_ask_resolves_is_told_what_won() {
        let session = recording()["sessionFrames"][2]["sessions"][0]["sessionId"]
            .as_str()
            .expect("a recorded session")
            .to_string();
        let fake = FakeOrca::start().await;
        fake.journal(
            &session,
            vec![
                json!({"itemId": "ap1", "body": {"kind": "approval", "title": "Bash",
                "options": [{"id": "yes", "label": "Allow", "intent": "allow_once"},
                    {"id": "no", "label": "Deny", "intent": "reject_once"}],
                "resolution": {"state": "pending"}}}),
            ],
        );
        let pairing = crate::Pairing::parse(&fake.pairing_link()).expect("a pairing");
        let hub = Box::pin(Hub::connect(&pairing)).await.expect("connects");
        let live = hub.live(&session).await.expect("followed");
        let id = uniji_server::question_id::of(&session, "ap1");
        let late: RespondPermissionRequest = serde_json::from_value(json!({"permissionId": id,
            "outcome": {"outcome": "selected", "optionId": "no"}}))
        .expect("an answer");

        let writing = live.transcript.lock().await;
        let won = uniji_server::permission::selected("yes");
        let ((), refused, ()) = tokio::join!(
            follow::settle_approval(&live, &hub.events, &id, won),
            hub.respond_permission(late),
            async { drop(writing) },
        );

        let refused = refused.expect_err("already answered");
        assert_eq!(
            refused.data.expect("the answer that won")["outcome"],
            json!({"outcome": "selected", "optionId": "yes"})
        );
    }
}
