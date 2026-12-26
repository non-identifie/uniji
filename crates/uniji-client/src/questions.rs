//! The questions a server asks this client as ACP requests. A Uniji client answers a question
//! through `_sh.uniji/permission/respond` or `_sh.uniji/elicitation/respond`, which report a
//! refusal; the server then withdraws the request with `$/cancel_request`, and the client
//! answers it with ACP's dismissal, as every request is answered.

use std::collections::HashMap;

use serde_json::{Value, json};
use uniji_protocol::envelope::{Envelope, RequestId, RpcError};
use uniji_protocol::question::CANCEL_REQUEST;
use uniji_protocol::question::{CREATE_ELICITATION, REQUEST_PERMISSION};

use crate::DaemonWriter;

/// What an incoming message was to [`Questions::heard`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Heard {
    /// Neither a request nor a withdrawal: the caller reads it.
    Other,
    /// A question, held until the server withdraws it.
    Held,
    /// A reply this client owes the server now.
    Reply(Envelope),
}

/// The question requests this client holds, by the server's request id.
#[derive(Debug, Default)]
pub struct Questions(HashMap<RequestId, &'static str>);

impl Questions {
    /// Takes `envelope` when it is a request from the server or a `$/cancel_request`. A request
    /// that is not a question is refused `-32601`, since this client serves none.
    pub fn heard(&mut self, envelope: &Envelope) -> Heard {
        match envelope {
            Envelope::Request { id, method, .. } => match method.as_str() {
                REQUEST_PERMISSION => self.hold(id, REQUEST_PERMISSION),
                CREATE_ELICITATION => self.hold(id, CREATE_ELICITATION),
                other => Heard::Reply(Envelope::error(
                    id.clone(),
                    RpcError::method_not_found(other),
                )),
            },
            Envelope::Notification { method, params } if method == CANCEL_REQUEST => {
                let withdrawn =
                    cancel_request_id(params.as_ref()).and_then(|id| self.0.remove_entry(&id));
                match withdrawn {
                    Some((id, method)) => Heard::Reply(Envelope::result(id, dismissal(method))),
                    None => Heard::Held,
                }
            }
            _ => Heard::Other,
        }
    }

    /// The envelope `line` carries, unless [`Self::heard`] takes it; a reply it owes is sent
    /// through `writer`.
    ///
    /// # Errors
    ///
    /// When `line` is not a message, or the reply cannot be sent.
    pub async fn unasked(
        &mut self,
        line: &str,
        writer: &mut DaemonWriter,
    ) -> anyhow::Result<Option<Envelope>> {
        let envelope = serde_json::from_str::<Envelope>(line)?;
        match self.heard(&envelope) {
            Heard::Reply(reply) => {
                writer.reply(&reply).await?;
                Ok(None)
            }
            Heard::Held => Ok(None),
            Heard::Other => Ok(Some(envelope)),
        }
    }

    /// Whether `id` still waits for an answer, neither withdrawn nor answered.
    #[must_use]
    pub fn holds(&self, id: &RequestId) -> bool {
        self.0.contains_key(id)
    }

    /// Whether `id` was held, and is not any more: the caller answered it, so no withdrawal
    /// answers it again.
    pub fn answered(&mut self, id: &RequestId) -> bool {
        self.0.remove(id).is_some()
    }

    fn hold(&mut self, id: &RequestId, method: &'static str) -> Heard {
        self.0.insert(id.clone(), method);
        Heard::Held
    }
}

/// ACP's answer to a question the person did not answer here.
fn dismissal(method: &str) -> Value {
    if method == REQUEST_PERMISSION {
        json!({"outcome": {"outcome": "cancelled"}})
    } else {
        json!({"action": "cancel"})
    }
}

fn cancel_request_id(params: Option<&Value>) -> Option<RequestId> {
    serde_json::from_value(params?.get("requestId")?.clone()).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(id: i64, method: &str) -> Envelope {
        Envelope::request(id, method, json!({}))
    }

    fn withdrawal(id: i64) -> Envelope {
        Envelope::notification(CANCEL_REQUEST, json!({"requestId": id}))
    }

    #[test]
    fn a_withdrawn_question_is_answered_with_acps_dismissal() {
        let mut questions = Questions::default();
        assert_eq!(
            questions.heard(&request(7, REQUEST_PERMISSION)),
            Heard::Held
        );
        assert_eq!(
            questions.heard(&request(8, CREATE_ELICITATION)),
            Heard::Held
        );
        assert_eq!(
            questions.heard(&withdrawal(7)),
            Heard::Reply(Envelope::result(
                RequestId::Number(7),
                json!({"outcome": {"outcome": "cancelled"}})
            ))
        );
        assert_eq!(
            questions.heard(&withdrawal(8)),
            Heard::Reply(Envelope::result(
                RequestId::Number(8),
                json!({"action": "cancel"})
            ))
        );
        assert_eq!(
            questions.heard(&withdrawal(8)),
            Heard::Held,
            "answered once"
        );
    }

    #[test]
    fn another_request_is_refused_and_a_push_is_the_callers() {
        let mut questions = Questions::default();
        let Heard::Reply(Envelope::Response { .. }) = questions.heard(&request(1, "fs/read"))
        else {
            panic!("refused")
        };
        let push = Envelope::notification("session/update", json!({}));
        assert_eq!(questions.heard(&push), Heard::Other);
    }
}
