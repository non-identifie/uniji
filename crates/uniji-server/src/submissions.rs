//! The prompts sent with an `idempotencyKey`, so that every attempt of one
//! submission reads the one answer.
//! <https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#retrying-a-prompt>

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::watch;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::prompt::IdempotencyKey;

use crate::backend::Reply;

type Name = (String, IdempotencyKey);
type Held<A> = Arc<Mutex<HashMap<Name, watch::Receiver<Stage<A>>>>>;

#[derive(Clone, Debug)]
enum Stage<A> {
    Asking,
    Admitted(A),
    Answered(Reply),
}

/// A server's keyed prompts, by session and key. `A` is what an attempt is told of a
/// prompt its server has accepted and not answered, such as how to withdraw it.
#[derive(Debug)]
pub struct Submissions<A> {
    held: Held<A>,
    remembers: bool,
}

impl<A: Clone> Submissions<A> {
    /// Keeps the answer of each prompt inserted for as long as the value lives.
    #[must_use]
    pub fn remembering() -> Self {
        Self::new(true)
    }

    /// Keeps a prompt until it is answered, for a server that finds an inserted
    /// one's key in its transcript.
    #[must_use]
    pub fn forgetful() -> Self {
        Self::new(false)
    }

    fn new(remembers: bool) -> Self {
        Self {
            held: Held::default(),
            remembers,
        }
    }

    /// One attempt at the prompt `key` names in `session_id`, with its [`Submitting`]
    /// if no other attempt is making it and none made it.
    #[must_use]
    pub fn attempt(
        &self,
        session_id: &str,
        key: &IdempotencyKey,
    ) -> (Option<Submitting<A>>, Attempt<A>) {
        let name = (session_id.to_string(), key.clone());
        let mut held = locked(&self.held);
        if let Some(stage) = held.get(&name) {
            return (None, Attempt(stage.clone()));
        }
        let (stage, attempt) = watch::channel(Stage::Asking);
        held.insert(name.clone(), attempt.clone());
        let submitting = Submitting {
            held: Arc::clone(&self.held),
            name,
            stage,
            own: attempt.clone(),
            remembers: self.remembers,
        };
        (Some(submitting), Attempt(attempt))
    }

    /// Forgets every key of `session_id`, for a session that is gone. A prompt still being
    /// made answers only the attempts already waiting on it.
    pub fn forget(&self, session_id: &str) {
        locked(&self.held).retain(|(session, _), _| session != session_id);
    }

    /// Forgets the answered keys of `session_id`, whose answers may no longer name their
    /// messages; a prompt still being made keeps its key.
    pub fn forget_answered(&self, session_id: &str) {
        locked(&self.held).retain(|(session, _), stage| {
            session != session_id || !matches!(*stage.borrow(), Stage::Answered(_))
        });
    }

    /// Forgets the keys of `session_id` answered with one of `message_ids`.
    pub fn forget_messages(&self, session_id: &str, message_ids: &[String]) {
        locked(&self.held).retain(|(session, _), stage| {
            session != session_id
                || !matches!(
                    &*stage.borrow(),
                    Stage::Answered(Ok(answer))
                        if answer["messageId"].as_str().is_some_and(|id| message_ids.iter().any(|named| named == id))
                )
        });
    }
}

fn locked<A>(held: &Held<A>) -> MutexGuard<'_, HashMap<Name, watch::Receiver<Stage<A>>>> {
    held.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The making of one keyed prompt. Dropped unanswered, it answers its attempts an
/// internal error.
#[derive(Debug)]
pub struct Submitting<A> {
    held: Held<A>,
    name: Name,
    stage: watch::Sender<Stage<A>>,
    own: watch::Receiver<Stage<A>>,
    remembers: bool,
}

impl<A> Submitting<A> {
    /// Tells every attempt the prompt is accepted.
    pub fn admit(&self, admitted: A) {
        self.stage.send_replace(Stage::Admitted(admitted));
    }

    /// Answers every attempt. A refusal leaves the key unused.
    pub fn answer(self, reply: Reply) {
        self.settle(reply);
    }

    fn settle(&self, reply: Reply) {
        let mut held = locked(&self.held);
        let still_held = held
            .get(&self.name)
            .is_some_and(|kept| kept.same_channel(&self.own));
        if still_held && (reply.is_err() || !self.remembers) {
            held.remove(&self.name);
        }
        self.stage.send_replace(Stage::Answered(reply));
    }
}

impl<A> Drop for Submitting<A> {
    fn drop(&mut self) {
        if !matches!(*self.stage.borrow(), Stage::Answered(_)) {
            self.settle(Err(gave_up()));
        }
    }
}

fn gave_up() -> RpcError {
    RpcError::internal_error("the prompt ended without an answer")
}

/// One request for a keyed prompt.
#[derive(Debug)]
pub struct Attempt<A>(watch::Receiver<Stage<A>>);

impl<A: Clone> Attempt<A> {
    /// Waits until the prompt is accepted, answering `None` for one answered first.
    /// Cancel safe.
    ///
    /// # Errors
    ///
    /// What the prompt was refused with, if it was refused first.
    pub async fn admitted(&mut self) -> Result<Option<A>, RpcError> {
        let stage = self
            .0
            .wait_for(|stage| !matches!(stage, Stage::Asking))
            .await
            .map_err(|_| gave_up())?;
        match &*stage {
            Stage::Admitted(admitted) => Ok(Some(admitted.clone())),
            Stage::Answered(Err(refused)) => Err(refused.clone()),
            Stage::Answered(Ok(_)) | Stage::Asking => Ok(None),
        }
    }

    /// The prompt's answer. Cancel safe.
    ///
    /// # Errors
    ///
    /// What the prompt was refused with.
    pub async fn answered(&mut self) -> Reply {
        let stage = self
            .0
            .wait_for(|stage| matches!(stage, Stage::Answered(_)))
            .await
            .map_err(|_| gave_up())?;
        match &*stage {
            Stage::Answered(reply) => reply.clone(),
            Stage::Asking | Stage::Admitted(_) => Err(gave_up()),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn key(text: &str) -> IdempotencyKey {
        IdempotencyKey::new(text).expect("a key")
    }

    #[tokio::test]
    async fn every_attempt_reads_the_one_answer() {
        let submissions = Submissions::<()>::remembering();
        let (submitting, mut first) = submissions.attempt("s", &key("k"));
        let (second_submitting, mut second) = submissions.attempt("s", &key("k"));
        assert!(second_submitting.is_none());

        submitting
            .expect("the first makes it")
            .answer(Ok(json!("m1")));

        assert_eq!(first.answered().await, Ok(json!("m1")));
        assert_eq!(second.answered().await, Ok(json!("m1")));
        let (late, mut third) = submissions.attempt("s", &key("k"));
        assert!(late.is_none());
        assert_eq!(third.admitted().await, Ok(None));
        assert_eq!(third.answered().await, Ok(json!("m1")));
    }

    #[tokio::test]
    async fn a_refused_prompt_leaves_its_key_unused() {
        let submissions = Submissions::<()>::remembering();
        let (submitting, mut first) = submissions.attempt("s", &key("k"));
        let refused = RpcError::agent_unavailable("no adapter");
        submitting
            .expect("the first makes it")
            .answer(Err(refused.clone()));
        assert_eq!(first.admitted().await, Err(refused.clone()));
        assert_eq!(first.answered().await, Err(refused));
        assert!(submissions.attempt("s", &key("k")).0.is_some());
    }

    #[test]
    fn a_forgetful_server_keeps_no_answered_prompt() {
        let submissions = Submissions::<()>::forgetful();
        let (submitting, _first) = submissions.attempt("s", &key("k"));
        submitting
            .expect("the first makes it")
            .answer(Ok(json!("m1")));
        assert!(submissions.attempt("s", &key("k")).0.is_some());
    }

    #[test]
    fn a_key_is_its_sessions_own_and_case_sensitive() {
        let submissions = Submissions::<()>::remembering();
        let _held = submissions.attempt("s", &key("k"));
        assert!(submissions.attempt("other", &key("k")).0.is_some());
        assert!(submissions.attempt("s", &key("K")).0.is_some());
    }

    #[tokio::test]
    async fn a_prompt_that_dies_unanswered_answers_its_attempts_and_frees_its_key() {
        let submissions = Submissions::<()>::remembering();
        let (submitting, mut first) = submissions.attempt("s", &key("k"));
        drop(submitting);
        assert_eq!(first.answered().await, Err(gave_up()));
        assert!(submissions.attempt("s", &key("k")).0.is_some());
    }

    #[tokio::test]
    async fn a_forgotten_session_answers_no_retry_and_a_late_answer_restores_nothing() {
        let submissions = Submissions::<()>::remembering();
        let (answered, _) = submissions.attempt("s", &key("answered"));
        answered
            .expect("the first makes it")
            .answer(Ok(json!({"messageId": "m1"})));
        let (making, mut waiting) = submissions.attempt("s", &key("making"));
        let (other, _) = submissions.attempt("other", &key("answered"));
        other
            .expect("the first makes it")
            .answer(Ok(json!({"messageId": "m2"})));

        submissions.forget("s");
        let (again, _) = submissions.attempt("s", &key("making"));
        making
            .expect("the first makes it")
            .answer(Ok(json!({"messageId": "late"})));

        assert_eq!(waiting.answered().await, Ok(json!({"messageId": "late"})));
        assert!(submissions.attempt("s", &key("answered")).0.is_some());
        assert!(again.is_some());
        assert!(submissions.attempt("s", &key("making")).0.is_none());
        assert!(submissions.attempt("other", &key("answered")).0.is_none());
    }

    #[test]
    fn forgetting_answers_keeps_what_is_being_made() {
        let submissions = Submissions::<()>::remembering();
        let (answered, _) = submissions.attempt("s", &key("answered"));
        answered
            .expect("the first makes it")
            .answer(Ok(json!({"messageId": "m1"})));
        let (_making, _) = submissions.attempt("s", &key("making"));

        submissions.forget_answered("s");

        assert!(submissions.attempt("s", &key("answered")).0.is_some());
        assert!(submissions.attempt("s", &key("making")).0.is_none());
    }

    #[test]
    fn forgetting_messages_keeps_the_keys_of_every_other_message() {
        let submissions = Submissions::<()>::remembering();
        for (name, id) in [("dropped", "m2"), ("kept", "m1")] {
            let (submitting, _) = submissions.attempt("s", &key(name));
            submitting
                .expect("the first makes it")
                .answer(Ok(json!({"messageId": id})));
        }

        submissions.forget_messages("s", &["m2".to_string()]);

        assert!(submissions.attempt("s", &key("dropped")).0.is_some());
        assert!(submissions.attempt("s", &key("kept")).0.is_none());
    }

    #[tokio::test]
    async fn an_attempt_is_told_what_an_accepted_prompt_admits() {
        let submissions = Submissions::remembering();
        let (submitting, _first) = submissions.attempt("s", &key("k"));
        let (_, mut second) = submissions.attempt("s", &key("k"));
        submitting.as_ref().expect("the first makes it").admit(7);
        assert_eq!(second.admitted().await, Ok(Some(7)));
    }
}
