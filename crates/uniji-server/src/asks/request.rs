//! What a request shows a client, and the rules of its answers: checked, refused once late,
//! announced as it settles. How an answer reaches the agent stays with whoever holds the request.

use std::convert::Infallible;
use std::future::Future;

use tokio::sync::{OwnedMutexGuard, broadcast};
use uniji_protocol::RpcError;
use uniji_protocol::elicitation::{
    CreateElicitationResponse, ElicitationRequestedNotification, validate,
};
use uniji_protocol::entry::v2;
use uniji_protocol::permission::PermissionRequestedNotification;

use super::{AskScope, Asks};
use crate::backend::Emitted;
use crate::fold::TurnState;
use crate::sink::TranscriptSink;
use crate::{elicitation, permission};

/// A permission or a form, as a client is shown it.
pub trait Request: Clone + Send + Sync {
    /// What it resolves with.
    type Resolution: Clone + Send + Sync;

    /// The id a client answers it by.
    fn id(&self) -> &str;

    /// The session it is raised in.
    fn session_id(&self) -> &str;

    /// # Errors
    ///
    /// The refusal of an answer this request does not take.
    fn check(&self, answer: &Self::Resolution) -> Result<(), RpcError>;

    /// The refusal of an answer to `id`, which is not waiting. `resolution` is what won.
    fn unknown(id: &str, resolution: Option<&Self::Resolution>) -> RpcError;

    /// Tells subscribers it resolved, whoever answered it.
    fn announce(&self, events: &broadcast::Sender<Emitted>, resolution: &Self::Resolution);

    /// Answers its transcript entry, once it is announced.
    fn decide<S: TranscriptSink>(
        &self,
        sink: &S,
        resolution: &Self::Resolution,
    ) -> impl Future<Output = ()> + Send;
}

impl Request for PermissionRequestedNotification {
    type Resolution = v2::RequestPermissionOutcome;

    fn id(&self) -> &str {
        &self.permission_id
    }

    fn session_id(&self) -> &str {
        &self.session_id
    }

    fn check(&self, answer: &Self::Resolution) -> Result<(), RpcError> {
        let v2::RequestPermissionOutcome::Selected(picked) = answer else {
            return Ok(());
        };
        let mut offered = self.options.iter();
        if offered.any(|option| option.option_id == picked.option_id) {
            return Ok(());
        }
        Err(RpcError::invalid_params(format!(
            "option {} was not offered",
            picked.option_id
        )))
    }

    fn unknown(id: &str, resolution: Option<&Self::Resolution>) -> RpcError {
        RpcError::unknown_permission(id, resolution)
    }

    fn announce(&self, events: &broadcast::Sender<Emitted>, resolution: &Self::Resolution) {
        permission::announce(events, self, resolution);
    }

    async fn decide<S: TranscriptSink>(&self, sink: &S, resolution: &Self::Resolution) {
        permission::decide_with_own_call(sink, self, resolution).await;
    }
}

impl Request for ElicitationRequestedNotification {
    type Resolution = CreateElicitationResponse;

    fn id(&self) -> &str {
        &self.elicitation_id.0
    }

    fn session_id(&self) -> &str {
        &self.session_id
    }

    fn check(&self, answer: &Self::Resolution) -> Result<(), RpcError> {
        validate(&self.requested_schema, answer).map_err(|unfit| unfit.refusal(self.id()))
    }

    fn unknown(id: &str, resolution: Option<&Self::Resolution>) -> RpcError {
        RpcError::unknown_elicitation(id, resolution)
    }

    fn announce(&self, events: &broadcast::Sender<Emitted>, resolution: &Self::Resolution) {
        elicitation::announce(events, self, resolution);
    }

    async fn decide<S: TranscriptSink>(&self, sink: &S, resolution: &Self::Resolution) {
        elicitation::decide(sink, self, resolution).await;
    }
}

/// What a server holds of a request it raised: the request, beside what its answer is sent by.
pub trait Raised {
    /// The kind of request.
    type Request: Request;

    /// The request as a client was shown it.
    fn request(&self) -> &Self::Request;
}

impl Raised for PermissionRequestedNotification {
    type Request = Self;

    fn request(&self) -> &Self {
        self
    }
}

impl Raised for ElicitationRequestedNotification {
    type Request = Self;

    fn request(&self) -> &Self {
        self
    }
}

impl<K, Q: Request> Raised for (K, Q) {
    type Request = Q;

    fn request(&self) -> &Q {
        &self.1
    }
}

/// What the request `T` holds resolves with.
pub type ResolutionOf<T> = <<T as Raised>::Request as Request>::Resolution;

impl<T: Raised> Asks<T, ResolutionOf<T>> {
    /// The requests of `session_id` as a snapshot lists them, oldest first.
    pub fn pending(&self, session_id: &str) -> Vec<T::Request> {
        self.waiting(|held| {
            let request = held.request();
            (request.session_id() == session_id).then(|| request.clone())
        })
    }

    /// Whether a request of `scope` waits in `session_id`.
    pub fn holds_in(&self, session_id: &str, scope: AskScope) -> bool {
        self.holds(scope, |held| held.request().session_id() == session_id)
    }

    /// The refusal of an answer to `id`, with what won while that is still kept.
    pub fn unknown(&self, id: &str) -> RpcError {
        T::Request::unknown(id, self.resolution(id).as_ref())
    }

    /// Settles `id` with `answer` once `send` has handed it to the agent, telling subscribers.
    /// The caller then has [`Request::decide`] answer its entry.
    ///
    /// # Errors
    ///
    /// The refusal of an answer that is late or that the request does not take, or what `send`
    /// fails with. A refused request stays waiting.
    pub fn answer(
        &self,
        id: &str,
        events: &broadcast::Sender<Emitted>,
        answer: ResolutionOf<T>,
        send: impl FnOnce(&T) -> Result<(), RpcError>,
    ) -> Result<(T, ResolutionOf<T>), RpcError> {
        let settled = self.settle(id, |held| {
            let request = held.request();
            request.check(&answer)?;
            send(held)?;
            request.announce(events, &answer);
            Ok::<_, RpcError>(answer)
        })?;
        settled.ok_or_else(|| self.unknown(id))
    }

    /// The turn to answer `id` with `answer`, and what `read` takes of it to send that: for a
    /// send that is awaited, after which the caller settles the request.
    ///
    /// # Errors
    ///
    /// The refusal of an answer that is late or that the request does not take.
    pub async fn answerable<U>(
        &self,
        id: &str,
        answer: &ResolutionOf<T>,
        read: impl FnOnce(&T) -> U,
    ) -> Result<(OwnedMutexGuard<()>, U), RpcError> {
        let turn = self.answering(id).await;
        let checked = self.read(id, |held| {
            held.request().check(answer)?;
            Ok::<_, RpcError>(read(held))
        });
        match (turn, checked) {
            (Some(turn), Some(read)) => Ok((turn, read?)),
            _ => Err(self.unknown(id)),
        }
    }

    /// Settles `id` with what `how` reads of it, telling subscribers. `None` once it settled.
    pub fn resolve(
        &self,
        id: &str,
        events: &broadcast::Sender<Emitted>,
        how: impl FnOnce(&T) -> ResolutionOf<T>,
    ) -> Option<(T, ResolutionOf<T>)> {
        let Ok(settled) = self.settle(id, |held| {
            let resolution = how(held);
            held.request().announce(events, &resolution);
            Ok::<_, Infallible>(resolution)
        });
        settled
    }

    /// Keeps what `request` resolved with though it never waited here, telling subscribers.
    pub fn resolved_unheld(
        &self,
        request: &T::Request,
        events: &broadcast::Sender<Emitted>,
        resolution: &ResolutionOf<T>,
    ) {
        let mut held = self.held();
        held.resolutions.keep(request.id(), resolution.clone());
        request.announce(events, resolution);
    }

    /// [`Self::resolve`] for every request `is` picks.
    pub fn resolve_each(
        &self,
        events: &broadcast::Sender<Emitted>,
        is: impl Fn(&T, AskScope) -> bool,
        mut how: impl FnMut(&T) -> ResolutionOf<T>,
    ) -> Vec<(T, ResolutionOf<T>)> {
        self.settle_each(is, |held| {
            let resolution = how(held);
            held.request().announce(events, &resolution);
            resolution
        })
    }
}

impl<T> Asks<T, v2::RequestPermissionOutcome>
where
    T: Raised<Request = PermissionRequestedNotification>,
{
    /// Records the permission, holds it, and tells subscribers.
    pub async fn raise<S: TranscriptSink>(
        &self,
        sink: &S,
        events: &broadcast::Sender<Emitted>,
        turn: &mut TurnState,
        asked: T,
        scope: AskScope,
    ) {
        let request = asked.request().clone();
        permission::raise(sink, events, &request, turn, || {
            self.hold(request.id(), asked, scope);
        })
        .await;
    }
}

impl<T> Asks<T, CreateElicitationResponse>
where
    T: Raised<Request = ElicitationRequestedNotification>,
{
    /// Records the form, holds it, and tells subscribers.
    pub async fn raise<S: TranscriptSink>(
        &self,
        sink: &S,
        events: &broadcast::Sender<Emitted>,
        asked: T,
        scope: AskScope,
    ) {
        let request = asked.request().clone();
        elicitation::raise(sink, events, &request, || {
            self.hold(request.id(), asked, scope);
        })
        .await;
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use tokio::sync::Mutex;
    use uniji_protocol::error_code;
    use uniji_protocol::event::Event;

    use super::*;
    use crate::permission::{cancelled, selected};
    use crate::transcript::{Origin, Sink, Transcript};

    type Permissions = Asks<PermissionRequestedNotification, v2::RequestPermissionOutcome>;
    type Forms = Asks<(u8, ElicitationRequestedNotification), CreateElicitationResponse>;

    fn permission(session: &str, id: &str) -> PermissionRequestedNotification {
        serde_json::from_value(json!({
            "sessionId": session, "permissionId": id, "title": "Write a.rs",
            "options": [{"optionId": "once", "name": "Allow once", "kind": "allow_once"}],
        }))
        .expect("a permission")
    }

    fn form() -> ElicitationRequestedNotification {
        serde_json::from_value(json!({
            "sessionId": "s1", "elicitationId": "e1", "mode": "form", "message": "Which colour?",
            "requestedSchema": {"type": "object", "required": ["colour"],
                "properties": {"colour": {"type": "string"}}},
        }))
        .expect("a form")
    }

    fn accepted(content: &serde_json::Value) -> CreateElicitationResponse {
        serde_json::from_value(json!({"action": "accept", "content": content})).expect("a response")
    }

    fn holding() -> Permissions {
        let asks = Permissions::default();
        asks.hold("p1", permission("s1", "p1"), AskScope::Turn);
        asks
    }

    #[test]
    fn an_option_not_offered_is_refused_unsent_and_stays_waiting() {
        let asks = holding();
        let (events, mut heard) = broadcast::channel(4);
        let refused = asks
            .answer("p1", &events, selected("twice"), |_| {
                panic!("sent an option the agent never offered")
            })
            .expect_err("not offered");
        assert_eq!(refused.code, error_code::INVALID_PARAMS);
        assert!(heard.try_recv().is_err());
        assert_eq!(asks.pending("s1").len(), 1);
    }

    #[test]
    fn an_answer_the_agent_could_not_be_sent_leaves_its_request_waiting() {
        let asks = holding();
        let (events, mut heard) = broadcast::channel(4);
        let unsent = || RpcError::unreachable("gone".to_string());
        let refused = asks.answer("p1", &events, selected("once"), |_| Err(unsent()));
        assert_eq!(refused.expect_err("unsent").code, unsent().code);
        assert!(heard.try_recv().is_err());
        assert_eq!(asks.pending("s1").len(), 1);
    }

    #[test]
    fn a_late_answer_is_refused_with_the_one_that_won() {
        let asks = holding();
        let (events, mut heard) = broadcast::channel(4);
        asks.answer("p1", &events, selected("once"), |_| Ok(()))
            .expect("answered");
        assert!(matches!(
            heard.try_recv(),
            Ok((Event::PermissionResolved(_), _))
        ));

        let late = asks
            .answer("p1", &events, cancelled(), |_| panic!("sent a late answer"))
            .expect_err("already answered");
        assert_eq!(late.code, error_code::UNKNOWN_PERMISSION);
        assert_eq!(late.data.expect("what won")["outcome"]["optionId"], "once");
        assert_eq!(asks.unknown("p2").data, None);
        assert!(heard.try_recv().is_err(), "announced once");
    }

    #[tokio::test]
    async fn a_form_is_answerable_by_what_fits_it_until_it_resolves() {
        let forms = Forms::default();
        let (events, _heard) = broadcast::channel(4);
        forms.hold("e1", (7, form()), AskScope::Turn);

        let unfit = forms
            .answerable("e1", &accepted(&json!({"colour": 3})), |_| ())
            .await;
        assert!(unfit.is_err(), "a number is no colour");

        let blue = accepted(&json!({"colour": "blue"}));
        let (turn, key) = forms
            .answerable("e1", &blue, |(key, _)| *key)
            .await
            .expect("its turn");
        assert_eq!(key, 7);
        drop(turn);

        forms.resolve("e1", &events, |_| elicitation::cancelled());
        let late = forms.answerable("e1", &blue, |_| ()).await;
        let late = late.expect_err("already resolved");
        assert_eq!(late.code, error_code::UNKNOWN_ELICITATION);
        assert_eq!(late.data.expect("what won")["response"]["action"], "cancel");
        assert!(forms.resolve("e1", &events, |_| blue).is_none());
    }

    #[test]
    fn requests_are_listed_and_block_in_their_own_session() {
        let asks = holding();
        asks.hold("p2", permission("s2", "p2"), AskScope::Background);
        assert_eq!(asks.pending("s2"), [permission("s2", "p2")]);
        assert!(asks.holds_in("s1", AskScope::Turn));
        assert!(!asks.holds_in("s2", AskScope::Turn));

        let (events, mut heard) = broadcast::channel(4);
        let settled = asks.resolve_each(
            &events,
            |_, scope| scope == AskScope::Background,
            |_| cancelled(),
        );
        assert_eq!(settled, [(permission("s2", "p2"), cancelled())]);
        assert!(heard.try_recv().is_ok());
        assert_eq!(asks.pending("s1").len(), 1);
    }

    #[tokio::test]
    async fn a_raised_request_is_held_once_it_is_heard_of() {
        let transcript = Mutex::new(Transcript::<()>::default());
        let (events, mut heard) = broadcast::channel(8);
        let sink = Sink {
            session_id: "s1",
            transcript: &transcript,
            events: &events,
            origin: Origin::default(),
        };
        let asks = Permissions::default();
        let mut turn = TurnState::default();
        let asked = permission("s1", "p1");
        asks.raise(&sink, &events, &mut turn, asked, AskScope::Turn)
            .await;
        let forms = Forms::default();
        forms
            .raise(&sink, &events, (0, form()), AskScope::Background)
            .await;

        assert!(asks.holds_in("s1", AskScope::Turn));
        assert!(forms.holds_in("s1", AskScope::Background));
        assert_eq!(transcript.lock().await.entries().len(), 2);
        let mut kinds = Vec::new();
        while let Ok((event, _)) = heard.try_recv() {
            kinds.push(match event {
                Event::PermissionRequested(_) => "permission",
                Event::ElicitationRequested(_) => "form",
                _ => "entry",
            });
        }
        assert_eq!(kinds, ["entry", "permission", "entry", "form"]);
    }
}
