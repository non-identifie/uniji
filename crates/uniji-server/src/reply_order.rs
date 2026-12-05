//! Where the reply to a respond falls among its connection's live events: after the resolution,
//! and, for the answer that won, before everything published behind it.
//!
//! The protocol specification's *Permissions* page states the rule, § The life of a request.

use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use uniji_protocol::event::Event;
use uniji_protocol::method;

/// A request a person answers, by the id its respond names.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Question {
    /// A permission.
    Permission(String),
    /// An elicitation.
    Elicitation(String),
}

impl Question {
    /// The question `method` answers with `params`, when it is a respond.
    #[must_use]
    pub fn answered_by(method: &str, params: &Value) -> Option<Self> {
        let id = |key: &str| params.get(key)?.as_str().map(str::to_string);
        match method {
            method::PERMISSION_RESPOND => id("permissionId").map(Self::Permission),
            method::ELICITATION_RESPOND => id("elicitationId").map(Self::Elicitation),
            _ => None,
        }
    }

    /// The question `event` resolves.
    #[must_use]
    pub fn resolved_by(event: &Event) -> Option<Self> {
        match event {
            Event::PermissionResolved(resolved) => {
                Some(Self::Permission(resolved.permission_id.clone()))
            }
            Event::ElicitationResolved(resolved) => {
                Some(Self::Elicitation(resolved.elicitation_id.0.to_string()))
            }
            _ => None,
        }
    }
}

/// What a connection's request loop asks of the forwarder of its live events.
#[derive(Debug)]
pub struct Step(Asking);

#[derive(Debug)]
enum Asking {
    Pause(Question),
    CatchUp(oneshot::Sender<()>),
    Release,
}

/// The request loop's half.
#[derive(Debug)]
pub struct ReplyOrder(mpsc::UnboundedSender<Step>);

/// One request's place in the order, held until its reply is queued.
#[derive(Debug)]
pub struct Ordered<'a>(Option<&'a ReplyOrder>);

/// The forwarder's half.
#[derive(Debug)]
pub struct Pace {
    steps: mpsc::UnboundedReceiver<Step>,
    pause_behind: Option<Question>,
    paused: bool,
    catching_up: Option<(usize, oneshot::Sender<()>)>,
}

impl ReplyOrder {
    /// Both halves, for one connection.
    #[must_use]
    pub fn new() -> (Self, Pace) {
        let (order, steps) = mpsc::unbounded_channel();
        let pace = Pace {
            steps,
            pause_behind: None,
            paused: false,
            catching_up: None,
        };
        (Self(order), pace)
    }

    /// Keeps the events behind the resolution of `question` back while the guard is held. Taken
    /// before the answer is served, so it is in place before that answer can resolve anything.
    #[must_use]
    pub fn behind(&self, question: Option<Question>) -> Ordered<'_> {
        Ordered(question.map(|question| {
            let _ = self.0.send(Step(Asking::Pause(question)));
            self
        }))
    }
}

impl Ordered<'_> {
    /// Waits until everything published by now is forwarded, up to the resolution kept behind.
    pub async fn caught_up(&self) {
        let Some(ReplyOrder(steps)) = self.0 else {
            return;
        };
        let (reached, forwarded) = oneshot::channel();
        if steps.send(Step(Asking::CatchUp(reached))).is_ok() {
            let _ = forwarded.await;
        }
    }
}

impl Drop for Ordered<'_> {
    fn drop(&mut self) {
        if let Some(ReplyOrder(steps)) = self.0 {
            let _ = steps.send(Step(Asking::Release));
        }
    }
}

impl Pace {
    /// The next thing asked; never, once the request loop is gone. Cancel safe.
    pub async fn next(&mut self) -> Step {
        match self.steps.recv().await {
            Some(step) => step,
            None => std::future::pending().await,
        }
    }

    /// Takes what [`Self::next`] answered, with `waiting` events published and not yet forwarded.
    pub fn take(&mut self, Step(asking): Step, waiting: usize) {
        match asking {
            Asking::Pause(question) => self.pause_behind = Some(question),
            Asking::CatchUp(reached) => self.catching_up = Some((waiting, reached)),
            Asking::Release => {
                self.pause_behind = None;
                self.paused = false;
            }
        }
        self.tell_if_caught_up();
    }

    /// Takes everything asked so far. Called with an event in hand and `behind` it waiting: a
    /// pause that covers the event was asked for before the event was published.
    pub fn take_asked(&mut self, behind: usize) {
        while let Ok(step) = self.steps.try_recv() {
            self.take(step, behind + 1);
        }
    }

    /// Whether the forwarder leaves the events where they are.
    #[must_use]
    pub fn is_paused(&self) -> bool {
        self.paused
    }

    /// Notes that one event was forwarded or left out for this connection, and what it resolved.
    pub fn forwarded(&mut self, resolved: Option<&Question>) {
        if resolved.is_some() && self.pause_behind.as_ref() == resolved {
            self.paused = true;
        }
        if let Some((waiting, _)) = &mut self.catching_up {
            *waiting = waiting.saturating_sub(1);
        }
        self.tell_if_caught_up();
    }

    fn tell_if_caught_up(&mut self) {
        if let Some((_, reached)) = self
            .catching_up
            .take_if(|(waiting, _)| self.paused || *waiting == 0)
        {
            let _ = reached.send(());
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;
    use serde_json::json;
    use uniji_protocol::permission::PermissionResolvedNotification;

    use super::*;

    fn resolved(id: &str) -> Event {
        Event::PermissionResolved(PermissionResolvedNotification {
            session_id: "s1".into(),
            permission_id: id.into(),
            outcome: serde_json::from_value(json!({"outcome": "cancelled"})).expect("an outcome"),
        })
    }

    fn p1() -> Question {
        Question::Permission("p1".into())
    }

    /// What the forwarder does with `waiting` events, the way both servers' loops do it.
    fn forward(pace: &mut Pace, waiting: &mut Vec<Event>) -> usize {
        let mut sent = 0;
        while !pace.is_paused() && !waiting.is_empty() {
            let event = waiting.remove(0);
            pace.take_asked(waiting.len());
            sent += 1;
            pace.forwarded(Question::resolved_by(&event).as_ref());
        }
        sent
    }

    #[test]
    fn a_respond_names_its_question_and_nothing_else_does() {
        assert_eq!(
            Question::answered_by(method::PERMISSION_RESPOND, &json!({"permissionId": "p1"})),
            Some(p1())
        );
        assert_eq!(
            Question::answered_by(method::ELICITATION_RESPOND, &json!({"elicitationId": "e1"})),
            Some(Question::Elicitation("e1".into()))
        );
        assert_eq!(
            Question::answered_by(method::PERMISSION_RESPOND, &json!({})),
            None
        );
        assert_eq!(
            Question::answered_by(method::PROMPT, &json!({"permissionId": "p1"})),
            None
        );
    }

    #[tokio::test]
    async fn the_winners_reply_falls_right_behind_its_resolution() {
        let (order, mut pace) = ReplyOrder::new();
        let mut waiting = vec![resolved("other"), resolved("p1"), resolved("behind")];
        let ordered = order.behind(Some(p1()));
        assert_eq!(forward(&mut pace, &mut waiting), 2);
        assert!(pace.is_paused());

        {
            let mut caught_up = std::pin::pin!(ordered.caught_up());
            assert_eq!(caught_up.as_mut().now_or_never(), None);
            let step = pace.next().await;
            pace.take(step, waiting.len());
            assert_eq!(caught_up.now_or_never(), Some(()));
        }

        drop(ordered);
        let step = pace.next().await;
        pace.take(step, waiting.len());
        assert_eq!(forward(&mut pace, &mut waiting), 1);
    }

    #[tokio::test]
    async fn a_losers_reply_waits_for_what_was_published_and_no_longer() {
        let (order, mut pace) = ReplyOrder::new();
        let mut waiting = vec![resolved("other"), resolved("another")];
        let ordered = order.behind(Some(p1()));
        let mut caught_up = std::pin::pin!(ordered.caught_up());
        assert_eq!(caught_up.as_mut().now_or_never(), None);
        let step = pace.next().await;
        pace.take(step, waiting.len());
        let step = pace.next().await;
        pace.take(step, waiting.len());
        assert_eq!(caught_up.as_mut().now_or_never(), None);

        waiting.push(resolved("published later"));
        assert_eq!(forward(&mut pace, &mut waiting), 3);
        assert_eq!(caught_up.now_or_never(), Some(()));
        assert!(!pace.is_paused());
    }

    #[tokio::test]
    async fn an_event_in_hand_is_counted_as_published() {
        let (order, mut pace) = ReplyOrder::new();
        let ordered = order.behind(Some(p1()));
        let mut caught_up = std::pin::pin!(ordered.caught_up());
        assert_eq!(caught_up.as_mut().now_or_never(), None);
        let mut waiting = vec![resolved("in hand")];
        assert_eq!(forward(&mut pace, &mut waiting), 1);
        assert_eq!(caught_up.now_or_never(), Some(()));
    }

    #[tokio::test]
    async fn a_forwarder_that_is_gone_holds_no_reply() {
        let (order, pace) = ReplyOrder::new();
        drop(pace);
        let ordered = order.behind(Some(p1()));
        assert_eq!(ordered.caught_up().now_or_never(), Some(()));
    }

    #[test]
    fn a_request_that_answers_nothing_waits_for_nothing() {
        let (order, mut pace) = ReplyOrder::new();
        assert_eq!(order.behind(None).caught_up().now_or_never(), Some(()));
        assert!(pace.next().now_or_never().is_none());
    }
}
