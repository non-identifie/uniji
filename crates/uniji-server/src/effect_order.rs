//! Which requests on one connection may be served alongside each other, and what each waits on
//! before it runs.
//!
//! The protocol specification's *Transports* page states the rule, § Ordering.

use std::collections::HashMap;

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use serde_json::Value;
use tokio::sync::oneshot;
use uniji_protocol::method;

/// Where a request falls in its connection's order.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Lane {
    /// Touches only the named session's own state, so it waits only on that session's requests.
    Session(String),
    /// Waits on every request before it, and every request after it waits on it.
    Exclusive,
}

impl Lane {
    /// The lane `method` with `params` runs in.
    #[must_use]
    pub fn of(method: &str, params: &Value) -> Self {
        let session = || params.get("sessionId")?.as_str().map(str::to_string);
        match method {
            method::PROMPT | method::SET_CONFIG_OPTION => {
                session().map_or(Self::Exclusive, Self::Session)
            }
            _ => Self::Exclusive,
        }
    }
}

type Tail = Shared<oneshot::Receiver<()>>;

/// One connection's requests whose effect may not be in place yet, by the session each names.
#[derive(Debug, Default)]
pub struct EffectOrder {
    tails: HashMap<String, Tail>,
}

/// Held by a lane request until its effect is in place; dropping it lets the next one run.
#[derive(Debug)]
pub struct Effected {
    _in_place: oneshot::Sender<()>,
}

impl EffectOrder {
    /// Takes `lane`'s place behind the requests admitted before it: what to wait on before
    /// running, and, for a session's request, the guard its successors wait on. Never waits, so
    /// the requests are admitted in the order they were read.
    pub fn admit(&mut self, lane: &Lane) -> (BoxFuture<'static, ()>, Option<Effected>) {
        self.tails
            .retain(|_, tail| tail.clone().now_or_never().is_none());
        match lane {
            Lane::Exclusive => {
                let tails: Vec<Tail> = self.tails.drain().map(|(_, tail)| tail).collect();
                let all = futures::future::join_all(tails).map(|_| ());
                (all.boxed(), None)
            }
            Lane::Session(session) => {
                let (in_place, tail) = oneshot::channel();
                let before = self.tails.insert(session.clone(), tail.shared());
                let wait = async move {
                    if let Some(before) = before {
                        let _ = before.await;
                    }
                };
                (
                    wait.boxed(),
                    Some(Effected {
                        _in_place: in_place,
                    }),
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;
    use serde_json::json;

    use super::*;

    fn on(session: &str) -> Lane {
        Lane::Session(session.to_string())
    }

    #[test]
    fn a_prompt_and_a_config_set_run_in_their_session_and_the_rest_alone() {
        let named = json!({"sessionId": "s1"});
        assert_eq!(Lane::of(method::PROMPT, &named), on("s1"));
        assert_eq!(Lane::of(method::SET_CONFIG_OPTION, &named), on("s1"));
        assert_eq!(Lane::of(method::OPEN_SESSION, &named), Lane::Exclusive);
        assert_eq!(Lane::of(method::LIST_SESSIONS, &json!({})), Lane::Exclusive);
        assert_eq!(Lane::of(method::PROMPT, &json!({})), Lane::Exclusive);
    }

    #[test]
    fn a_request_waits_on_its_own_session_and_not_on_another() {
        let mut order = EffectOrder::default();
        let (first, first_effected) = order.admit(&on("s1"));
        let (other, _other_effected) = order.admit(&on("s2"));
        let (second, _second_effected) = order.admit(&on("s1"));

        assert_eq!(first.now_or_never(), Some(()));
        assert_eq!(other.now_or_never(), Some(()));
        let mut second = second;
        assert_eq!((&mut second).now_or_never(), None, "behind the first");
        drop(first_effected);
        assert_eq!(second.now_or_never(), Some(()));
    }

    #[test]
    fn an_exclusive_request_waits_on_every_session() {
        let mut order = EffectOrder::default();
        let (_, s1) = order.admit(&on("s1"));
        let (_, s2) = order.admit(&on("s2"));
        let (mut exclusive, guard) = order.admit(&Lane::Exclusive);
        assert!(guard.is_none());

        drop(s1);
        assert_eq!((&mut exclusive).now_or_never(), None, "s2 still in flight");
        drop(s2);
        assert_eq!(exclusive.now_or_never(), Some(()));

        let (after, _) = order.admit(&on("s1"));
        assert_eq!(after.now_or_never(), Some(()), "nothing left to wait on");
    }

    #[test]
    fn a_session_whose_requests_took_effect_is_forgotten() {
        let mut order = EffectOrder::default();
        drop(order.admit(&on("s1")));
        let _ = order.admit(&on("s2"));
        assert_eq!(order.tails.len(), 1);
    }
}
