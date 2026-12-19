//! Which inbox items the stream delivered.
//!
//! A sender learns an item's id only from its POST's answer, and `session.inbox.delivered` can
//! arrive before that answer, so a sender takes an [`Expecting`] guard before the POST and
//! reads the settlement after it. The `OpenCode` backend page § Turns

use std::collections::HashMap;

use tokio::sync::watch;

/// How an inbox item left the queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Settled {
    /// Handed to the model, in the running turn or one it opened.
    Delivered,
    Cancelled,
    /// The event stream dropped, so whether the item was delivered is unknown.
    Lost,
}

#[derive(Default)]
struct State {
    losses: usize,
    expecting: usize,
    settled: HashMap<String, Settled>,
}

/// One state behind one lock, so registering a sender, recording a settlement and clearing
/// the record after the last sender cannot interleave.
pub(crate) struct Inbox {
    state: watch::Sender<State>,
}

impl Default for Inbox {
    fn default() -> Self {
        Self {
            state: watch::Sender::new(State::default()),
        }
    }
}

impl Inbox {
    pub(crate) fn delivered(&self, id: &str) {
        self.settle(id, Settled::Delivered);
    }

    pub(crate) fn cancelled(&self, id: &str) {
        self.settle(id, Settled::Cancelled);
    }

    /// Settles every sender still waiting: the stream may have missed their items' events.
    pub(crate) fn lost(&self) {
        self.state.send_modify(|state| state.losses += 1);
    }

    fn settle(&self, id: &str, settled: Settled) {
        self.state.send_modify(|state| {
            if state.expecting > 0 {
                state.settled.insert(id.to_string(), settled);
            }
        });
    }

    /// Whether a sender waits on an item, one whose id its POST has not answered included.
    pub(crate) fn awaited(&self) -> bool {
        self.state.borrow().expecting > 0
    }

    /// Starts recording settlements, until the guard drops.
    pub(crate) fn await_settlement(&self) -> Expecting<'_> {
        let mut losses = 0;
        self.state.send_modify(|state| {
            state.expecting += 1;
            losses = state.losses;
        });
        Expecting {
            inbox: self,
            losses,
        }
    }
}

pub(crate) struct Expecting<'a> {
    inbox: &'a Inbox,
    losses: usize,
}

impl Expecting<'_> {
    pub(crate) async fn settled(&self, id: &str) -> Settled {
        let mut changes = self.inbox.state.subscribe();
        let Ok(state) = changes
            .wait_for(|state| state.settled.contains_key(id) || state.losses != self.losses)
            .await
        else {
            return Settled::Lost;
        };
        state.settled.get(id).copied().unwrap_or(Settled::Lost)
    }
}

impl Drop for Expecting<'_> {
    fn drop(&mut self) {
        self.inbox.state.send_modify(|state| {
            state.expecting -= 1;
            if state.expecting == 0 {
                state.settled.clear();
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_delivered_item_settles_as_delivered() {
        let inbox = Inbox::default();
        let expecting = inbox.await_settlement();

        inbox.delivered("msg_1");

        assert_eq!(expecting.settled("msg_1").await, Settled::Delivered);
    }

    #[tokio::test]
    async fn a_cancelled_item_settles_as_cancelled() {
        let inbox = Inbox::default();
        let expecting = inbox.await_settlement();

        inbox.cancelled("msg_1");

        assert_eq!(expecting.settled("msg_1").await, Settled::Cancelled);
    }

    #[tokio::test]
    async fn a_lost_stream_settles_a_waiting_item_as_lost() {
        let inbox = Inbox::default();
        let expecting = inbox.await_settlement();

        inbox.lost();

        assert_eq!(expecting.settled("msg_1").await, Settled::Lost);
    }

    #[tokio::test]
    async fn a_loss_before_the_guard_does_not_count() {
        let inbox = Inbox::default();
        inbox.lost();
        let expecting = inbox.await_settlement();

        inbox.delivered("msg_1");

        assert_eq!(expecting.settled("msg_1").await, Settled::Delivered);
    }

    #[tokio::test]
    async fn nothing_is_kept_without_a_guard() {
        let inbox = Inbox::default();
        inbox.delivered("msg_1");

        let expecting = inbox.await_settlement();
        inbox.delivered("msg_2");

        assert!(!inbox.state.borrow().settled.contains_key("msg_1"));
        assert_eq!(expecting.settled("msg_2").await, Settled::Delivered);
        drop(expecting);
        assert!(inbox.state.borrow().settled.is_empty());
    }

    #[tokio::test]
    async fn the_last_guard_leaving_keeps_the_record_while_another_waits() {
        let inbox = Inbox::default();
        let first = inbox.await_settlement();
        let second = inbox.await_settlement();
        inbox.delivered("msg_1");

        drop(first);

        assert_eq!(second.settled("msg_1").await, Settled::Delivered);
    }
}
