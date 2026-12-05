//! The starts a daemon has already answered, held by their client's key so a retry gets
//! the first answer instead of a second session.

use std::collections::VecDeque;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use serde_json::Value;
use tokio::sync::watch;
use uniji_protocol::RpcError;

type Reply = Result<Value, RpcError>;
type Starts = Arc<Mutex<VecDeque<Start>>>;

const HELD_STARTS: usize = 256;

struct Start {
    key: String,
    reply: watch::Receiver<Option<Reply>>,
}

/// The starts answered or in flight, by their client's key.
#[derive(Default)]
pub struct StartKeys {
    starts: Starts,
}

impl std::fmt::Debug for StartKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let held = self
            .starts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len();
        f.debug_struct("StartKeys").field("held", &held).finish()
    }
}

impl StartKeys {
    /// A refusal is forgotten, so a later start under the key asks again.
    pub(crate) async fn once(
        &self,
        key: String,
        making: impl Future<Output = Reply> + Send + 'static,
    ) -> Reply {
        let mut reply = self.held_or_making(key, making);
        let settled = reply
            .wait_for(Option::is_some)
            .await
            .map(|settled| settled.clone());
        if let Ok(Some(settled)) = settled {
            return settled;
        }
        forget(&self.starts, &reply);
        Err(RpcError::internal_error(
            "the session's start ended without an answer",
        ))
    }

    fn held_or_making(
        &self,
        key: String,
        making: impl Future<Output = Reply> + Send + 'static,
    ) -> watch::Receiver<Option<Reply>> {
        let mut starts = self.starts.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(start) = starts.iter().find(|start| start.key == key) {
            return start.reply.clone();
        }
        let (settle, reply) = watch::channel(None);
        if starts.len() == HELD_STARTS {
            starts.pop_front();
        }
        starts.push_back(Start {
            key,
            reply: reply.clone(),
        });
        let held = Arc::clone(&self.starts);
        let own = reply.clone();
        // A task of its own, since the client that asked may be gone by the time the
        // session exists, and a retry has to find that session rather than make another.
        tokio::spawn(async move {
            let made = making.await;
            if made.is_err() {
                forget(&held, &own);
            }
            let _ = settle.send(Some(made));
        });
        reply
    }
}

fn forget(starts: &Mutex<VecDeque<Start>>, reply: &watch::Receiver<Option<Reply>>) {
    starts
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .retain(|start| !start.reply.same_channel(reply));
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde_json::json;
    use tokio::sync::Notify;

    use super::*;

    fn counting(made: &Arc<AtomicUsize>) -> impl Future<Output = Reply> + Send + 'static {
        let made = Arc::clone(made);
        async move {
            let n = made.fetch_add(1, Ordering::SeqCst);
            Ok(json!(n))
        }
    }

    #[tokio::test]
    async fn a_key_makes_once_and_answers_alike() {
        let keys = StartKeys::default();
        let made = Arc::new(AtomicUsize::new(0));

        let first = keys.once("k".into(), counting(&made)).await;
        let second = keys.once("k".into(), counting(&made)).await;

        assert_eq!(first, second);
        assert_eq!(made.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_second_asker_waits_for_the_start_in_flight() {
        let keys = Arc::new(StartKeys::default());
        let made = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(Notify::new());

        let gated = {
            let (made, release) = (Arc::clone(&made), Arc::clone(&release));
            async move {
                release.notified().await;
                made.fetch_add(1, Ordering::SeqCst);
                Ok(json!("session"))
            }
        };
        let first = tokio::spawn({
            let keys = Arc::clone(&keys);
            async move { keys.once("k".into(), gated).await }
        });
        tokio::task::yield_now().await;
        let second = tokio::spawn({
            let (keys, made) = (Arc::clone(&keys), Arc::clone(&made));
            async move { keys.once("k".into(), counting(&made)).await }
        });
        tokio::task::yield_now().await;
        assert_eq!(made.load(Ordering::SeqCst), 0);

        release.notify_one();

        assert_eq!(first.await.expect("joins"), Ok(json!("session")));
        assert_eq!(second.await.expect("joins"), Ok(json!("session")));
        assert_eq!(made.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn the_start_outlives_the_asker_that_gave_up() {
        let keys = Arc::new(StartKeys::default());
        let made = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(Notify::new());

        let gated = {
            let (made, release) = (Arc::clone(&made), Arc::clone(&release));
            async move {
                release.notified().await;
                made.fetch_add(1, Ordering::SeqCst);
                Ok(json!("session"))
            }
        };
        let gave_up = tokio::spawn({
            let keys = Arc::clone(&keys);
            async move { keys.once("k".into(), gated).await }
        });
        tokio::task::yield_now().await;
        gave_up.abort();
        let _ = gave_up.await;

        release.notify_one();
        let reclaimed = keys.once("k".into(), counting(&made)).await;

        assert_eq!(reclaimed, Ok(json!("session")));
        assert_eq!(made.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_refusal_is_answered_then_forgotten() {
        let keys = StartKeys::default();
        let made = Arc::new(AtomicUsize::new(0));

        let refused = keys
            .once("k".into(), async {
                Err(RpcError::agent_unavailable("no adapter"))
            })
            .await;
        let retried = keys.once("k".into(), counting(&made)).await;

        assert_eq!(refused, Err(RpcError::agent_unavailable("no adapter")));
        assert_eq!(retried, Ok(json!(0)));
    }

    #[tokio::test]
    async fn a_start_that_never_answers_is_refused_and_forgotten() {
        let keys = StartKeys::default();
        let made = Arc::new(AtomicUsize::new(0));

        let panicked = keys
            .once("k".into(), async { panic!("the start died") })
            .await;
        let retried = keys.once("k".into(), counting(&made)).await;

        assert!(panicked.is_err());
        assert_eq!(retried, Ok(json!(0)));
    }

    #[tokio::test]
    async fn only_the_most_recent_starts_are_held() {
        let keys = StartKeys::default();
        let made = Arc::new(AtomicUsize::new(0));

        keys.once("oldest".into(), counting(&made))
            .await
            .expect("made");
        for n in 0..HELD_STARTS {
            keys.once(format!("k{n}"), counting(&made))
                .await
                .expect("made");
        }
        let before = made.load(Ordering::SeqCst);
        keys.once("oldest".into(), counting(&made))
            .await
            .expect("made");

        assert_eq!(made.load(Ordering::SeqCst), before + 1);
    }
}
