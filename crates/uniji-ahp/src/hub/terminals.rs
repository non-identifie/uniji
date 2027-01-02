//! The terminal channels a running call names, followed while the call runs.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use ahp::{Client, SubscriptionEvent};
use ahp_types::state::{Snapshot, SnapshotState, TerminalState};
use tokio::sync::broadcast;
use uniji_server::backend::Emitted;

use super::{Hub, locked};
use crate::live::Live;
use crate::terminal;

pub(super) type Followings = Arc<Mutex<HashMap<String, Followed>>>;

static TOKENS: AtomicU64 = AtomicU64::new(0);

pub(super) struct Followed {
    live: Arc<Live>,
    /// The session's refold count when the terminal was read: a refold drops what was read.
    refolds: u64,
    /// Which follow owns the channel: a newer one for the same terminal ends an older one.
    token: u64,
    once: bool,
}

impl Hub {
    /// Follows each terminal `live`'s running calls name, and leaves the ones they no longer do.
    pub(super) async fn follow_terminals(&self, live: &Arc<Live>) {
        let wanted = live.running_terminals().await;
        let refolds = live.refolds();
        let (left, missing) = {
            let held = locked(&self.terminals);
            let left: Vec<String> = held
                .iter()
                .filter(|(uri, followed)| {
                    Arc::ptr_eq(&followed.live, live) && !followed.once && !wanted.contains(uri)
                })
                .map(|(uri, _)| uri.clone())
                .collect();
            let missing: Vec<String> = wanted
                .into_iter()
                .filter(|uri| {
                    held.get(uri)
                        .is_none_or(|followed| followed.once || followed.refolds != refolds)
                })
                .collect();
            (left, missing)
        };
        for uri in left {
            self.unfollow(&uri).await;
        }
        for uri in missing {
            self.follow(live, uri, false);
        }
    }

    /// Reads the terminal in a task of its own, off the pump, from its channel's ordered stream;
    /// `once` reads its snapshot and leaves it.
    fn follow(&self, live: &Arc<Live>, uri: String, once: bool) {
        let token = TOKENS.fetch_add(1, Ordering::Relaxed);
        locked(&self.terminals).insert(
            uri.clone(),
            Followed {
                live: Arc::clone(live),
                refolds: live.refolds(),
                token,
                once,
            },
        );
        let follow = Follow {
            uri,
            token,
            client: self.client(),
            followings: Arc::clone(&self.terminals),
            live: Arc::clone(live),
            events: self.events.clone(),
        };
        tokio::spawn(follow.run(once));
    }

    pub(super) fn follows_terminal(&self, channel: &str) -> bool {
        locked(&self.terminals).contains_key(channel)
    }

    async fn unfollow(&self, uri: &str) {
        if locked(&self.terminals).remove(uri).is_some() {
            let _ = self.client().unsubscribe(uri.to_string()).await;
        }
    }

    pub(super) async fn unfollow_session(&self, live: &Arc<Live>) {
        let held: Vec<String> = locked(&self.terminals)
            .iter()
            .filter(|(_, followed)| Arc::ptr_eq(&followed.live, live))
            .map(|(uri, _)| uri.clone())
            .collect();
        for uri in held {
            self.unfollow(&uri).await;
        }
    }

    /// The terminals followed now, each with the chat whose call names it.
    pub(super) fn followed_terminals(&self) -> Vec<(String, Arc<Live>)> {
        locked(&self.terminals)
            .iter()
            .map(|(uri, followed)| (uri.clone(), Arc::clone(&followed.live)))
            .collect()
    }

    /// For a new connection, which holds none of the old one's subscriptions: a terminal in
    /// `before` whose call settled meanwhile is read once more, for the output it missed.
    pub(super) async fn refollow_terminals(&self, before: Vec<(String, Arc<Live>)>) {
        locked(&self.terminals).clear();
        let chats = self.open.all();
        for live in &chats {
            self.follow_terminals(live).await;
        }
        for (uri, live) in before {
            let held = chats.iter().any(|chat| Arc::ptr_eq(chat, &live));
            if held && !self.follows_terminal(&uri) {
                self.follow(&live, uri, true);
            }
        }
    }
}

struct Follow {
    uri: String,
    token: u64,
    client: Client,
    followings: Followings,
    live: Arc<Live>,
    events: broadcast::Sender<Emitted>,
}

impl Follow {
    fn registered(&self) -> Option<bool> {
        locked(&self.followings)
            .get(&self.uri)
            .map(|followed| followed.token == self.token)
    }

    async fn run(self, once: bool) {
        if self.registered() != Some(true) {
            return;
        }
        let subscribed = self.client.subscribe(self.uri.clone()).await;
        match self.registered() {
            Some(true) => {}
            Some(false) => return,
            // Left while the subscribe was in flight, which the host may have taken after the
            // unsubscribe.
            None => {
                let _ = self.client.unsubscribe(self.uri.clone()).await;
                return;
            }
        }
        let snapshot = match subscribed {
            Ok((subscribed, stream)) => subscribed
                .snapshot
                .and_then(terminal_of)
                .map(|read| (read, stream)),
            Err(error) => {
                tracing::debug!(session_id = %self.live.session_id, terminal = %self.uri, %error, "could not follow a terminal");
                None
            }
        };
        let Some(((state, mut seq), mut stream)) = snapshot else {
            self.leave().await;
            return;
        };
        self.live
            .terminal(terminal::snapshot(&self.uri, &state), &self.events)
            .await;
        if once {
            self.leave().await;
            return;
        }
        // Unsubscribing closes the stream only after what it already holds, so output the host
        // sent ahead of the call's end is still read.
        while let Some(event) = stream.recv().await {
            if self.registered() == Some(false) {
                return;
            }
            let SubscriptionEvent::Action(envelope) = event else {
                continue;
            };
            if envelope.rejection_reason.is_some() || envelope.server_seq <= seq {
                continue;
            }
            seq = envelope.server_seq;
            if let Some(change) = terminal::action(&self.uri, &envelope.action) {
                self.live.terminal(change, &self.events).await;
            }
        }
    }

    async fn leave(&self) {
        let removed = {
            let mut held = locked(&self.followings);
            let owned = held
                .get(&self.uri)
                .is_some_and(|followed| followed.token == self.token);
            owned && held.remove(&self.uri).is_some()
        };
        if removed {
            let _ = self.client.unsubscribe(self.uri.clone()).await;
        }
    }
}

fn terminal_of(snapshot: Snapshot) -> Option<(TerminalState, u64)> {
    let state = match snapshot.state {
        SnapshotState::Terminal(state) => *state,
        // The SDK reads a snapshot's type off its URI's scheme, as for a session.
        SnapshotState::Unknown(state) => serde_json::from_value(state).ok()?,
        _ => return None,
    };
    Some((state, u64::try_from(snapshot.from_seq).unwrap_or_default()))
}
