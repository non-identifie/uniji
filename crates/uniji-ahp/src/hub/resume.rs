//! A dropped connection dialled again and resumed from the last `serverSeq` heard.

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Duration;

use ahp::{Client, ClientError, ClientEvent, ClientEventStream, SubscriptionEvent};
use ahp_types::ROOT_RESOURCE_URI;
use ahp_types::commands::ReconnectResult;
use ahp_types::state::{SessionState, SnapshotState};
use uniji_protocol::entry::TranscriptReplacedNotification;
use uniji_protocol::event::Event;

use super::{Hub, decoded_session, locked};
use crate::connect;
use crate::live::{self, Live};
use crate::usage;

const FIRST_WAIT: Duration = Duration::from_millis(250);
const LONGEST_WAIT: Duration = Duration::from_secs(30);

/// How far a redial got.
enum Caught {
    Up,
    Behind,
    Refused,
}

pub(super) fn pump(hub: Weak<Hub>, mut heard: ClientEventStream) {
    tokio::spawn(async move {
        loop {
            while let Some(event) = heard.recv().await {
                let Some(hub) = hub.upgrade() else { return };
                hub.heard(event).await;
            }
            let Some(resumed) = Box::pin(resume(&hub)).await else {
                return;
            };
            heard = resumed;
        }
    });
}

/// Dials until the host answers and the hub has caught up, or the hub is gone.
async fn resume(hub: &Weak<Hub>) -> Option<ClientEventStream> {
    let mut wait = FIRST_WAIT;
    loop {
        let dial = hub.upgrade()?.dial.clone()?;
        match dial().await {
            Ok(client) => {
                let heard = client.events();
                match Box::pin(hub.upgrade()?.caught_up(client)).await {
                    Caught::Up => return Some(heard),
                    Caught::Refused => {
                        hub.upgrade()?.refused.send_replace(true);
                        return None;
                    }
                    Caught::Behind => {}
                }
            }
            Err(connect::Error::Refused(_)) => {
                hub.upgrade()?.refused.send_replace(true);
                return None;
            }
            Err(_) => {}
        }
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(LONGEST_WAIT);
    }
}

impl Hub {
    /// Takes `client` as the connection once the host has resumed it, or answered it afresh.
    async fn caught_up(&self, client: Client) -> Caught {
        self.forget_sign_ins();
        let last = self.last_seq.load(Ordering::Acquire);
        let chats: Vec<String> = locked(&self.chats).keys().cloned().collect();
        let sessions: Vec<String> = locked(&self.sessions).keys().cloned().collect();
        let subscriptions = std::iter::once(ROOT_RESOURCE_URI.to_string())
            .chain(sessions.iter().cloned())
            .chain(chats.iter().cloned())
            .collect();
        let resumed = client
            .reconnect(
                self.client_id.clone(),
                i64::try_from(last).unwrap_or(i64::MAX),
                subscriptions,
            )
            .await;
        match resumed {
            Ok(ReconnectResult::Replay(replay)) => {
                *locked(&self.client) = client;
                let contiguous = replay
                    .actions
                    .first()
                    .is_none_or(|first| first.server_seq == last + 1);
                if contiguous {
                    for envelope in replay.actions {
                        let channel = envelope.channel.clone();
                        self.heard(ClientEvent {
                            channel,
                            event: SubscriptionEvent::Action(envelope),
                        })
                        .await;
                    }
                    for channel in replay.missing {
                        self.resubscribe(&channel).await;
                    }
                } else {
                    for channel in sessions.iter().chain(&chats) {
                        self.resubscribe(channel).await;
                    }
                }
            }
            Ok(ReconnectResult::Snapshot(result)) => {
                *locked(&self.client) = client;
                let mut stale: HashSet<String> = chats.into_iter().chain(sessions).collect();
                for snapshot in result.snapshots {
                    if let SnapshotState::Root(root) = &snapshot.state {
                        locked(&self.agents).clone_from(&root.agents);
                        continue;
                    }
                    if locked(&self.sessions).contains_key(&snapshot.resource) {
                        let resource = snapshot.resource.clone();
                        if let Some(session) = decoded_session(Some(snapshot)) {
                            stale.remove(&resource);
                            self.refreshed(&resource, session).await;
                        }
                        continue;
                    }
                    let held = locked(&self.chats).get(&snapshot.resource).cloned();
                    if let Some(held) = held
                        && let Ok((chat, from_seq)) = live::chat_of(Some(snapshot))
                        && chat.turns_next_cursor.is_none()
                    {
                        stale.remove(&held.chat);
                        self.last_seq.fetch_max(from_seq, Ordering::AcqRel);
                        held.reread(chat, from_seq, &self.events).await;
                        Box::pin(self.followed(&held)).await;
                    }
                }
                for chat in stale {
                    self.resubscribe(&chat).await;
                }
            }
            Err(ClientError::Rpc(error)) if connect::refuses(error.code) => return Caught::Refused,
            Err(ClientError::Rpc(_)) => {
                let initialized = match connect::initialize(&client, &self.client_id).await {
                    Ok(initialized) => initialized,
                    Err(connect::Error::Refused(_)) => return Caught::Refused,
                    Err(_) => return Caught::Behind,
                };
                *locked(&self.client) = client;
                for snapshot in initialized.snapshots {
                    if let SnapshotState::Root(root) = snapshot.state {
                        locked(&self.agents).clone_from(&root.agents);
                    }
                }
                for channel in sessions.iter().chain(&chats) {
                    self.resubscribe(channel).await;
                }
            }
            Err(_) => return Caught::Behind,
        }
        self.sign_in(None).await;
        self.lose_waiting();
        self.refollow_terminals().await;
        self.relist().await;
        Caught::Up
    }

    /// `chat` read afresh from a new subscription, or forgotten when the host no longer has it.
    async fn resubscribe(&self, chat: &str) {
        if locked(&self.sessions).contains_key(chat) {
            let subscribed = self.client().subscribe(chat.to_string()).await;
            if let Ok((subscribed, _)) = subscribed
                && let Some(session) = decoded_session(subscribed.snapshot)
            {
                self.refreshed(chat, session).await;
            }
            return;
        }
        let Some(held) = locked(&self.chats).get(chat).cloned() else {
            return;
        };
        let read = async {
            let (subscribed, mut early) = self.client().subscribe(chat.to_string()).await.ok()?;
            let (state, from_seq) = live::chat_of(subscribed.snapshot).ok()?;
            self.older_turns(chat, state, from_seq, &mut early)
                .await
                .ok()
        };
        match read.await {
            Some((state, from_seq)) => {
                self.last_seq.fetch_max(from_seq, Ordering::AcqRel);
                held.reread(state, from_seq, &self.events).await;
                Box::pin(self.followed(&held)).await;
            }
            None => self.forget(&held).await,
        }
    }

    /// An open session's config and context reading, from the host's state of it now.
    async fn refreshed(&self, session_id: &str, state: SessionState) {
        let Some(live) = locked(&self.sessions).get(session_id).cloned() else {
            return;
        };
        let beside = self.chats_sharing_config(session_id);
        for live in std::iter::once(live).chain(beside) {
            live.held().config.clone_from(&state.config);
            self.reconfigured(&live).await;
        }
        self.read_usage(session_id, usage::context(state.meta.as_ref()), None);
    }

    /// Drops an open session so the next open subscribes again, and tells clients to reopen it.
    async fn forget(&self, held: &Arc<Live>) {
        locked(&self.chats).remove(&held.chat);
        locked(&self.sessions).remove(&held.session_id);
        self.live.lock().await.remove(&held.session_id);
        self.unfollow_session(held).await;
        held.leave();
        self.drop_worker(&held.session_id);
        let _ = self.events.send((
            Event::TranscriptReplaced(TranscriptReplacedNotification {
                session_id: held.session_id.clone(),
            }),
            None,
        ));
    }

    /// The list read again: `reconnect` replays actions, not the root's added and removed rows.
    async fn relist(&self) {
        let summaries = match self.every_session().await {
            Ok(summaries) => summaries,
            Err(error) => {
                tracing::warn!(%error, "kept the old session list: listing after a reconnect failed");
                return;
            }
        };
        let now: HashSet<String> = summaries
            .iter()
            .map(|summary| summary.resource.clone())
            .collect();
        let unlisted: HashSet<String> = {
            let mut made = locked(&self.made);
            made.retain(|resource, _| !now.contains(resource));
            made.keys().cloned().collect()
        };
        let gone: Vec<String> = locked(&self.rows)
            .keys()
            .filter(|resource| !now.contains(*resource) && !unlisted.contains(*resource))
            .cloned()
            .collect();
        for resource in gone {
            self.removed(&resource);
        }
        for summary in summaries {
            self.listed(summary);
        }
    }
}
