//! A dropped connection dialled again and resumed from the last `serverSeq` heard.

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Duration;

use ahp::{Client, ClientError, ClientEvent, ClientEventStream, SubscriptionEvent};
use ahp_types::ROOT_RESOURCE_URI;
use ahp_types::commands::ReconnectResult;
use ahp_types::state::{SessionState, SnapshotState};
use tokio::time::Instant;
use uniji_server::transcript::transcript_replaced;

use super::{Hub, decoded_session, locked};
use crate::connect;
use crate::live::{self, Live};
use crate::usage;

const FIRST_WAIT: Duration = Duration::from_millis(250);
const LONGEST_WAIT: Duration = Duration::from_secs(30);

/// How long a connection waits for a looked-up host to come back, as a restart does, before it
/// ends, so that its client reads the host as away.
const RETURNS_WITHIN: Duration = Duration::from_secs(10);
const LONGEST_LOOK: Duration = Duration::from_secs(2);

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

/// Dials until the host answers and the hub has caught up, or gives the host up.
async fn resume(hub: &Weak<Hub>) -> Option<ClientEventStream> {
    let mut wait = FIRST_WAIT;
    let lost = Instant::now();
    let looked_up = hub.upgrade()?.signing.is_vscodes();
    let longest = if looked_up {
        LONGEST_LOOK
    } else {
        LONGEST_WAIT
    };
    loop {
        let dial = hub.upgrade()?.dial.clone()?;
        match dial().await {
            Ok(client) => {
                let heard = client.events();
                match Box::pin(hub.upgrade()?.caught_up(client)).await {
                    Caught::Up => return Some(heard),
                    Caught::Refused if !looked_up => {
                        hub.upgrade()?.refused.send_replace(true);
                        return None;
                    }
                    Caught::Behind | Caught::Refused => {}
                }
            }
            Err(connect::Error::Refused(_)) => {
                hub.upgrade()?.refused.send_replace(true);
                return None;
            }
            Err(_) => {}
        }
        if looked_up && lost.elapsed() >= RETURNS_WITHIN {
            hub.upgrade()?.refused.send_replace(true);
            return None;
        }
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(longest);
    }
}

impl Hub {
    /// Takes `client` as the connection once the host has resumed it, or answered it afresh.
    async fn caught_up(&self, client: Client) -> Caught {
        self.forget_sign_ins();
        let last = self.last_seq.load(Ordering::Acquire);
        let (sessions, chats) = self.open.channels();
        // Catching up leaves the terminals whose calls ended meanwhile.
        let terminals = self.followed_terminals();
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
                        self.root_read(root);
                        continue;
                    }
                    if self.open.session(&snapshot.resource).is_some() {
                        let resource = snapshot.resource.clone();
                        if let Some(session) = decoded_session(Some(snapshot)) {
                            stale.remove(&resource);
                            self.refreshed(&resource, session).await;
                        }
                        continue;
                    }
                    if let Some(held) = self.open.chat(&snapshot.resource)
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
                // A host started since numbers its actions afresh.
                let seq = u64::try_from(initialized.server_seq).unwrap_or_default();
                self.last_seq.store(seq, Ordering::Release);
                for snapshot in initialized.snapshots {
                    if let SnapshotState::Root(root) = snapshot.state {
                        self.root_read(&root);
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
        self.refollow_terminals(terminals).await;
        self.relist().await;
        Caught::Up
    }

    /// `chat` read afresh from a new subscription, or forgotten when the host no longer has it.
    async fn resubscribe(&self, chat: &str) {
        if self.open.session(chat).is_some() {
            let subscribed = self.client().subscribe(chat.to_string()).await;
            if let Ok((subscribed, _)) = subscribed
                && let Some(session) = decoded_session(subscribed.snapshot)
            {
                self.refreshed(chat, session).await;
            }
            return;
        }
        let Some(held) = self.open.chat(chat) else {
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

    /// An open session's config, context reading and chats, from the host's state of it now.
    async fn refreshed(&self, session_id: &str, state: SessionState) {
        let Some(live) = self.open.session(session_id) else {
            return;
        };
        self.recatalogued(session_id, &live.chat, &state.chats)
            .await;
        let beside = self.chats_sharing_config(session_id);
        for live in std::iter::once(live).chain(beside) {
            live.held().config.clone_from(&state.config);
            self.reconfigured(&live).await;
        }
        self.read_usage(session_id, usage::context(state.meta.as_ref()), None);
    }

    /// Drops an open session so the next open subscribes again, and tells clients to reopen it.
    async fn forget(&self, held: &Arc<Live>) {
        self.open.forget(&held.session_id).await;
        self.unfollow_session(held).await;
        held.leave();
        self.drop_worker(&held.session_id);
        let _ = self
            .events
            .send((transcript_replaced(&held.session_id), None));
    }

    /// The list read again: `reconnect` replays actions, not the root's added and removed rows.
    async fn relist(&self) {
        let reading = self.list.read();
        let summaries = match self.every_session().await {
            Ok(summaries) => summaries,
            Err(error) => {
                tracing::warn!(%error, "kept the old session list: listing after a reconnect failed");
                return;
            }
        };
        let page = self.with_made(summaries);
        let order = reading.order();
        let (mut listed, page) = reading.finish(page);
        let now: HashSet<&String> = page.iter().map(|(resource, _)| resource).collect();
        let gone: Vec<String> = listed
            .keys()
            .filter(|resource| !now.contains(resource))
            .cloned()
            .collect();
        for resource in gone {
            listed.remove_read(order, &resource);
            listed.send_deleted(resource);
        }
        for (resource, summary) in page {
            let session = self.row(&summary);
            listed.put_read(order, &resource, summary);
            listed.send_changed(session);
        }
        drop(listed);
        for live in self.open.sessions() {
            self.announce_side_chats(&live.session_id);
        }
    }
}
