//! The open sessions, each found by its session id or by its chat's channel.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use uniji_server::sync::locked;

use crate::live::Live;

/// Every chat held open: each session's main one, and those followed as sessions of their own.
#[derive(Default)]
pub(super) struct OpenSessions {
    /// Held while a session is opened or forgotten, so none is opened twice or forgotten half open.
    changing: tokio::sync::Mutex<()>,
    /// By session id, under a lock of its own: the pump reads it while a session opens.
    held: Mutex<HashMap<String, Entry>>,
}

struct Entry {
    live: Arc<Live>,
    /// Whether the session's own channel is subscribed to beside its chat's.
    on_session_channel: bool,
}

/// A session just forgotten, whose channels the host still sends.
pub(super) struct Forgotten {
    pub live: Arc<Live>,
    pub on_session_channel: bool,
}

/// The one opening or forgetting allowed at a time, which alone adds a session.
pub(super) struct Changing<'a> {
    sessions: &'a OpenSessions,
    _turn: tokio::sync::MutexGuard<'a, ()>,
}

impl OpenSessions {
    /// Waits out an open or a forget in progress.
    pub(super) async fn lock(&self) -> Changing<'_> {
        Changing {
            sessions: self,
            _turn: self.changing.lock().await,
        }
    }

    pub(super) async fn forget(&self, session_id: &str) -> Option<Forgotten> {
        let _changing = self.lock().await;
        locked(&self.held)
            .remove(session_id)
            .map(|entry| Forgotten {
                live: entry.live,
                on_session_channel: entry.on_session_channel,
            })
    }

    /// The open session `session_id`, a followed chat included.
    pub(super) fn get(&self, session_id: &str) -> Option<Arc<Live>> {
        locked(&self.held)
            .get(session_id)
            .map(|entry| Arc::clone(&entry.live))
    }

    /// The open session `session_id` whose own channel is subscribed to.
    pub(super) fn session(&self, session_id: &str) -> Option<Arc<Live>> {
        locked(&self.held)
            .get(session_id)
            .filter(|entry| entry.on_session_channel)
            .map(|entry| Arc::clone(&entry.live))
    }

    /// The open session whose chat is `channel`.
    pub(super) fn chat(&self, channel: &str) -> Option<Arc<Live>> {
        locked(&self.held)
            .values()
            .find(|entry| entry.live.chat == channel)
            .map(|entry| Arc::clone(&entry.live))
    }

    /// Those [`Self::session`] finds.
    pub(super) fn sessions(&self) -> Vec<Arc<Live>> {
        locked(&self.held)
            .values()
            .filter(|entry| entry.on_session_channel)
            .map(|entry| Arc::clone(&entry.live))
            .collect()
    }

    pub(super) fn all(&self) -> Vec<Arc<Live>> {
        locked(&self.held)
            .values()
            .map(|entry| Arc::clone(&entry.live))
            .collect()
    }

    /// The session channels and the chat channels subscribed to.
    pub(super) fn channels(&self) -> (Vec<String>, Vec<String>) {
        let held = locked(&self.held);
        let sessions = held
            .iter()
            .filter(|(_, entry)| entry.on_session_channel)
            .map(|(id, _)| id.clone())
            .collect();
        let chats = held.values().map(|entry| entry.live.chat.clone()).collect();
        (sessions, chats)
    }
}

impl Changing<'_> {
    pub(super) fn get(&self, session_id: &str) -> Option<Arc<Live>> {
        self.sessions.get(session_id)
    }

    pub(super) fn all(&self) -> Vec<Arc<Live>> {
        self.sessions.all()
    }

    /// Holds a session with its main chat, whose two channels are subscribed to.
    pub(super) fn insert_session(&self, live: &Arc<Live>) {
        self.insert(live, true);
    }

    /// Holds a chat followed as a session of its own, which has no channel but the chat's.
    pub(super) fn insert_followed(&self, live: &Arc<Live>) {
        self.insert(live, false);
    }

    fn insert(&self, live: &Arc<Live>, on_session_channel: bool) {
        let entry = Entry {
            live: Arc::clone(live),
            on_session_channel,
        };
        locked(&self.sessions.held).insert(live.session_id.clone(), entry);
    }
}
