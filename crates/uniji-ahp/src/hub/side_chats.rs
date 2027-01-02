//! The chats a session holds beside its main one: which are followed, and what a side chat's tie to
//! its session means for its row.

use std::collections::HashMap;

use ahp_types::StateAction;
use ahp_types::actions::ChatIsArchivedChangedAction;
use ahp_types::commands::ChatSource;
use ahp_types::state::{ChatInteractivity, ChatOrigin, ChatSummary};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::{ForkHistory, SessionOrigin, SideChatRequest};
use uniji_protocol::time::now_ms;

use super::{Hub, locked};
use crate::live::Live;
use crate::workers::{Filing, Kind, Worker};
use crate::{fork, list};

impl Hub {
    /// A chat another client made on the open session `channel`, followed as the catalog read
    /// does; a session not open reads it with its catalog on open.
    pub(super) async fn chat_added(&self, channel: &str, summary: &ChatSummary) {
        let main = self.open.session(channel).map(|live| live.chat.clone());
        if let Some(main) = main {
            let fresh = self.adopted_chats(channel, &main, std::slice::from_ref(summary));
            self.open_chats(fresh).await;
        }
    }

    /// A chat gone from the session `channel`: its row is deleted, with the rows hanging under it.
    /// One that has since moved to another session stays.
    pub(super) async fn chat_removed(&self, channel: &str, chat: &str) {
        let followed = locked(&self.workers)
            .get(chat)
            .is_some_and(|worker| worker.kind == Kind::Chat);
        if followed && self.owning_session(chat) == channel {
            let children = self.reparent_children(chat);
            self.forget_session(chat).await;
            self.drop_worker(chat);
            for child in children {
                self.announce(&child);
            }
        }
    }

    /// Hangs the chats under `chat` from the parent of `chat`, which is going, and names them. The
    /// sub-agents it spawned go with it.
    pub(super) fn reparent_children(&self, chat: &str) -> Vec<String> {
        let mut workers = locked(&self.workers);
        let Some(parent) = workers.get(chat).map(|worker| worker.parent.clone()) else {
            return Vec::new();
        };
        let children = workers
            .iter_mut()
            .filter(|(_, worker)| worker.parent == chat && worker.kind == Kind::Chat);
        children
            .map(|(id, worker)| {
                worker.parent.clone_from(&parent);
                id.clone()
            })
            .collect()
    }

    /// Follows the chats `session_id`'s catalog now holds, and lets go of those it no longer does.
    pub(super) async fn recatalogued(&self, session_id: &str, main: &str, chats: &[ChatSummary]) {
        let gone: Vec<String> = locked(&self.workers)
            .iter()
            .filter(|(chat, worker)| {
                worker.kind == Kind::Chat && chats.iter().all(|kept| kept.resource != **chat)
            })
            .map(|(chat, _)| chat.clone())
            .collect();
        for chat in gone {
            self.chat_removed(session_id, &chat).await;
        }
        let fresh = self.adopted_chats(session_id, main, chats);
        self.open_chats(fresh).await;
    }

    /// The chats of `session_id`'s catalog beside its `main` one, not followed yet, now held as
    /// sessions under the session of the chat each came from. One followed under another session
    /// has moved here, and is announced under this one. A worker chat is left to the tool call
    /// that names it.
    pub(super) fn adopted_chats(
        &self,
        session_id: &str,
        main: &str,
        chats: &[ChatSummary],
    ) -> Vec<String> {
        let mut workers = locked(&self.workers);
        let at = now_ms();
        let (mut fresh, mut moved) = (Vec::new(), Vec::new());
        for chat in chats {
            let held = workers.get(&chat.resource).cloned();
            if chat.resource == main
                || matches!(chat.origin, Some(ChatOrigin::Tool { .. }))
                || chat.interactivity == Some(ChatInteractivity::Hidden)
                || held.as_ref().is_some_and(|held| {
                    held.kind == Kind::Subagent || owner(&workers, &chat.resource) == session_id
                })
            {
                continue;
            }
            let source = fork::made_from(chat.origin.as_ref())
                .map(|from| if from == main { session_id } else { from }.to_string());
            let from = source
                .clone()
                .filter(|from| {
                    chats.iter().any(|known| known.resource == *from) || workers.contains_key(from)
                })
                .unwrap_or_else(|| session_id.to_string());
            let mut origin = source.map(|from| fork::origin(chat.origin.as_ref(), from));
            if let Some(held) = held {
                if let (Some(origin), Some(was)) = (&mut origin, held.origin.clone()) {
                    origin.message_id = was.message_id;
                }
                let here = Worker {
                    parent: from,
                    origin,
                    ..held
                };
                workers.insert(chat.resource.clone(), here);
                moved.push(chat.resource.clone());
                continue;
            }
            workers.insert(
                chat.resource.clone(),
                Worker {
                    kind: Kind::Chat,
                    read_only: chat.interactivity == Some(ChatInteractivity::ReadOnly),
                    provider: chat.provider.clone(),
                    parent: from,
                    origin,
                    asked: fork::asked(chat.origin.as_ref()),
                    filing: Filing::new(chat.movable, chat.status, &chat.modified_at),
                    title: chat.title.clone(),
                    created_at: at,
                    published: None,
                },
            );
            fresh.push(chat.resource.clone());
        }
        let depth = |chat: &String| {
            let (mut depth, mut at) = (0, chat.clone());
            while let Some(worker) = workers.get(&at) {
                at.clone_from(&worker.parent);
                depth += 1;
            }
            depth
        };
        fresh.sort_by_key(depth);
        drop(workers);
        for chat in moved {
            self.announce(&chat);
        }
        fresh
    }

    pub(super) fn is_side_chat(&self, session_id: &str) -> bool {
        locked(&self.workers)
            .get(session_id)
            .is_some_and(|worker| worker.side_chat().is_some())
    }

    /// Archives the side chat `chat` alone, or X
    ///
    /// # Errors
    ///
    /// When the host rejects a change or does not confirm it.
    pub(super) async fn set_side_chat_archived(
        &self,
        chat: &str,
        is_archived: bool,
    ) -> Result<(), RpcError> {
        self.live(chat).await?;
        if is_archived {
            return self.file_chat(chat, true).await;
        }
        let mut at = chat.to_string();
        while self.is_side_chat(&at) {
            self.file_chat(&at, false).await?;
            let parent = locked(&self.workers)
                .get(&at)
                .map(|worker| worker.parent.clone());
            let Some(parent) = parent else { break };
            at = parent;
        }
        let filed_with = self.list.lock().get(&at).is_some_and(list::is_archived);
        if filed_with {
            Box::pin(self.set_archived(&at, false)).await?;
        }
        Ok(())
    }

    /// Sets the archived flag of the side chat `chat` alone, unless it reads so already.
    async fn file_chat(&self, chat: &str, is_archived: bool) -> Result<(), RpcError> {
        let filed = locked(&self.workers)
            .get(chat)
            .is_some_and(|worker| worker.filing.is_archived());
        if filed == is_archived {
            return Ok(());
        }
        let action =
            StateAction::ChatIsArchivedChanged(ChatIsArchivedChangedAction { is_archived });
        self.dispatch_confirmed(chat.to_string(), action).await
    }

    /// Announces the side chats under `session_id`, a session or a side chat, which are archived
    /// with it.
    pub(super) fn announce_side_chats(&self, session_id: &str) {
        let under: Vec<String> = {
            let workers = locked(&self.workers);
            let is_under = |chat: &str| {
                let mut at = chat;
                while let Some(worker) = workers.get(at) {
                    at = &worker.parent;
                    if at == session_id {
                        return true;
                    }
                }
                false
            };
            workers
                .iter()
                .filter(|(chat, worker)| worker.side_chat().is_some() && is_under(chat))
                .map(|(chat, _)| chat.clone())
                .collect()
        };
        for chat in under {
            self.announce(&chat);
        }
    }

    /// The side chats tied to the session `parent`, each its own chat's URI.
    pub(super) fn side_chats_under(&self, parent: &str) -> Vec<String> {
        locked(&self.workers)
            .iter()
            .filter(|(_, worker)| worker.parent == parent && worker.side_chat().is_some())
            .map(|(chat, _)| chat.clone())
            .collect()
    }

    /// Names the message in the origin of each side chat asked about `live`'s chat, and in
    /// `live`'s own when it is one, detached or not. A chat folded again gives its messages other ids.
    pub(super) async fn name_messages_asked(&self, live: &Live) {
        let asking: Vec<(String, fork::Asked)> = locked(&self.workers)
            .iter()
            .filter_map(|(id, worker)| Some((id.clone(), worker.asked.clone()?)))
            .filter(|(id, asked)| asked.chat == live.chat || *id == live.session_id)
            .chain(
                locked(&self.detached)
                    .iter()
                    .filter_map(|(id, kept)| Some((id.clone(), kept.asked.clone()?)))
                    .filter(|(id, asked)| asked.chat == live.chat || *id == live.session_id),
            )
            .collect();
        for (id, asked) in asking {
            let Some(source) = self.open.chat(&asked.chat) else {
                continue;
            };
            let message_id = source.message_asked(&asked).await;
            let rename = |origin: Option<&mut SessionOrigin>| {
                origin
                    .filter(|origin| origin.message_id != message_id)
                    .map(|origin| origin.message_id.clone_from(&message_id))
                    .is_some()
            };
            let tied = locked(&self.workers)
                .get_mut(&id)
                .is_some_and(|worker| rename(worker.origin.as_mut()));
            let detached = locked(&self.detached)
                .get_mut(&id)
                .is_some_and(|kept| rename(kept.origin.as_deref_mut()));
            if tied || detached {
                self.announce(&id);
            }
        }
    }
}

/// The session `session_id` is, or hangs under.
pub(super) fn owner(workers: &HashMap<String, Worker>, session_id: &str) -> String {
    let mut owner = session_id.to_string();
    while let Some(worker) = workers.get(&owner) {
        owner.clone_from(&worker.parent);
    }
    owner
}

/// The source a fork of `live` is made from: about the message a side chat asks of, or cut before
/// `message_id` with `history`.
pub(super) async fn cut_from(
    live: &Live,
    side_chat: Option<SideChatRequest>,
    message_id: Option<&str>,
    history: &ForkHistory,
) -> Result<ChatSource, RpcError> {
    if let Some(about) = side_chat {
        let asked = live.asked_about(about.message_id.as_deref()).await?;
        return Ok(fork::side_chat(asked, about.selection));
    }
    let as_context = *history == ForkHistory::Context;
    let turn_id = live.fork_point(message_id, as_context).await?;
    if !as_context {
        return Ok(fork::verbatim(&live.chat, turn_id));
    }
    let asked = fork::Asked {
        chat: live.chat.clone(),
        turn_id,
        part: None,
    };
    Ok(fork::side_chat(asked, None))
}
