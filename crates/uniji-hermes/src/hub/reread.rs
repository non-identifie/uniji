//! Reading an open bot's chat again once its row moved.

use std::sync::Arc;

use serde_json::Value;

use super::{Gateway, History, Hub, Newest, Rereading, locked, newest_user_row};
use crate::translate;

impl Hub {
    /// A delivery names no turn and a compression changes rows, so an open bot's chat is read
    /// whole again delivery. A turn this client runs is folded
    /// live, and the row moves again when it ends; so does a turn the resume reports running or
    /// waiting on a request. Only rows extending the last read are folded as heard; a whole
    /// re-read is folded unheard, since the client reads it whole on `transcript_replaced`.
    /// Whether the chat is now what Hermes holds; `false` leaves it for the next change to retry.
    pub(super) async fn reread_bot(&self, gateway: &Gateway, id: &str) -> bool {
        let rereading = {
            let opening = self.opening(id);
            let _opening = opening.lock().await;
            self.sessions
                .lock()
                .await
                .get(id)
                .cloned()
                .map(Rereading::new)
        };
        let Some(rereading) = rereading else {
            self.replaced(id);
            return true;
        };
        let live = Arc::clone(&rereading.0);
        let mut unread = live.older.lock().await;
        let before = {
            let transcript = live.transcript.lock().await;
            if transcript.running {
                return false;
            }
            transcript.entries().len()
        };
        let Ok(Newest {
            resumed,
            rows: messages,
            older,
        }) = self.resume_newest(gateway, id).await
        else {
            return false;
        };
        live.subscribed(&resumed);
        let waiting = resumed["open_requests"]
            .as_array()
            .is_some_and(|requests| !requests.is_empty());
        if resumed["running"] == true || waiting {
            return false;
        }
        let todo_state = &resumed["todo_state"];
        let ahead = locked(&live.read)
            .as_ref()
            .filter(|_| older.is_some())
            .map_or_else(Vec::new, |read| read.ahead_of(&messages));
        let read_on = !ahead.is_empty();
        let messages = [ahead, messages].concat();
        let history = History {
            messages: &messages,
            todo_state,
            running: false,
            info: &Value::Null,
        };
        let mut turn = live.turn.lock().await;
        let unshown = {
            let mut transcript = live.transcript.lock().await;
            if transcript.running || transcript.entries().len() != before {
                return false;
            }
            let unshown = locked(&live.read).as_ref().and_then(|read| {
                read.unshown(
                    &transcript,
                    &locked(&live.prompt_rows),
                    &messages,
                    todo_state,
                )
            });
            if unshown.is_none() {
                transcript.restart();
                if !read_on {
                    *unread = older;
                }
            }
            unshown.map(<[Value]>::len)
        };
        *locked(&live.last_user_row) = newest_user_row(&messages);
        if let Some(unshown) = unshown {
            let from = messages.len() - unshown;
            self.fold_stored(id, &live, &mut turn, &history, from, &self.events)
                .await;
        } else {
            *turn = translate::Turn::default();
            locked(&live.prompt_rows).clear();
            self.fold_unheard(id, &live, &mut turn, &history).await;
        }
        drop(turn);
        if unshown.is_none() {
            self.replaced(id);
        }
        true
    }
}
