//! Reading a stored conversation from its newest rows back, on a Hermes that pages it.

use serde_json::{Value, json};
use tokio::sync::{Mutex, broadcast};
use uniji_protocol::entry::{EntryId, TranscriptEntry};
use uniji_protocol::envelope::RpcError;

use super::{
    Gateway, GatewayError, History, Hub, Live, Origin, Read, Sink, Transcript, locked, prompts,
    refusal, relayed,
};
use crate::gateway::TRANSCRIPT;
use crate::translate;

const PAGE_ROWS: usize = 200;
/// The frames of a running turn that store no row.
const UNSTORED: &[&str] = &[
    "message.delta",
    "reasoning.delta",
    "thinking.delta",
    "session.info",
    "session.usage",
    "status.update",
];

/// Where the rows before those held are read from.
pub(super) struct Older {
    cursor: String,
    /// Rows already read whose turn opens on an older page.
    turn_tail: Vec<Value>,
}

/// A session resumed, and the rows it shows first.
pub(super) struct Newest {
    pub(super) resumed: Value,
    pub(super) rows: Vec<Value>,
    pub(super) older: Option<Older>,
}

#[derive(Debug, thiserror::Error)]
enum Unread {
    #[error("{0}")]
    Gateway(GatewayError),
    /// Hermes no longer reads on from the cursor.
    #[error("Hermes started the transcript again")]
    Restarted,
    #[error("Hermes answered a transcript page without its rows")]
    Shapeless,
}

pub(super) fn omitted(resumed: &Value) -> bool {
    resumed["messages_omitted"] == true
}

/// What a page answers as `earlier` when it starts at the first entry held.
pub(super) fn marker(entries: &[TranscriptEntry], older: Option<&Older>) -> Option<EntryId> {
    older.and(entries.first()).map(|entry| entry.id)
}

impl Hub {
    /// Resumes `id` with its newest turns alone where Hermes pages a transcript, else with every
    /// row the resume carries.
    pub(super) async fn resume_newest(
        &self,
        gateway: &Gateway,
        id: &str,
    ) -> Result<Newest, GatewayError> {
        if gateway.pages_transcripts().await {
            let mut params = self.resume_params(id);
            params["omit_messages"] = json!(true);
            let resumed = gateway.call("session.resume", params).await?;
            if omitted(&resumed) && relayed(&resumed) {
                match self.rows_before(gateway, id, None).await {
                    Ok((rows, older)) if !self.stored_since(&resumed) => {
                        return Ok(Newest {
                            resumed,
                            rows,
                            older,
                        });
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(session_id = %id, %error, "reading a whole history instead of its newest page");
                    }
                }
            }
        }
        let resumed = self.resume_stored(gateway, id).await?;
        self.forget_reflected(&resumed);
        Ok(Newest {
            rows: translate::resumed_rows(&resumed),
            resumed,
            older: None,
        })
    }

    /// Whether a row may have been stored between the resume and the page read after it: the
    /// page would hold it, and so would the frame waiting to be folded.
    fn stored_since(&self, resumed: &Value) -> bool {
        locked(&self.unplaced)
            .iter()
            .filter(|event| resumed["session_id"] == event.session_id.as_str())
            .any(|event| !reflected(event.seq, resumed) && !UNSTORED.contains(&event.kind.as_str()))
    }

    /// Drops the waiting frames a second resume's rows already hold.
    fn forget_reflected(&self, resumed: &Value) {
        locked(&self.unplaced).retain(|event| {
            resumed["session_id"] != event.session_id.as_str() || !reflected(event.seq, resumed)
        });
    }

    /// The rows of the next page back, from the first turn they open, or from the transcript's
    /// head.
    async fn rows_before(
        &self,
        gateway: &Gateway,
        id: &str,
        from: Option<&Older>,
    ) -> Result<(Vec<Value>, Option<Older>), Unread> {
        let mut rows = from.map_or_else(Vec::new, |older| older.turn_tail.clone());
        let mut cursor = from.map(|older| older.cursor.clone());
        loop {
            let mut params = self.scoped(
                id,
                json!({"session_id": id, "order": "latest", "limit": PAGE_ROWS, "inline_images": true}),
            );
            if let Some(cursor) = &cursor {
                params["cursor"] = json!(cursor);
            }
            let mut page = gateway
                .call(TRANSCRIPT, params)
                .await
                .map_err(Unread::Gateway)?;
            if cursor.is_some() && page["reset"] == true {
                return Err(Unread::Restarted);
            }
            let Value::Array(read) = page["rows"].take() else {
                return Err(Unread::Shapeless);
            };
            rows.splice(0..0, read.into_iter().filter_map(resumed_row));
            cursor = page["next_cursor"].as_str().map(ToString::to_string);
            let Some(next) = &cursor else {
                return Ok((rows, None));
            };
            if let Some(opening) = rows.iter().position(translate::opens_turn) {
                let older = Older {
                    cursor: next.clone(),
                    turn_tail: rows.drain(..opening).collect(),
                };
                return Ok((rows, Some(older)));
            }
        }
    }

    /// Reads older turns ahead of those held until `enough` of the entries, or the head.
    pub(super) async fn read_older(
        &self,
        id: &str,
        live: &Live,
        enough: impl Fn(&[TranscriptEntry]) -> bool,
    ) -> Result<(), RpcError> {
        let mut older = live.older.lock().await;
        while let Some(from) = older.as_ref() {
            if enough(live.transcript.lock().await.entries()) {
                break;
            }
            let gateway = self.gateway().await?;
            let (rows, next) = match self.rows_before(&gateway, id, Some(from)).await {
                Ok(read) => read,
                Err(Unread::Restarted) => {
                    drop(older);
                    return self.start_again(&gateway, id, live).await;
                }
                Err(Unread::Gateway(error)) => return Err(refusal(id, error)),
                Err(Unread::Shapeless) => {
                    return Err(RpcError::agent_failed(Unread::Shapeless.to_string(), None));
                }
            };
            self.put_ahead(id, live, rows).await;
            *older = next;
        }
        Ok(())
    }

    /// Hermes rotated the conversation past what its cursor reads: clients read it again.
    async fn start_again(&self, gateway: &Gateway, id: &str, live: &Live) -> Result<(), RpcError> {
        let read = self.rows_before(gateway, id, None).await;
        let (rows, next) = read.map_err(|error| RpcError::agent_failed(error.to_string(), None))?;
        let mut older = live.older.lock().await;
        let mut turn = live.turn.lock().await;
        {
            let mut transcript = live.transcript.lock().await;
            if transcript.running {
                return Err(RpcError::turn_running(id));
            }
            transcript.restart();
        }
        *turn = translate::Turn::default();
        locked(&live.prompt_rows).clear();
        let history = History {
            messages: &rows,
            ..History::EMPTY
        };
        self.fold_unheard(id, live, &mut turn, &history).await;
        *older = next;
        drop(turn);
        self.replaced(id);
        Ok(())
    }

    async fn put_ahead(&self, id: &str, live: &Live, rows: Vec<Value>) {
        let (older, prompt_rows) = self
            .folded(id, &rows, Transcript::read_from_the_end())
            .await;
        let mut transcript = live.transcript.lock().await;
        let (count, prompt_rows) = if let Ok(count) = transcript.prepend(older) {
            (count, prompt_rows)
        } else {
            let (older, prompt_rows) = self.folded(id, &rows, transcript.undated_before()).await;
            (transcript.prepend(older).unwrap_or_default(), prompt_rows)
        };
        locked(&live.prompt_rows).extend(prompt_rows);
        if let Some(read) = locked(&live.read).as_mut() {
            read.put_ahead(rows, count);
        }
    }

    /// `rows`, whole turns, folded into `transcript`, and the row of each prompt in it.
    async fn folded(
        &self,
        id: &str,
        rows: &[Value],
        transcript: Transcript,
    ) -> (Transcript, Vec<(String, u64)>) {
        let (unheard, _) = broadcast::channel(1);
        let transcript = Mutex::new(transcript);
        let sink = |origin| Sink {
            session_id: id,
            transcript: &transcript,
            events: &unheard,
            origin,
        };
        let mut turn = translate::Turn::default();
        let mut prompt_rows = Vec::new();
        for (recorded_at, item) in translate::history(rows, 0, &Value::Null, id, false) {
            let origin = Origin {
                seq: None,
                recorded_at,
            };
            let row = item.row();
            let entry = translate::apply(&sink(origin), &mut turn, item, false).await;
            if let (Some(entry), Some(row)) = (entry, row) {
                prompt_rows.push((uniji_server::fold::minted_message_id(entry), row));
            }
        }
        self.relink(&sink(Origin::default())).await;
        (transcript.into_inner(), prompt_rows)
    }

    /// The id the prompt a client names has in the transcript now, read back to where it stands.
    pub(super) async fn shown_prompt(
        &self,
        id: &str,
        live: &Live,
        message_id: &str,
    ) -> Result<String, RpcError> {
        let row = locked(&self.rows_let_go)
            .get(id)
            .and_then(|rows| rows.get(message_id).copied());
        let shown = |entries: &[TranscriptEntry]| {
            let prompts = prompts(entries);
            let named = |wanted: &str| prompts.iter().any(|prompt| prompt.message_id == wanted);
            if named(message_id) {
                return Some(message_id.to_string());
            }
            let row = row?;
            let rows = locked(&live.prompt_rows);
            let (now, _) = rows
                .iter()
                .find(|(now, held)| **held == row && named(now))?;
            Some(now.clone())
        };
        self.read_older(id, live, |entries| shown(entries).is_some())
            .await?;
        let shown = shown(live.transcript.lock().await.entries());
        Ok(shown.unwrap_or_else(|| message_id.to_string()))
    }
}

impl Read {
    fn put_ahead(&mut self, rows: Vec<Value>, entries: usize) {
        self.rows.splice(0..0, rows);
        self.entries += entries;
    }
}

fn reflected(seq: Option<u64>, resumed: &Value) -> bool {
    match (seq, resumed["last_sequence"].as_u64()) {
        (Some(seq), Some(last)) => seq <= last,
        _ => false,
    }
}

/// A page's row as a resume carries it; a resume shows no compaction handoff.
fn resumed_row(mut row: Value) -> Option<Value> {
    let kind = row.as_object_mut()?.remove("row_kind");
    kind.is_none_or(|kind| kind == "message").then_some(row)
}
