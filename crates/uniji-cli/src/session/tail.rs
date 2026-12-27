//! `uniji session tail`: the session's last agent reply, or its last turns.

use std::num::NonZeroU32;
use std::path::Path;

use anyhow::{Context, Result};
use tokio::io::{AsyncWrite, AsyncWriteExt as _};

use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    OpenSessionRequest, OpenSessionResponse, PageRequest, PageResponse, SessionState,
};

use super::turns::{Turns, start_of};
use super::{call, connect, write};
use crate::document;

const PAGE: u32 = 200;

/// The entries of the last turn holding an agent message, when `transcript`
/// holds that whole turn.
fn last_reply(transcript: &[TranscriptEntry], whole: bool) -> Option<&[TranscriptEntry]> {
    let turn = transcript
        .iter()
        .rev()
        .find(|entry| matches!(entry.body, EntryBody::AgentMessage(_)))?
        .turn;
    let start = transcript.iter().position(|entry| entry.turn == turn)?;
    if start == 0 && !whole {
        return None;
    }
    let end = transcript
        .iter()
        .rposition(|entry| entry.turn == turn)
        .map_or(transcript.len(), |last| last + 1);
    Some(&transcript[start..end])
}

fn reply_text(turn: &[TranscriptEntry]) -> String {
    turn.iter()
        .filter(|entry| matches!(entry.body, EntryBody::AgentMessage(_)))
        .filter_map(|entry| entry.body.text())
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// What standard error says beside a reply printed while a turn runs.
fn running_note(printed_is_running: bool) -> &'static str {
    if printed_is_running {
        "the turn is still running; this is its reply so far"
    } else {
        "a turn is running with no reply yet; this is the previous turn's reply"
    }
}

/// What a session's transcript holds from its end, back to where a search stopped.
struct Read {
    transcript: Vec<TranscriptEntry>,
    state: SessionState,
    /// Whether the session holds entries before `transcript`.
    earlier: bool,
}

/// Reads the transcript from its end, a page at a time, until `found` answers for what is
/// held; its second argument says that is all there is.
async fn read_back<T>(
    socket: &Path,
    id: &str,
    found: impl Fn(&[TranscriptEntry], bool) -> Option<T>,
) -> Result<(Read, Option<T>)> {
    let mut connection = connect(socket).await?;
    let opened = OpenSessionRequest {
        session_id: id.to_string(),
        limit: Some(PAGE),
    };
    let opened: OpenSessionResponse = serde_json::from_value(
        call(&mut connection, "tail", ClientRequest::OpenSession(opened)).await?,
    )
    .context("reading the session's transcript")?;
    let mut transcript = opened.transcript;
    let mut earlier = opened.earlier;
    let answer = loop {
        let answer = found(&transcript, earlier.is_none());
        if answer.is_some() {
            break answer;
        }
        let Some(before) = earlier.take() else {
            break None;
        };
        let page = PageRequest {
            session_id: id.to_string(),
            before,
            limit: PAGE,
        };
        let page: PageResponse =
            serde_json::from_value(call(&mut connection, "tail", ClientRequest::Page(page)).await?)
                .context("reading the session's transcript")?;
        earlier = page.earlier;
        transcript.splice(0..0, page.transcript);
    };
    let read = Read {
        transcript,
        state: opened.state,
        earlier: earlier.is_some(),
    };
    Ok((read, answer))
}

/// The session's last `count` turns, or every turn when it holds fewer.
///
/// # Errors
///
/// When no daemon runs, the session is not listed, or it holds no turn.
pub(crate) async fn last_turns(socket: &Path, id: &str, count: NonZeroU32) -> Result<Turns> {
    let (mut read, start) = read_back(socket, id, |transcript, whole| {
        start_of(transcript, count.get(), whole)
    })
    .await?;
    if read.transcript.is_empty() {
        anyhow::bail!("session {id} holds no turn yet");
    }
    let start = start.unwrap_or_default();
    let turns = read.transcript.split_off(start);
    Ok(Turns::new(turns, &read.state, read.earlier || start > 0))
}

/// Prints the agent's last reply, or with `turns` the session's last turns: each prompt and
/// reply, and a line per tool call. With `json`, `{"sessionId", "running", "transcript"}`
/// holding those turns' entries as the wire has them, `running` saying whether the last of
/// them is still in flight. A reply printed alone while a turn runs has `err` say whose it is.
///
/// # Errors
///
/// When no daemon runs, the session is not listed, or it holds no agent reply, or no turn.
pub async fn tail(
    socket: &Path,
    id: &str,
    turns: Option<NonZeroU32>,
    json: bool,
    out: &mut (impl AsyncWrite + Unpin),
    err: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    let Some(count) = turns else {
        return tail_reply(socket, id, json, out, err).await;
    };
    let turns = last_turns(socket, id, count).await?;
    let text = if json {
        document::render(&document::Tail {
            session_id: id,
            running: turns.running,
            transcript: &turns.entries,
        })?
    } else {
        format!("{}\n", turns.text())
    };
    write(out, &text).await
}

async fn tail_reply(
    socket: &Path,
    id: &str,
    json: bool,
    out: &mut (impl AsyncWrite + Unpin),
    err: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    let (read, turn) = read_back(socket, id, |transcript, whole| {
        last_reply(transcript, whole).map(<[TranscriptEntry]>::to_vec)
    })
    .await?;
    let turn = turn.with_context(|| format!("session {id} holds no agent reply yet"))?;
    let newest = read.transcript.last().map(|entry| entry.turn);
    let printed_is_running =
        read.state.has_turn() && turn.first().map(|entry| entry.turn) == newest;
    let text = if json {
        document::render(&document::Tail {
            session_id: id,
            running: printed_is_running,
            transcript: &turn,
        })?
    } else {
        if read.state.has_turn() {
            let note = format!("{}\n", running_note(printed_is_running));
            err.write_all(note.as_bytes()).await?;
            err.flush().await?;
        }
        format!("{}\n", reply_text(&turn).trim_end())
    };
    write(out, &text).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniji_protocol::entry::v2;

    fn entry(id: u64, turn: u64, body: EntryBody) -> TranscriptEntry {
        TranscriptEntry {
            id,
            turn,
            recorded_at: 0,
            updated_at: 0,
            body,
        }
    }

    fn agent(id: u64, turn: u64, text: &str) -> TranscriptEntry {
        let message = v2::AgentMessage::new(format!("m{id}"))
            .content(vec![v2::ContentBlock::from(text.to_string())]);
        entry(id, turn, EntryBody::AgentMessage(message))
    }

    fn user(id: u64, turn: u64, text: &str) -> TranscriptEntry {
        let message = v2::UserMessage::new(format!("m{id}"))
            .content(vec![v2::ContentBlock::from(text.to_string())]);
        entry(id, turn, EntryBody::UserMessage(message))
    }

    #[test]
    fn the_last_turn_with_a_reply_is_the_one_printed() {
        let transcript = [
            user(1, 1, "first"),
            agent(2, 1, "old reply"),
            user(3, 2, "second"),
            agent(4, 2, "Reading."),
            agent(5, 2, "Done."),
            user(6, 3, "third, still running"),
        ];
        let turn = last_reply(&transcript, true).expect("a reply");
        assert_eq!(turn.len(), 3);
        assert_eq!(reply_text(turn), "Reading.\n\nDone.");
    }

    #[test]
    fn a_turn_cut_by_the_page_is_read_further_back() {
        let transcript = [agent(4, 2, "tail of a turn")];
        assert_eq!(last_reply(&transcript, false), None);
        assert!(last_reply(&transcript, true).is_some());
        assert_eq!(last_reply(&[user(1, 1, "only a prompt")], true), None);
    }
}
