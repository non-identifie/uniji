//! A background shell's output, read from the file claude-agent-acp names in
//! its AIR task updates, into a terminal on the call that started the shell.
//!
//! The adapter streams that file itself only to a client that is not AIR, so
//! the daemon reads it on the adapter's host instead. Goes with
//! [`crate::air_tasks`] when the daemon speaks ACP v2 to its adapters.
//! Specified in the ACP backend page, § Background shell output.

use std::io::SeekFrom;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::watch;
use uniji_protocol::entry::v2;
use uniji_server::fold::{
    TurnState, append_terminal_output, fold_terminal_update, open_call_terminal,
};
use uniji_server::sink::TranscriptSink;

use crate::acp::DaemonSink;
use crate::air_tasks::Follow;
use crate::session_file::Transcript;
use crate::state::SharedState;

const POLL: Duration = Duration::from_millis(250);

/// Past this the terminal stops growing; the file itself stays whole for the agent.
const MAX_FOLLOWED: u64 = 1 << 20;

const CHUNK: usize = 64 * 1024;

pub(crate) fn spawn_tail(
    state: Arc<SharedState>,
    session_id: String,
    transcript: Arc<Transcript>,
    follow: Follow,
    ended: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        tail(&state, &session_id, &transcript, &follow, ended).await;
    });
}

/// Opens the terminal and shows it on its call. Run from the session's update
/// loop, before [`spawn_tail`], so the call is never amended concurrently.
pub(crate) async fn open<S: TranscriptSink>(sink: &S, follow: &Follow) {
    open_call_terminal(sink, follow.tool_call_id.as_str()).await;
}

/// Reads until the task ends, then the rest, then exits the terminal with no
/// code: Claude Code reports none for a background command.
pub(crate) async fn tail(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
    follow: &Follow,
    mut ended: watch::Receiver<bool>,
) {
    let sink = DaemonSink {
        session_id,
        transcript,
        state,
    };
    let terminal_id = follow.tool_call_id.as_str();
    let mut turn = TurnState::default();

    let mut offset = follow.from;
    loop {
        // Sampled before the read, so bytes written just before the end are still read.
        let ended_before_read = *ended.borrow_and_update();
        offset = read_new(&sink, &mut turn, follow, offset).await;
        if ended_before_read {
            break;
        }
        let forgotten = tokio::select! {
            changed = ended.changed() => changed.is_err(),
            () = tokio::time::sleep(POLL) => false,
        };
        if forgotten {
            read_new(&sink, &mut turn, follow, offset).await;
            break;
        }
    }
    fold_terminal_update(
        &sink,
        &mut turn,
        v2::TerminalUpdate::new(terminal_id).exit_status(v2::TerminalExitStatus::new()),
    )
    .await;
}

/// Appends what the file gained since `offset`, and returns the new offset. A
/// file not written yet reads as empty.
async fn read_new(
    sink: &DaemonSink<'_>,
    turn: &mut TurnState,
    follow: &Follow,
    mut offset: u64,
) -> u64 {
    let Ok(mut file) = tokio::fs::File::open(&follow.output_file).await else {
        return offset;
    };
    if file.seek(SeekFrom::Start(offset)).await.is_err() {
        return offset;
    }
    let mut buffer = vec![0; CHUNK];
    while offset < MAX_FOLLOWED {
        let room = usize::try_from(MAX_FOLLOWED - offset)
            .unwrap_or(CHUNK)
            .min(CHUNK);
        let read = match file.read(&mut buffer[..room]).await {
            Ok(0) | Err(_) => break,
            Ok(read) => read,
        };
        offset += read as u64;
        let data = data_encoding::BASE64.encode(&buffer[..read]);
        append_terminal_output(
            sink,
            turn,
            v2::TerminalOutputChunk::new(follow.tool_call_id.as_str(), data),
        )
        .await;
    }
    offset
}
