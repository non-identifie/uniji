//! A background shell's output, paged from `GET /api/shell/{id}/output` into a terminal on the
//! call that started it, and the call's state while the shell runs and once it ends.
//! The `OpenCode` backend page § Background jobs

use serde_json::Value;
use uniji_protocol::entry::v2;
use uniji_server::fold::{
    TurnState, amend_held_call, append_terminal_output, cancellable, fold_terminal_update,
    holds_terminal, open_call_terminal, show_terminal,
};
use uniji_server::transcript::Sink;

use crate::client::{Client, Error};
use crate::hub::encode;

const MAX_FOLLOWED: u64 = 1 << 20;

const PAGE: u64 = 64 * 1024;

pub(crate) const TAIL_READS: u8 = 3;

/// A shell this hub follows, by the call that started it.
#[derive(Debug, Clone)]
pub(crate) struct Followed {
    pub shell_id: String,
    pub cursor: u64,
    pub stop_asked: bool,
    /// Reads of the rest of an ended shell's output that failed, retried on the next polls.
    pub failed_tail_reads: u8,
}

/// How a read of a shell's output stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Tail {
    Drained,
    Failed,
    Gone,
}

pub(crate) fn running_shells(jobs: &[Value]) -> impl Iterator<Item = &str> {
    jobs.iter()
        .filter(|job| job["kind"] == "shell" && job["status"] == "running")
        .filter_map(|job| job["shellID"].as_str())
}

/// A shell route finds its shell in the session's location, not the server's.
pub(crate) fn location(directory: Option<&str>) -> String {
    directory.map_or_else(String::new, |directory| {
        format!("location%5Bdirectory%5D={}", encode(directory))
    })
}

/// Shows the running shell on its call and appends the output it gained since `resumed`,
/// returning the cursor reached. With nothing to resume, or no terminal held any more, the
/// terminal is emptied and read from the top, so a refold never shows output twice.
pub(crate) async fn follow(
    sink: &Sink<'_, ()>,
    client: &Client,
    directory: Option<&str>,
    call_id: &str,
    shell_id: &str,
    resumed: Option<u64>,
) -> u64 {
    let held = holds_terminal(sink, call_id).await;
    let cursor = match resumed {
        Some(cursor) if held => cursor,
        _ if held => {
            let emptied =
                v2::TerminalUpdate::new(call_id).output(v2::TerminalOutput::new(String::new()));
            fold_terminal_update(sink, &mut TurnState::default(), emptied).await;
            0
        }
        _ => {
            open_call_terminal(sink, call_id).await;
            0
        }
    };
    let stoppable = v2::TerminalUpdate::new(call_id).capabilities(
        v2::TerminalCapabilities::new().cancel(v2::TerminalCancelCapabilities::new()),
    );
    fold_terminal_update(sink, &mut TurnState::default(), stoppable).await;
    amend_held_call(sink, call_id, |call| {
        cancellable(
            show_terminal(call.status(v2::ToolCallStatus::InProgress), call_id),
            true,
        )
    })
    .await;
    read_output(sink, client, directory, call_id, shell_id, cursor)
        .await
        .0
}

/// Reads what an ended shell's output still holds.
pub(crate) async fn read_rest(
    sink: &Sink<'_, ()>,
    client: &Client,
    directory: Option<&str>,
    call_id: &str,
    followed: &Followed,
) -> (u64, Tail) {
    if !holds_terminal(sink, call_id).await {
        return (followed.cursor, Tail::Gone);
    }
    read_output(
        sink,
        client,
        directory,
        call_id,
        &followed.shell_id,
        followed.cursor,
    )
    .await
}

/// Exits the terminal with no code and ends the call `cancelled` when this hub stopped it,
/// `completed` otherwise, returning that status.
pub(crate) async fn finish(
    sink: &Sink<'_, ()>,
    call_id: &str,
    followed: &Followed,
) -> v2::ToolCallStatus {
    if holds_terminal(sink, call_id).await {
        fold_terminal_update(
            sink,
            &mut TurnState::default(),
            v2::TerminalUpdate::new(call_id)
                .exit_status(v2::TerminalExitStatus::new())
                .capabilities(None),
        )
        .await;
    }
    let status = if followed.stop_asked {
        v2::ToolCallStatus::Cancelled
    } else {
        v2::ToolCallStatus::Completed
    };
    restore(sink, call_id, status.clone()).await;
    status
}

/// Puts an ended shell's call back as it finished: a history read folds the stored part over it,
/// dropping the terminal from its content and reading `completed`.
pub(crate) async fn restore(sink: &Sink<'_, ()>, call_id: &str, status: v2::ToolCallStatus) {
    if holds_terminal(sink, call_id).await {
        amend_held_call(sink, call_id, |call| {
            cancellable(show_terminal(call.status(status), call_id), false)
        })
        .await;
    }
}

/// Follows the answer's byte cursor until it reaches the output's size. A page that fails ends
/// the read where it stood, for the next poll to resume.
async fn read_output(
    sink: &Sink<'_, ()>,
    client: &Client,
    directory: Option<&str>,
    call_id: &str,
    shell_id: &str,
    mut cursor: u64,
) -> (u64, Tail) {
    let mut turn = TurnState::default();
    while cursor < MAX_FOLLOWED {
        let page = match read_page(client, directory, shell_id, cursor).await {
            Ok(page) => page,
            Err(Error::Unexpected { status: 404, .. }) => return (cursor, Tail::Gone),
            Err(error) => {
                tracing::debug!(session_id = sink.session_id, shell_id, %error, "could not read a background shell's output");
                return (cursor, Tail::Failed);
            }
        };
        let data = page["data"]["output"].as_str().unwrap_or_default();
        let (Some(next), Some(size)) = (
            page["data"]["cursor"].as_u64(),
            page["data"]["size"].as_u64(),
        ) else {
            return (cursor, Tail::Failed);
        };
        if !data.is_empty() {
            let chunk = data_encoding::BASE64.encode(data.as_bytes());
            append_terminal_output(
                sink,
                &mut turn,
                v2::TerminalOutputChunk::new(call_id, chunk),
            )
            .await;
        }
        if next <= cursor {
            break;
        }
        cursor = next;
        if cursor >= size {
            break;
        }
    }
    (cursor, Tail::Drained)
}

async fn read_page(
    client: &Client,
    directory: Option<&str>,
    shell_id: &str,
    cursor: u64,
) -> Result<Value, Error> {
    let limit = PAGE.min(MAX_FOLLOWED - cursor);
    let location = location(directory);
    let located = if location.is_empty() {
        String::new()
    } else {
        format!("&{location}")
    };
    client
        .get(&format!(
            "/api/shell/{}/output?cursor={cursor}&limit={limit}{located}",
            encode(shell_id)
        ))
        .await
}
