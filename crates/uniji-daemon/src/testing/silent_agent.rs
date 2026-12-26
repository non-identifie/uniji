//! An agent that never finishes starting.

use tokio::io::{AsyncBufReadExt as _, BufReader, DuplexStream};

use super::Gate;

/// Answers nothing it reads from `input`, opening `asked` once that is `initialize`.
pub(super) async fn run(input: DuplexStream, asked: Gate) {
    let mut lines = BufReader::new(input).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        if line.contains(r#""method":"initialize""#) {
            asked.open();
        }
    }
}
