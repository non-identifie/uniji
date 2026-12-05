//! `uniji connect`: this instance's daemon socket on stdin and stdout, for a
//! client on another machine that reaches it as `ssh <host> uniji connect`.
//!
//! The socket already carries one JSON-RPC message per line, so this is a
//! splice. It sends nothing of its own, since the daemon must see the far
//! client's `initialize`.

use std::io::Read as _;

use anyhow::Result;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, DuplexStream};

use crate::exit::{ExitKind, Failure};

const STDIN_CHUNK: usize = 8 * 1024;

/// Standard input, read on a thread of its own rather than tokio's blocking pool:
/// runtime shutdown waits on that pool, so a relay whose daemon left first would
/// outlive it while `ssh` holds stdin open, and the far client would never see EOF.
#[must_use]
pub fn detached_stdin() -> DuplexStream {
    let (reader, mut writer) = tokio::io::duplex(STDIN_CHUNK);
    let runtime = tokio::runtime::Handle::current();
    std::thread::spawn(move || {
        let mut stdin = std::io::stdin().lock();
        let mut chunk = vec![0; STDIN_CHUNK];
        loop {
            let read = match stdin.read(&mut chunk) {
                Ok(0) => break,
                Ok(read) => read,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            };
            if runtime.block_on(writer.write_all(&chunk[..read])).is_err() {
                break;
            }
        }
    });
    reader
}

/// Splices `input` to the daemon and the daemon to `output` until either
/// side closes. Never starts a daemon: one started inside an SSH login is
/// unsupervised and may die with it.
///
/// # Errors
///
/// When nothing listens and no supervisor job runs the daemon, naming
/// `uniji-service install`; when a supervised daemon does not come up; when a
/// side fails mid-copy.
pub async fn splice(
    instance: &uniji_config::Instance,
    mut input: impl AsyncRead + Unpin,
    mut output: impl AsyncWrite + Unpin,
) -> Result<()> {
    let Some(stream) = uniji_client::daemon::reach_socket(instance).await? else {
        return Err(Failure::error(
            ExitKind::NoDaemon,
            format!(
                "no Uniji daemon is running at {}, and `uniji connect` starts none: \
                 run `uniji-service install` on this host so a supervisor keeps one up",
                instance.socket().display()
            ),
        ));
    };
    let (mut from_daemon, mut to_daemon) = stream.into_split();
    let sent = async {
        tokio::io::copy(&mut input, &mut to_daemon).await?;
        to_daemon.shutdown().await
    };
    let received = async {
        tokio::io::copy(&mut from_daemon, &mut output).await?;
        output.flush().await
    };
    tokio::select! {
        done = sent => done?,
        done = received => done?,
    }
    Ok(())
}
