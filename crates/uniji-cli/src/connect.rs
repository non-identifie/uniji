//! `uniji connect`: this instance's daemon socket on stdin and stdout, for a
//! client on another machine that reaches it as `ssh <host> uniji connect`.
//!
//! The socket already carries one JSON-RPC message per line, so this is a
//! splice. It sends nothing of its own, since the daemon must see the far
//! client's `initialize`.

use std::io::Read;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, ready};

use anyhow::Result;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, DuplexStream, ReadBuf};

use crate::exit::{ExitKind, Failure};

const STDIN_CHUNK: usize = 8 * 1024;

/// Standard input, read on a thread of its own rather than tokio's blocking pool:
/// runtime shutdown waits on that pool, so a relay whose daemon left first would
/// outlive it while `ssh` holds stdin open, and the far client would never see EOF.
#[must_use]
pub fn detached_stdin() -> DetachedInput {
    detached(std::io::stdin())
}

/// What [`detached_stdin`] reads: the source's bytes, then its end, or the error
/// that stopped it, so a failed read is not taken for the end of the input.
#[derive(Debug)]
pub struct DetachedInput {
    pipe: DuplexStream,
    failure: Arc<Mutex<Option<std::io::Error>>>,
}

/// `source`, read on a thread of its own, as [`detached_stdin`] reads standard input.
#[must_use]
pub fn detached(mut source: impl Read + Send + 'static) -> DetachedInput {
    let (pipe, mut writer) = tokio::io::duplex(STDIN_CHUNK);
    let failure = Arc::new(Mutex::new(None));
    let failed = Arc::clone(&failure);
    let runtime = tokio::runtime::Handle::current();
    std::thread::spawn(move || {
        let mut chunk = vec![0; STDIN_CHUNK];
        loop {
            let read = match source.read(&mut chunk) {
                Ok(0) => break,
                Ok(read) => read,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    *failed.lock().unwrap_or_else(PoisonError::into_inner) = Some(error);
                    break;
                }
            };
            if runtime.block_on(writer.write_all(&chunk[..read])).is_err() {
                break;
            }
        }
    });
    DetachedInput { pipe, failure }
}

impl AsyncRead for DetachedInput {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        ready!(Pin::new(&mut this.pipe).poll_read(cx, buf))?;
        let ended = buf.filled().len() == before && buf.remaining() > 0;
        if ended
            && let Some(error) = this
                .failure
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
        {
            return Poll::Ready(Err(error));
        }
        Poll::Ready(Ok(()))
    }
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

#[cfg(test)]
mod tests {
    use tokio::io::AsyncReadExt as _;

    use super::*;

    struct FailsAfter(Option<&'static [u8]>);

    impl Read for FailsAfter {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            match self.0.take() {
                Some(bytes) => {
                    buf[..bytes.len()].copy_from_slice(bytes);
                    Ok(bytes.len())
                }
                None => Err(std::io::Error::other("the terminal went away")),
            }
        }
    }

    #[tokio::test]
    async fn a_failed_read_reaches_the_reader_after_what_was_read() {
        let mut input = detached(FailsAfter(Some(b"{}\n")));
        let mut read = Vec::new();
        let error = input.read_to_end(&mut read).await.expect_err("not an end");
        assert_eq!(read, b"{}\n");
        assert_eq!(error.to_string(), "the terminal went away");
    }

    #[tokio::test]
    async fn an_ended_source_reads_to_its_end() {
        let mut input = detached(&b"{}\n"[..]);
        let mut read = Vec::new();
        input.read_to_end(&mut read).await.expect("ends");
        assert_eq!(read, b"{}\n");
    }
}
