//! Accept loops that outlive a failed `accept`.

use std::future::Future;
use std::io;
use std::time::Duration;

use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;

/// Descriptor exhaustion persists until a connection closes, so an immediate
/// retry would spin and flood the log.
const BACKOFF: Duration = Duration::from_secs(1);

/// A listener [`accept_surviving`] can wait on.
pub trait Acceptor {
    /// The connection an accept yields.
    type Stream;
    /// The address of the peer it came from.
    type Peer;

    /// Waits for the next connection.
    fn accept(&self) -> impl Future<Output = io::Result<(Self::Stream, Self::Peer)>> + Send;
}

impl Acceptor for TcpListener {
    type Stream = tokio::net::TcpStream;
    type Peer = std::net::SocketAddr;

    fn accept(&self) -> impl Future<Output = io::Result<(Self::Stream, Self::Peer)>> + Send {
        TcpListener::accept(self)
    }
}

#[cfg(unix)]
impl Acceptor for UnixListener {
    type Stream = tokio::net::UnixStream;
    type Peer = tokio::net::unix::SocketAddr;

    fn accept(&self) -> impl Future<Output = io::Result<(Self::Stream, Self::Peer)>> + Send {
        UnixListener::accept(self)
    }
}

/// Waits for the next connection. A failed `accept` is logged and retried, never
/// returned: ending the loop would end the daemon, so one peer could take
/// every listener down with it.
pub async fn accept_surviving<A: Acceptor>(listener: &A) -> (A::Stream, A::Peer) {
    loop {
        match listener.accept().await {
            Ok(accepted) => return accepted,
            Err(error) if is_peer_fault(&error) => {
                tracing::debug!(%error, "a peer left before it was accepted");
            }
            Err(error) => {
                tracing::warn!(%error, "accepting a connection failed; retrying");
                tokio::time::sleep(BACKOFF).await;
            }
        }
    }
}

/// An error about the peer that was queued, not about the listener.
fn is_peer_fault(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionRefused
    )
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    struct Scripted {
        failures: Vec<io::ErrorKind>,
        calls: AtomicUsize,
    }

    impl Acceptor for Scripted {
        type Stream = &'static str;
        type Peer = ();

        fn accept(&self) -> impl Future<Output = io::Result<(Self::Stream, Self::Peer)>> + Send {
            std::future::ready(
                match self.failures.get(self.calls.fetch_add(1, Ordering::SeqCst)) {
                    Some(kind) => Err(io::Error::from(*kind)),
                    None => Ok(("connected", ())),
                },
            )
        }
    }

    #[tokio::test]
    async fn a_failed_accept_is_retried_rather_than_returned() {
        let listener = Scripted {
            failures: vec![
                io::ErrorKind::ConnectionAborted,
                io::ErrorKind::ConnectionReset,
            ],
            calls: AtomicUsize::new(0),
        };
        let (stream, ()) = accept_surviving(&listener).await;
        assert_eq!(stream, "connected");
        assert_eq!(listener.calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn an_accept_failing_for_want_of_descriptors_backs_off_before_retrying() {
        let listener = Scripted {
            failures: vec![io::ErrorKind::Other],
            calls: AtomicUsize::new(0),
        };
        let started = tokio::time::Instant::now();
        accept_surviving(&listener).await;
        assert!(started.elapsed() >= BACKOFF);
    }
}
