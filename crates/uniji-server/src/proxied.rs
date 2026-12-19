//! A loopback listener whose connections open with a PROXY v1 header, read as the peer.
//!
//! A relay that hands each visitor to a TCP target makes every visitor arrive from
//! loopback; the header it writes first carries the visitor's own address, which the
//! pairing throttle counts by.

use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Semaphore, mpsc};
use tokio::task::JoinHandle;

use crate::accept::{Acceptor, accept_surviving};

/// The longest a v1 header can be, CRLF included.
/// <https://www.haproxy.org/download/3.0/doc/proxy-protocol.txt> § 2.1
const V1_MAX: usize = 107;

/// How long a connection has to send its header before it is closed.
pub const HEADER_DEADLINE: Duration = Duration::from_secs(2);

/// Connections whose header is still being read; one past it is closed at once.
const READING: usize = 64;

/// Bound on loopback, so only a process on this machine reaches it.
#[derive(Debug)]
pub struct ProxiedListener {
    local: SocketAddr,
    admitted: Mutex<mpsc::Receiver<(TcpStream, SocketAddr)>>,
    reading: JoinHandle<()>,
}

impl ProxiedListener {
    /// Binds a free loopback port and starts reading each connection's header in a task of
    /// its own, so a connection that sends nothing holds no other.
    ///
    /// # Errors
    ///
    /// When no loopback port can be bound.
    pub async fn bind() -> io::Result<Self> {
        Self::bind_within(HEADER_DEADLINE).await
    }

    async fn bind_within(deadline: Duration) -> io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let local = listener.local_addr()?;
        let (admit, admitted) = mpsc::channel(READING);
        let reading = tokio::spawn(read_headers(listener, admit, deadline));
        Ok(Self {
            local,
            admitted: Mutex::new(admitted),
            reading,
        })
    }

    /// The loopback address the relay dials.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }
}

impl Drop for ProxiedListener {
    fn drop(&mut self) {
        self.reading.abort();
    }
}

impl Acceptor for ProxiedListener {
    type Stream = TcpStream;
    type Peer = SocketAddr;

    async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        self.admitted
            .lock()
            .await
            .recv()
            .await
            .ok_or_else(|| io::Error::other("the proxied listener stopped"))
    }
}

async fn read_headers(
    listener: TcpListener,
    admit: mpsc::Sender<(TcpStream, SocketAddr)>,
    deadline: Duration,
) {
    let reading = Arc::new(Semaphore::new(READING));
    loop {
        let (mut stream, local) = accept_surviving(&listener).await;
        if !local.ip().is_loopback() {
            continue;
        }
        let Ok(permit) = Arc::clone(&reading).try_acquire_owned() else {
            tracing::warn!(
                limit = READING,
                "too many tunnelled connections awaiting a header; closing"
            );
            continue;
        };
        let admit = admit.clone();
        tokio::spawn(async move {
            let read = tokio::time::timeout(deadline, read_source(&mut stream)).await;
            match read {
                Ok(Ok(visitor)) => {
                    let _ = admit.send((stream, visitor)).await;
                    drop(permit);
                }
                Ok(Err(err)) => {
                    tracing::warn!(%err, "tunnelled connection without a PROXY header; closing");
                }
                Err(_) => {
                    tracing::warn!("tunnelled connection sent no PROXY header in time; closing");
                }
            }
        });
    }
}

async fn read_source(stream: &mut TcpStream) -> io::Result<SocketAddr> {
    let mut line = Vec::with_capacity(V1_MAX);
    while !line.ends_with(b"\r\n") {
        if line.len() == V1_MAX {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PROXY header too long",
            ));
        }
        line.push(stream.read_u8().await?);
    }
    parse_v1(&line[..line.len() - 2])
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "malformed PROXY header"))
}

/// `UNKNOWN` reads as the unspecified address, so every such visitor shares one budget.
fn parse_v1(line: &[u8]) -> Option<SocketAddr> {
    let mut fields = std::str::from_utf8(line).ok()?.split(' ');
    if fields.next()? != "PROXY" {
        return None;
    }
    match fields.next()? {
        "UNKNOWN" => Some(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))),
        protocol @ ("TCP4" | "TCP6") => {
            let source: IpAddr = fields.next()?.parse().ok()?;
            let destination: IpAddr = fields.next()?.parse().ok()?;
            let port: u16 = fields.next()?.parse().ok()?;
            let _destination_port: u16 = fields.next()?.parse().ok()?;
            let ipv4 = protocol == "TCP4";
            if fields.next().is_some() || source.is_ipv4() != ipv4 || destination.is_ipv4() != ipv4
            {
                return None;
            }
            Some(SocketAddr::new(source, port))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncWriteExt;

    use super::*;

    fn addr(text: &str) -> SocketAddr {
        text.parse()
            .unwrap_or_else(|_| panic!("{text} is an address"))
    }

    #[test]
    fn a_v1_header_reads_as_the_visitor() {
        assert_eq!(
            parse_v1(b"PROXY TCP4 203.0.113.7 127.0.0.1 51234 443"),
            Some(addr("203.0.113.7:51234"))
        );
        assert_eq!(
            parse_v1(b"PROXY TCP6 2001:db8::1 ::1 51234 443"),
            Some(addr("[2001:db8::1]:51234"))
        );
        assert_eq!(parse_v1(b"PROXY UNKNOWN"), Some(addr("0.0.0.0:0")));
    }

    #[test]
    fn a_malformed_header_reads_as_none() {
        for line in [
            &b"GET / HTTP/1.1"[..],
            b"PROXY TCP4 203.0.113.7 127.0.0.1 51234",
            b"PROXY TCP4 2001:db8::1 ::1 51234 443",
            b"PROXY TCP4 203.0.113.7 ::1 51234 443",
            b"PROXY TCP6 2001:db8::1 127.0.0.1 51234 443",
            b"PROXY TCP4 203.0.113.7 127.0.0.1 51234 443 extra",
            b"PROXY UDP4 203.0.113.7 127.0.0.1 51234 443",
        ] {
            assert_eq!(parse_v1(line), None, "{}", String::from_utf8_lossy(line));
        }
    }

    async fn dial(listener: &ProxiedListener, first: &[u8]) -> TcpStream {
        let mut stream = TcpStream::connect(listener.local_addr())
            .await
            .unwrap_or_else(|err| panic!("connects: {err}"));
        stream
            .write_all(first)
            .await
            .unwrap_or_else(|err| panic!("writes: {err}"));
        stream
    }

    async fn accepted(listener: &ProxiedListener, within: Duration) -> Option<SocketAddr> {
        tokio::time::timeout(within, listener.accept())
            .await
            .ok()
            .map(|accepted| accepted.unwrap_or_else(|err| panic!("accepts: {err}")).1)
    }

    #[tokio::test]
    async fn a_connection_s_header_is_its_peer_and_what_follows_is_its_stream() {
        let listener = ProxiedListener::bind().await.expect("binds");
        let _visitor = dial(
            &listener,
            b"PROXY TCP4 203.0.113.7 127.0.0.1 51234 443\r\nGET / HTTP/1.1\r\n",
        )
        .await;
        let (mut stream, peer) = listener.accept().await.expect("accepts");
        assert_eq!(peer, addr("203.0.113.7:51234"));
        let mut rest = [0; 16];
        stream.read_exact(&mut rest).await.expect("reads");
        assert_eq!(&rest, b"GET / HTTP/1.1\r\n");
    }

    #[tokio::test]
    async fn a_connection_without_a_header_is_refused() {
        let listener = ProxiedListener::bind().await.expect("binds");
        let mut refused = dial(&listener, b"GET / HTTP/1.1\r\nHost: h\r\n\r\n").await;
        assert_eq!(accepted(&listener, Duration::from_millis(300)).await, None);
        let mut rest = Vec::new();
        let closed = refused.read_to_end(&mut rest).await;
        assert!(closed.is_err() || rest.is_empty(), "got {rest:?}");
    }

    #[tokio::test]
    async fn a_silent_connection_does_not_hold_the_next_one() {
        let listener = ProxiedListener::bind_within(Duration::from_secs(30))
            .await
            .expect("binds");
        let _silent = dial(&listener, b"").await;
        let _visitor = dial(
            &listener,
            b"PROXY TCP4 198.51.100.9 127.0.0.1 40000 443\r\n",
        )
        .await;
        assert_eq!(
            accepted(&listener, Duration::from_secs(5)).await,
            Some(addr("198.51.100.9:40000"))
        );
    }
}
