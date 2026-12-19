//! The daemon as a hub: a connection served from the daemon core and every relayed server,
//! through [`uniji_client::hub`]. With nothing relayed, a connection is served by the core
//! alone, as it always was.

use std::io;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};

use anyhow::Result;
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::task::JoinSet;
use uniji_client::hub::Relays;
use uniji_client::{Incoming, Link};
use uniji_server::serve::{Lifetime, Origin};

use crate::state::SharedState;
use crate::transport::{LineSink, LineStream};

/// The servers this daemon relays, set once.
#[derive(Debug, Default)]
pub struct Relayed(OnceLock<Arc<Relays>>);

impl Relayed {
    /// Relays `relays` on every connection made from now on; `false` when already set.
    pub fn relay(&self, relays: Relays) -> bool {
        self.0.set(Arc::new(relays)).is_ok()
    }

    pub(crate) fn get(&self) -> Option<Arc<Relays>> {
        self.0.get().filter(|relays| !relays.is_empty()).cloned()
    }
}

/// Serves one connection from the core, through the hub when anything is relayed.
pub(crate) async fn serve_connection<R, W, E>(
    lines: R,
    write_half: W,
    state: Arc<SharedState>,
    origin: Origin,
    lifetime: Lifetime<E>,
) where
    R: LineStream + 'static,
    W: LineSink + 'static,
    E: Future<Output = ()> + Send + 'static,
{
    if let Some(relays) = state.relays.get() {
        serve(lines, write_half, state, relays, origin, lifetime).await;
    } else {
        let core = Arc::new(crate::backend::DaemonBackend::new(state));
        uniji_server::serve::session_until(lines, write_half, core, origin, lifetime).await;
    }
}

/// How many lines wait between the hub and either end before the writer waits too, so the
/// core's own queue limits and write deadline still meet a stalled client.
const QUEUED: usize = 256;

/// A line that is no JSON, sent in place of one that is no UTF-8, so the core refuses it as
/// it refuses any line it cannot parse.
const NOT_TEXT: &str = "\u{fffd}";

/// The core behind an in-memory link, every task tied to the connection.
async fn serve<R, W, E>(
    mut lines: R,
    write_half: W,
    state: Arc<SharedState>,
    relays: Arc<Relays>,
    origin: Origin,
    lifetime: Lifetime<E>,
) where
    R: LineStream + 'static,
    W: LineSink + 'static,
    E: Future<Output = ()> + Send + 'static,
{
    let mut tasks = JoinSet::new();
    let (cut, mut cut_off) = oneshot::channel();
    let ended = lifetime.ended;
    let lifetime = Lifetime {
        ended: async move {
            ended.await;
            let _ = cut.send(());
        },
        initialize_within: lifetime.initialize_within,
    };
    let (to_core, core_reads) = mpsc::channel(QUEUED);
    let (core_writes, from_core) = mpsc::channel(QUEUED);
    tasks.spawn(uniji_server::serve::session_until(
        CoreLines(core_reads),
        CoreSink(core_writes),
        Arc::new(crate::backend::DaemonBackend::new(state)),
        origin,
        lifetime,
    ));

    let (to_hub, from_client) = mpsc::channel(QUEUED);
    tasks.spawn(async move {
        while let Ok(Some(line)) = lines.next_line().await {
            let line = String::from_utf8(line).unwrap_or_else(|_| NOT_TEXT.to_string());
            if to_hub.send(line).await.is_err() {
                return;
            }
        }
    });

    let writer = Arc::new(Mutex::new(write_half));
    let client = Joined {
        sink: Box::new(Writer(Arc::clone(&writer))),
        source: Box::new(Queue(from_client)),
    };
    let core = Joined {
        sink: Box::new(Feed(to_core)),
        source: Box::new(Queue(from_core)),
    };
    tokio::select! {
        () = uniji_client::hub::serve(Box::new(client), Box::new(core), &relays) => {}
        Ok(()) = &mut cut_off => {}
    }
    tasks.abort_all();
    let _ = writer.lock().await.close().await;
}

/// The two ends of an in-memory link, joined.
struct Joined {
    sink: Box<dyn uniji_client::LineSink>,
    source: Box<dyn uniji_client::LineSource>,
}

impl Link for Joined {
    fn split(
        self: Box<Self>,
    ) -> (
        Box<dyn uniji_client::LineSink>,
        Box<dyn uniji_client::LineSource>,
    ) {
        (self.sink, self.source)
    }
}

type Sending<'a> = Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>>;

struct Writer<W>(Arc<Mutex<W>>);

impl<W> std::fmt::Debug for Writer<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Writer")
    }
}

impl<W: LineSink + 'static> uniji_client::LineSink for Writer<W> {
    fn send_line<'a>(&'a mut self, line: &'a str) -> Sending<'a> {
        Box::pin(async move {
            self.0
                .lock()
                .await
                .write_line(line.to_string())
                .await
                .map_err(io::Error::other)
        })
    }
}

#[derive(Debug)]
struct Feed(mpsc::Sender<String>);

impl uniji_client::LineSink for Feed {
    fn send_line<'a>(&'a mut self, line: &'a str) -> Sending<'a> {
        Box::pin(async move {
            self.0
                .send(line.to_string())
                .await
                .map_err(|_| io::Error::other("the core has gone"))
        })
    }
}

#[derive(Debug)]
struct Queue(mpsc::Receiver<String>);

impl uniji_client::LineSource for Queue {
    fn next_incoming(&mut self) -> Pin<Box<dyn Future<Output = Incoming> + Send + '_>> {
        Box::pin(async move {
            match self.0.recv().await {
                Some(line) => Incoming::Line(line),
                None => Incoming::Closed { reason: None },
            }
        })
    }
}

struct CoreLines(mpsc::Receiver<String>);

impl LineStream for CoreLines {
    async fn next_line(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(self.0.recv().await.map(String::into_bytes))
    }
}

struct CoreSink(mpsc::Sender<String>);

impl LineSink for CoreSink {
    async fn write_line(&mut self, line: String) -> Result<()> {
        self.0.send(line).await?;
        Ok(())
    }

    fn close(&mut self) -> impl Future<Output = Result<()>> + Send {
        std::future::ready(Ok(()))
    }
}
