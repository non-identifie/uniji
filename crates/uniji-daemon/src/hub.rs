//! The daemon as a hub: a connection served from the daemon core and every relayed server,
//! through [`uniji_client::hub`]. With nothing relayed, a connection is served by the core
//! alone, as it always was.

use std::collections::BTreeSet;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};

use anyhow::Result;
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::task::JoinSet;
use uniji_client::hub::{Attentions, PersonPrompt, Relays};
use uniji_client::merge::{BackendId, Merge};
use uniji_client::{Incoming, Link};
use uniji_protocol::initialize::Implementation;
use uniji_server::serve::{Lifetime, Origin};

use crate::discover::Discoverer;
use crate::message_hops::RelayedHops;
use crate::relay_callers::{RelayCallers, ToolCallers};
use crate::relayed_archive::RelayedArms;
use crate::relayed_attention::RelayedAttention;
use crate::session_token::SessionTokens;
use crate::state::SharedState;
use crate::transport::{LineSink, LineStream};

/// The servers this daemon relays, set once, and the one watch link to each that push and the
/// session tools share.
#[derive(Debug, Default)]
pub struct Relayed {
    relays: OnceLock<Arc<Relays>>,
    watched: OnceLock<Arc<Merge>>,
    callers: OnceLock<RelayCallers>,
    discoverer: OnceLock<Discoverer>,
    declared: OnceLock<BTreeSet<String>>,
    hops: RelayedHops,
    arms: RelayedArms,
    attention: Arc<RelayedAttention>,
}

impl Relayed {
    /// Relays `relays` on every connection made from now on; `false` when already set.
    pub fn relay(&self, relays: Relays) -> bool {
        self.relays.set(Arc::new(relays)).is_ok()
    }

    pub(crate) fn get(&self) -> Option<Arc<Relays>> {
        self.relays
            .get()
            .filter(|relays| !relays.is_empty())
            .cloned()
    }

    /// Keeps the id of every server the configuration declares, relayed or not; `false` when
    /// already set.
    pub fn declare(&self, ids: BTreeSet<String>) -> bool {
        self.declared.set(ids).is_ok()
    }

    pub(crate) fn declares(&self, id: &str) -> bool {
        self.declared.get().is_some_and(|ids| ids.contains(id))
    }

    /// Hands the relayed servers' agents the session tools, by the tokens `callers` holds;
    /// `false` when already set.
    pub fn serve_tools(&self, callers: RelayCallers, tokens: &SessionTokens) -> bool {
        for token in callers.tokens() {
            tokens.hold(token);
        }
        self.callers.set(callers).is_ok()
    }

    /// Serves `_sh.uniji/server/discover` by `discoverer`; `false` when already set.
    pub fn discover_with(&self, discoverer: Discoverer) -> bool {
        self.discoverer.set(discoverer).is_ok()
    }

    /// How the build looks for the servers beside the daemon, when it does.
    pub(crate) fn discoverer(&self) -> Option<&Discoverer> {
        self.discoverer.get()
    }

    /// The relayed servers whose agents reach the session tools.
    pub(crate) fn callers(&self) -> Option<&RelayCallers> {
        self.callers.get()
    }

    pub(crate) fn hops(&self) -> &RelayedHops {
        &self.hops
    }

    pub(crate) fn arms(&self) -> &RelayedArms {
        &self.arms
    }

    pub(crate) fn attention(&self) -> &RelayedAttention {
        &self.attention
    }

    /// Keeps what the relayed servers' sessions ask of a person in `file`.
    pub(crate) fn keep_attention(&self, file: std::path::PathBuf) {
        let relayed = self.get();
        let relayed = relayed.iter().flat_map(|relays| relays.declared());
        self.attention
            .open(file, &relayed.map(|server| &server.id).collect());
    }

    /// The watch link to every relayed server, opened on the first call announcing the daemon
    /// at `version`; `None` while nothing is relayed.
    ///
    /// Must be called within a Tokio runtime.
    pub(crate) fn watched(&self, version: &str) -> Option<Arc<Merge>> {
        let relays = self.get()?;
        Some(Arc::clone(self.watched.get_or_init(|| {
            let client = Implementation::new("uniji-daemon", version.to_string());
            Arc::new(relays.watch(&client))
        })))
    }
}

/// The servers a daemon relays, and the kinds whose agents get the session tools.
#[derive(Debug)]
pub struct Relaying {
    /// The servers relayed.
    pub relays: Relays,
    /// The id of every server the configuration declares, which the daemon does not list
    /// itself under.
    pub declared: BTreeSet<String>,
    /// How each kind's agents call the session tools; a kind not listed gets none.
    pub tool_callers: ToolCallers,
    /// How the build finds the servers beside the daemon not yet declared; without one,
    /// `_sh.uniji/server/discover` is not served.
    pub discoverer: Option<Discoverer>,
}

/// Relays `relaying` from `state`, handing their agents the session tools by the tokens
/// `instance` keeps for them.
pub(crate) fn relay(state: &SharedState, relaying: Relaying, instance: &uniji_config::Instance) {
    let Relaying {
        relays,
        declared,
        tool_callers,
        discoverer,
    } = relaying;
    state.relays.declare(declared);
    if let Some(discoverer) = discoverer {
        state.relays.discover_with(discoverer);
    }
    let callers = RelayCallers::keep(
        &instance.relay_tokens_file(),
        relays.declared(),
        &tool_callers,
    );
    state.relays.relay(relays.nested_as(state.own_id.clone()));
    state
        .relays
        .serve_tools(callers, state.extensions.session_tokens());
    state
        .relays
        .keep_attention(instance.relayed_attention_file());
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
    let guarded = Arc::clone(&state);
    let refuse_start = move |agent: &str, server: &BackendId| {
        crate::shim::relayed_refusal(&guarded, agent, &server.0)
    };
    let counting = Arc::clone(&state);
    let person_prompted = move |session: &str, prompt: PersonPrompt| {
        let relayed = &counting.relays;
        if prompt == PersonPrompt::Sent {
            relayed.arms().disarm(session);
            relayed.attention().prompt_sent(session);
        } else {
            relayed.hops().person_wrote(session);
            relayed.attention().person_wrote(session);
        }
    };
    let attentions: Arc<dyn Attentions> = Arc::clone(&state.relays.attention) as _;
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
    let serving = uniji_client::hub::serve(
        Box::new(client),
        Box::new(core),
        &relays,
        Box::new(refuse_start),
        Box::new(person_prompted),
        attentions,
    );
    tokio::select! {
        () = serving => {}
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

#[cfg(test)]
mod tests {
    use uniji_client::backends::Connectors;

    use super::*;

    #[tokio::test]
    async fn the_hub_is_told_the_id_a_peer_nests_this_daemon_under() {
        let (state, _events) = crate::testing::harness(Vec::new());
        let data_dir = tempfile::tempdir().expect("a directory");
        let relaying = Relaying {
            relays: Relays::new(Arc::new(Connectors::new()), Vec::new()),
            declared: [state.own_id.clone()].into(),
            tool_callers: ToolCallers::default(),
            discoverer: None,
        };

        relay(
            &state,
            relaying,
            &uniji_config::Instance::at(data_dir.path()),
        );

        let told = state
            .relays
            .relays
            .get()
            .and_then(|relays| relays.nested_id());
        assert_eq!(told, Some(state.own_id.as_str()));
        assert_eq!(state.listed_id(), format!("{}-daemon", state.own_id));
    }
}
