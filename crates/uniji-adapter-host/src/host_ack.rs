//! The daemon's acknowledgements to an adapter host: which of its stamped
//! notifications are in the transcript, kept on disk so the next daemon asks
//! the host to replay only what follows.

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use agent_client_protocol::{Agent, ConnectionTo, UntypedMessage};
use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::{Notify, watch};

use crate::attach::{ACK_METHOD, HOST_SEQ_META, HOST_WRAPPED_DATA, HostExit};

/// The file beside an adapter host's socket that holds the last sequence the daemon
/// acknowledged.
#[must_use]
pub fn ack_path(socket: &Path) -> PathBuf {
    socket.with_extension("ack")
}

/// The sequence last persisted for the host at `socket`, or `0` when none was.
#[must_use]
pub fn read_ack(socket: &Path) -> u64 {
    std::fs::read_to_string(ack_path(socket))
        .ok()
        .and_then(|text| text.trim().parse().ok())
        .unwrap_or(0)
}

/// Takes the host's sequence number out of a relayed message's `params`, dropping a
/// `_meta` left empty.
pub fn take_host_seq(params: &mut serde_json::Value) -> Option<u64> {
    let meta = params.get_mut("_meta")?.as_object_mut()?;
    let seq = meta.remove(HOST_SEQ_META)?.as_u64();
    if meta.is_empty()
        && let Some(params) = params.as_object_mut()
    {
        params.remove("_meta");
    }
    seq
}

/// Takes the host's sequence number out of a prompt error's `data`, leaving the
/// `data` the agent sent.
pub fn take_error_host_seq(error: &mut agent_client_protocol::Error) -> Option<u64> {
    let data = error.data.as_mut()?;
    let seq = take_host_seq(data)?;
    if let Some(fields) = data.as_object_mut() {
        match fields.remove(HOST_WRAPPED_DATA) {
            Some(own) if fields.is_empty() => error.data = Some(own),
            Some(own) => {
                fields.insert(HOST_WRAPPED_DATA.to_owned(), own);
            }
            None if fields.is_empty() => error.data = None,
            None => {}
        }
    }
    Some(seq)
}

#[derive(Debug, Default)]
struct Watermark {
    acked: u64,
    done: BTreeSet<u64>,
}

impl Watermark {
    #[must_use]
    fn new(acked: u64) -> Self {
        Self {
            acked,
            done: BTreeSet::new(),
        }
    }

    fn done(&mut self, seq: u64) -> Option<u64> {
        if seq <= self.acked {
            return None;
        }
        self.done.insert(seq);
        let before = self.acked;
        while self.done.remove(&(self.acked + 1)) {
            self.acked += 1;
        }
        (self.acked > before).then_some(self.acked)
    }

    #[must_use]
    fn acked(&self) -> u64 {
        self.acked
    }
}

struct Acks {
    watermark: Watermark,
    written: u64,
    stopped: bool,
    retired: bool,
    routed: HashMap<String, usize>,
    connection: Option<ConnectionTo<Agent>>,
}

impl Acks {
    fn unroute(&mut self, acp_session_id: &str) {
        if let Some(count) = self.routed.get_mut(acp_session_id) {
            *count -= 1;
            if *count == 0 {
                self.routed.remove(acp_session_id);
            }
        }
    }
}

/// How long an ended connection waits for what its host sent last.
const LAST_WORDS_TIMEOUT: Duration = Duration::from_secs(5);

struct Inner {
    socket: PathBuf,
    acks: Mutex<Acks>,
    wake: Notify,
    hung_up: watch::Sender<bool>,
    exit: watch::Sender<Option<HostExit>>,
    acked: watch::Sender<u64>,
}

/// One hosted connection's acknowledgements.
#[derive(Clone)]
pub struct HostAcks(Arc<Inner>);

/// The conductor keeps its side of a connection open past the adapter's end, so the end is
/// read here, off the socket (agent-client-protocol 5.5.1, § Clean Incoming EOF).
#[derive(Debug)]
pub struct HangUpRead<R> {
    read: R,
    acks: HostAcks,
}

impl<R: AsyncRead + Unpin> AsyncRead for HangUpRead<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.read).poll_read(cx, buf);
        let ended = match &polled {
            Poll::Ready(Ok(())) => buf.filled().len() == before && buf.remaining() > 0,
            Poll::Ready(Err(_)) => true,
            Poll::Pending => false,
        };
        if ended {
            self.acks.0.hung_up.send_replace(true);
        }
        polled
    }
}

impl std::fmt::Debug for HostAcks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HostAcks")
            .field("socket", &self.0.socket)
            .finish_non_exhaustive()
    }
}

impl HostAcks {
    /// The acknowledgements to the host at `socket`, starting from what is persisted for it.
    #[must_use]
    pub fn new(socket: PathBuf) -> Self {
        let acked = read_ack(&socket);
        Self(Arc::new(Inner {
            socket,
            acks: Mutex::new(Acks {
                watermark: Watermark::new(acked),
                written: acked,
                stopped: false,
                retired: false,
                routed: HashMap::new(),
                connection: None,
            }),
            wake: Notify::new(),
            hung_up: watch::Sender::new(false),
            exit: watch::Sender::new(None),
            acked: watch::Sender::new(acked),
        }))
    }

    /// `read`, recording when the host closes it.
    pub fn watching<R>(&self, read: R) -> HangUpRead<R> {
        HangUpRead {
            read,
            acks: self.clone(),
        }
    }

    /// Resolves once the host's adapter exited, or the host closed the connection, and
    /// everything it sent first is in the transcript, or five seconds later.
    pub async fn over(&self) {
        let mut hung_up = self.0.hung_up.subscribe();
        let mut exit = self.0.exit.subscribe();
        // The senders live as long as `self`, so neither wait can fail.
        tokio::select! {
            _ = hung_up.wait_for(|hung_up| *hung_up) => {}
            _ = exit.wait_for(Option::is_some) => {}
        }
        let _ = tokio::time::timeout(LAST_WORDS_TIMEOUT, self.heard_out()).await;
    }

    async fn heard_out(&self) {
        let mut exit = self.0.exit.subscribe();
        let last = match exit.wait_for(Option::is_some).await {
            Ok(exit) => exit.map(|exit| exit.seq),
            Err(_) => return,
        };
        let mut acked = self.0.acked.subscribe();
        let _ = acked.wait_for(|acked| Some(*acked) >= last).await;
    }

    /// Records the host's last words: its adapter exited.
    pub fn exited(&self, exit: HostExit) {
        self.0.exit.send_replace(Some(exit));
    }

    /// What the host said when its adapter exited, once it did.
    #[must_use]
    pub fn exit(&self) -> Option<HostExit> {
        *self.0.exit.borrow()
    }

    fn acks(&self) -> std::sync::MutexGuard<'_, Acks> {
        self.0.acks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Starts sending acknowledgements to the host over `connection`.
    pub fn connect(&self, connection: ConnectionTo<Agent>) {
        self.acks().connection = Some(connection);
        let acks = self.clone();
        tokio::spawn(async move {
            loop {
                acks.0.wake.notified().await;
                if acks.acks().retired {
                    return;
                }
                acks.flush();
            }
        });
    }

    /// Its connection is gone: the writer `connect` started ends.
    pub fn retire(&self) {
        let mut acks = self.acks();
        acks.retired = true;
        acks.connection = None;
        drop(acks);
        self.0.wake.notify_one();
    }

    /// The notification stamped `seq` is in the transcript.
    pub fn done(&self, seq: u64) {
        let mut acks = self.acks();
        let Some(acked) = acks.watermark.done(seq) else {
            return;
        };
        self.0.acked.send_replace(acked);
        if !acks.stopped {
            drop(acks);
            self.0.wake.notify_one();
            return;
        }
        self.persist(&mut acks, acked);
    }

    /// Under the lock, so two writers never leave an older value on disk.
    fn persist(&self, acks: &mut Acks, acked: u64) -> bool {
        match write_ack(&self.0.socket, acked) {
            Ok(()) => {
                acks.written = acked;
                true
            }
            Err(error) => {
                tracing::warn!(socket = %self.0.socket.display(), %error, "could not persist an adapter host acknowledgement");
                false
            }
        }
    }

    /// The daemon is leaving: what is persisted from here on is acknowledged on
    /// disk before `done` returns, since no task may be left to write it.
    pub fn stop(&self) {
        self.acks().stopped = true;
        self.flush();
    }

    /// A routed session's channel acks its updates itself, once they are in
    /// the transcript.
    pub fn done_unless_routed(&self, acp_session_id: Option<&str>, seq: u64) {
        let routed = acp_session_id.is_some_and(|id| self.acks().routed.contains_key(id));
        if !routed {
            self.done(seq);
        }
    }

    /// Hands the acknowledgement of `acp_session_id`'s updates to its channel.
    #[must_use]
    pub fn route(&self, acp_session_id: &str) -> Route {
        *self
            .acks()
            .routed
            .entry(acp_session_id.to_owned())
            .or_default() += 1;
        Route {
            acks: self.clone(),
            acp_session_id: Some(acp_session_id.to_owned()),
        }
    }

    /// The highest sequence acknowledged with nothing before it outstanding.
    #[must_use]
    #[cfg(any(test, feature = "testing"))]
    pub fn acked(&self) -> u64 {
        self.acks().watermark.acked()
    }

    /// The host's socket.
    #[must_use]
    pub fn socket(&self) -> &Path {
        &self.0.socket
    }

    /// The host drops what it is told is acked, so the file is written first.
    pub fn flush(&self) {
        let (acked, connection) = {
            let mut acks = self.acks();
            let acked = acks.watermark.acked();
            if acked <= acks.written || !self.persist(&mut acks, acked) {
                return;
            }
            (acked, acks.connection.clone())
        };
        if let Some(connection) = connection {
            let sent = UntypedMessage::new(ACK_METHOD, serde_json::json!({ "seq": acked }))
                .and_then(|ack| connection.send_notification(ack));
            if let Err(error) = sent {
                tracing::debug!(%error, "could not send an adapter host acknowledgement");
            }
        }
    }
}

/// A session whose channel acknowledges its own updates.
#[derive(Debug)]
pub struct Route {
    acks: HostAcks,
    acp_session_id: Option<String>,
}

impl Route {
    /// Stops routing the session and acks `seqs`, which its channel took and
    /// will never record. Nothing happens once the daemon is leaving: it drops
    /// every channel, and the next daemon records what they held.
    pub fn discard(mut self, seqs: impl Iterator<Item = u64>) {
        let acked = {
            let mut acks = self.acks.acks();
            if acks.stopped {
                return;
            }
            if let Some(acp_session_id) = self.acp_session_id.take() {
                acks.unroute(&acp_session_id);
            }
            seqs.filter_map(|seq| acks.watermark.done(seq)).last()
        };
        if let Some(acked) = acked {
            self.acks.0.acked.send_replace(acked);
            self.acks.0.wake.notify_one();
        }
    }
}

impl Drop for Route {
    fn drop(&mut self) {
        let Some(acp_session_id) = self.acp_session_id.take() else {
            return;
        };
        let mut acks = self.acks.acks();
        // Still routed while the daemon leaves, or what arrives next is acked with nobody to record
        // it.
        if !acks.stopped {
            acks.unroute(&acp_session_id);
        }
    }
}

fn write_ack(socket: &Path, acked: u64) -> std::io::Result<()> {
    let path = ack_path(socket);
    let temp = path.with_extension("ack.tmp");
    std::fs::write(&temp, acked.to_string())?;
    std::fs::rename(&temp, &path)
}

/// The acknowledgements of every adapter host the daemon is connected to, by adapter and
/// generation.
#[derive(Default)]
pub struct HostAckRegistry(Mutex<HashMap<(String, u64), HostAcks>>);

impl std::fmt::Debug for HostAckRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HostAckRegistry")
            .field("hosts", &self.held().len())
            .finish()
    }
}

impl HostAckRegistry {
    fn held(&self) -> std::sync::MutexGuard<'_, HashMap<(String, u64), HostAcks>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Holds `acks` for the host of `adapter` at `generation`.
    pub fn insert(&self, adapter: &str, generation: u64, acks: HostAcks) {
        self.held().insert((adapter.to_owned(), generation), acks);
    }

    /// Drops the host of `adapter` at `generation`.
    pub fn remove(&self, adapter: &str, generation: u64) {
        self.held().remove(&(adapter.to_owned(), generation));
    }

    /// The acknowledgements of the host of `adapter` at `generation`.
    #[must_use]
    pub fn get(&self, adapter: &str, generation: u64) -> Option<HostAcks> {
        self.held().get(&(adapter.to_owned(), generation)).cloned()
    }

    /// [`HostAcks::stop`] on every host held.
    pub fn stop_all(&self) {
        let all: Vec<HostAcks> = self.held().values().cloned().collect();
        for acks in all {
            acks.stop();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_watermark_advances_only_over_a_contiguous_prefix() {
        let mut watermark = Watermark::new(0);
        assert_eq!(watermark.done(2), None);
        assert_eq!(watermark.done(1), Some(2));
        assert_eq!(watermark.done(2), None);
        assert_eq!(watermark.done(4), None);
        assert_eq!(watermark.acked(), 2);
    }

    #[test]
    fn read_ack_of_a_missing_file_is_zero() {
        let dir = tempfile::tempdir().expect("tempdir");
        assert_eq!(read_ack(&dir.path().join("stub.1.sock")), 0);
    }

    #[test]
    fn the_host_seq_is_taken_out_of_the_meta() {
        let mut params = json!({"sessionId": "a", "_meta": {"sh.uniji/hostSeq": 7}});
        assert_eq!(take_host_seq(&mut params), Some(7));
        assert_eq!(params, json!({"sessionId": "a"}));
        let mut kept = json!({"_meta": {"sh.uniji/hostSeq": 1, "other": true}});
        take_host_seq(&mut kept);
        assert_eq!(kept, json!({"_meta": {"other": true}}));
    }

    #[test]
    fn a_prompt_errors_host_seq_is_taken_out_of_its_data() {
        let error = |data| agent_client_protocol::Error::internal_error().data(data);
        let mut wrapped =
            error(json!({"sh.uniji/data": "quota", "_meta": {"sh.uniji/hostSeq": 3}}));
        assert_eq!(take_error_host_seq(&mut wrapped), Some(3));
        assert_eq!(wrapped.data, Some(json!("quota")));
        let mut added = error(json!({"_meta": {"sh.uniji/hostSeq": 4}}));
        assert_eq!(take_error_host_seq(&mut added), Some(4));
        assert_eq!(added.data, None);
        let mut own = error(json!({"why": "quota", "_meta": {"sh.uniji/hostSeq": 5}}));
        assert_eq!(take_error_host_seq(&mut own), Some(5));
        assert_eq!(own.data, Some(json!({"why": "quota"})));
        let mut odd_meta =
            error(json!({"sh.uniji/data": {"_meta": null}, "_meta": {"sh.uniji/hostSeq": 6}}));
        assert_eq!(take_error_host_seq(&mut odd_meta), Some(6));
        assert_eq!(odd_meta.data, Some(json!({"_meta": null})));
        let mut unstamped = error(json!("quota"));
        assert_eq!(take_error_host_seq(&mut unstamped), None);
        assert_eq!(unstamped.data, Some(json!("quota")));
    }

    #[tokio::test]
    async fn shutdown_flushes_the_ack() {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("stub.1.sock");
        let acks = HostAcks::new(socket.clone());
        acks.done(1);
        acks.done(2);
        let registry = HostAckRegistry::default();
        registry.insert("stub", 1, acks);
        registry.stop_all();
        assert_eq!(read_ack(&socket), 2);
        assert_eq!(HostAcks::new(socket).acked(), 2);
    }

    #[tokio::test]
    async fn once_stopped_every_acknowledgement_is_on_disk_at_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("stub.1.sock");
        let registry = HostAckRegistry::default();
        let acks = HostAcks::new(socket.clone());
        registry.insert("stub", 1, acks.clone());
        registry.stop_all();
        acks.done(1);
        assert_eq!(read_ack(&socket), 1);
    }

    #[test]
    fn an_update_for_a_session_nobody_routes_is_done_at_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let acks = HostAcks::new(dir.path().join("stub.1.sock"));
        let route = acks.route("routed");
        acks.done_unless_routed(Some("routed"), 1);
        assert_eq!(acks.acked(), 0);
        acks.done_unless_routed(Some("stray"), 2);
        acks.done(1);
        assert_eq!(acks.acked(), 2);
        drop(route);
        acks.done_unless_routed(Some("routed"), 3);
        assert_eq!(acks.acked(), 3);
    }
}
