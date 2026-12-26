//! A host on another wire version, for the tests of waiting one out.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError};

/// A host on another wire version that speaks only the frames frozen across
/// versions: it answers `_sh.uniji/attach`, replays the turn ends it holds on
/// `_sh.uniji/resume`, and pushes later ones, on a runtime of its own as
/// [`HostedStub`](super::HostedStub) has.
#[derive(Debug)]
pub struct ForeignHost {
    socket: PathBuf,
    ended: Arc<std::sync::Mutex<Vec<String>>>,
    live: tokio::sync::broadcast::Sender<String>,
    other_frames: Arc<AtomicUsize>,
    _runtime: tokio::runtime::Runtime,
}

impl ForeignHost {
    /// # Panics
    ///
    /// If the host's runtime or socket cannot be made.
    #[must_use]
    // A fixture for tests, where a host that cannot bind is a broken test; `# Panics` says so.
    #[allow(clippy::expect_used)]
    pub fn start(
        hosts_dir: &Path,
        adapter: &str,
        generation: u64,
        wire_version: u32,
        turns: Vec<String>,
        asking: Vec<String>,
    ) -> Self {
        std::fs::create_dir_all(hosts_dir).expect("the hosts dir");
        let socket = uniji_adapter_host::hosted::host_paths(hosts_dir, adapter, generation).socket;
        let _ = std::fs::remove_file(&socket);
        let listener = std::os::unix::net::UnixListener::bind(&socket).expect("the host binds");
        listener
            .set_nonblocking(true)
            .expect("a nonblocking listener");
        let attached = uniji_adapter_host::attach::Attached {
            wire_version,
            adapter: adapter.to_string(),
            generation,
            command: Vec::new(),
            sessions: turns.clone(),
            turns,
            unprompted: Vec::new(),
            cancelled: Vec::new(),
            asking,
            overflowed: false,
            acked: 0,
        };
        let ended = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (live, _) = tokio::sync::broadcast::channel(16);
        let other_frames = Arc::new(AtomicUsize::new(0));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("the host's runtime");
        let peer = ForeignPeer {
            attached,
            ended: ended.clone(),
            live: live.clone(),
            other_frames: other_frames.clone(),
        };
        runtime.spawn(async move {
            let Ok(listener) = tokio::net::UnixListener::from_std(listener) else {
                return;
            };
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(peer.clone().serve(stream));
            }
        });
        Self {
            socket,
            ended,
            live,
            other_frames,
            _runtime: runtime,
        }
    }

    /// The socket a daemon attaches to.
    #[must_use]
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// Ends `acp_session_id`'s turn. Its end stays held and listed in `turns`,
    /// as a host keeps an end nobody acknowledged.
    pub fn end_turn(&self, acp_session_id: &str) {
        self.ended
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(acp_session_id.to_string());
        let _ = self.live.send(turn_ended(acp_session_id));
    }

    /// Asks a person something on `acp_session_id`, as an agent mid-turn would.
    pub fn ask(&self, acp_session_id: &str) {
        let request = serde_json::json!({
            "jsonrpc": "2.0", "id": "ask-1", "method": "session/request_permission",
            "params": {"sessionId": acp_session_id},
        });
        let _ = self.live.send(format!(
            "{request}
"
        ));
    }

    /// Frames other than `_sh.uniji/attach` and `_sh.uniji/resume`.
    #[must_use]
    pub fn frames_beyond_the_handshake(&self) -> usize {
        self.other_frames.load(Ordering::SeqCst)
    }
}

fn turn_ended(acp_session_id: &str) -> String {
    let frame = serde_json::json!({
        "jsonrpc": "2.0", "method": uniji_adapter_host::attach::TURN_ENDED_METHOD,
        "params": {"sessionId": acp_session_id, "stopReason": "end_turn"},
    });
    format!(
        "{frame}
"
    )
}

#[derive(Clone)]
struct ForeignPeer {
    attached: uniji_adapter_host::attach::Attached,
    ended: Arc<std::sync::Mutex<Vec<String>>>,
    live: tokio::sync::broadcast::Sender<String>,
    other_frames: Arc<AtomicUsize>,
}

impl ForeignPeer {
    async fn serve(self, stream: tokio::net::UnixStream) {
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _};

        let mut pushed_lines = self.live.subscribe();
        let (read, mut write) = stream.into_split();
        let mut lines = tokio::io::BufReader::new(read).lines();
        loop {
            let out = tokio::select! {
                line = lines.next_line() => {
                    let Ok(Some(line)) = line else { return };
                    self.answer(&line)
                }
                pushed = pushed_lines.recv() => match pushed {
                    Ok(line) => line,
                    Err(_) => return,
                },
            };
            if write.write_all(out.as_bytes()).await.is_err() {
                return;
            }
        }
    }

    fn answer(&self, line: &str) -> String {
        let frame: serde_json::Value = serde_json::from_str(line).unwrap_or_default();
        if frame["method"] == uniji_adapter_host::attach::ATTACH_METHOD {
            let result = serde_json::to_value(&self.attached).unwrap_or_default();
            let answer = serde_json::json!({"jsonrpc": "2.0", "id": frame["id"], "result": result});
            return format!(
                "{answer}
"
            );
        }
        if frame["method"] == uniji_adapter_host::attach::RESUME_METHOD {
            return self
                .ended
                .lock()
                .map(|ended| ended.iter().map(|acp| turn_ended(acp)).collect())
                .unwrap_or_default();
        }
        self.other_frames.fetch_add(1, Ordering::SeqCst);
        String::new()
    }
}
