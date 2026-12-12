//! A client that falls behind the event stream is disconnected, not handed a
//! stream with a hole in it.
//!
//! A client suspended for a couple of minutes under a busy stream would
//! otherwise resume onto a connection that had dropped thousands of events
//! and said nothing to it. No shipped client can repair that from the
//! stream — none tracks a rising per-session `seq`, and none can ask for what it
//! missed — but every one of them can repair a *closed* socket, by reconnecting
//! against a fresh snapshot.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use futures::future::BoxFuture;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{Mutex, broadcast};

use uniji_daemon::adapter::{AdapterCtx, AdapterRegistry, AdapterRunner};
use uniji_daemon::ipc;
use uniji_daemon::state::{SharedState, TRUSTED_WRITE_TIMEOUT};
use uniji_daemon::transport::{ByteLines, ByteSink};
use uniji_daemon::wire::Profile;
use uniji_protocol::{Envelope, RequestId, initialize::Implementation, method};

const CHANNEL_DEPTH: usize = 16;

fn idle_runner() -> AdapterRunner {
    Arc::new(|_ctx: AdapterCtx| {
        Box::pin(async { Ok(()) }) as BoxFuture<'static, anyhow::Result<()>>
    })
}

fn state(sessions_dir: std::path::PathBuf, trusted_write_timeout: Duration) -> Arc<SharedState> {
    let (events_tx, _) = broadcast::channel(CHANNEL_DEPTH);
    let (lifecycle_tx, _) = broadcast::channel(CHANNEL_DEPTH);
    Arc::new(SharedState {
        sessions: Mutex::new(HashMap::new()),
        deleted: std::sync::Mutex::default(),
        events_tx,
        numbered: uniji_daemon::state::NumberedStream::with_depth(CHANNEL_DEPTH),
        answered_config: std::sync::Mutex::default(),
        state_follower: std::sync::Mutex::default(),
        lifecycle_tx,
        trusted_write_timeout,
        permissions: uniji_daemon::permission::PermissionRegistry::default(),
        subagents: uniji_daemon::subagent_sessions::Subagents::default(),
        elicitations: uniji_daemon::elicitation_lease::ElicitationRegistry::default(),
        next_connection_id: AtomicU64::new(1),
        extensions: uniji_daemon::extension::Extensions::default(),
        sessions_dir,
        push: uniji_daemon::push::Push::new(
            std::path::PathBuf::from("/nonexistent/push.json"),
            uniji_daemon::push::Timings::default(),
        ),
        next_label: AtomicU64::new(1),
        adapters: AdapterRegistry::new(vec![("stub".to_string(), idle_runner())])
            .expect("registry builds"),
        adapter_specs: Vec::new(),
        session_meta: uniji_daemon::session_meta::SessionMeta::default(),
        drains: uniji_daemon::drain::Drains::default(),
        roots: uniji_daemon::browse::Roots::default(),
        vaults: uniji_daemon::vault::Vaults::default(),
        worktrees_excluded_from_backups: false,
        worktree_idle_grace: std::time::Duration::ZERO,
        sequences: uniji_daemon::sequence::Sequences::default(),
        config_previews: std::sync::Mutex::default(),
        command_record: std::sync::Mutex::default(),
        start_keys: uniji_daemon::start_keys::StartKeys::default(),
        submissions: uniji_server::submissions::Submissions::forgetful(),
        shutdown: uniji_daemon::state::Shutdown::default(),
        fixture_rewind: uniji_daemon::testing::RewindFixture::default(),
        #[cfg(feature = "testing")]
        fixture_fork: uniji_daemon::testing::ForkFixture::default(),
        #[cfg(feature = "testing")]
        fixture_withheld: uniji_daemon::testing::Withheld::default(),
        #[cfg(feature = "testing")]
        fixture_turn_end: uniji_daemon::testing::HeldTurnEnd::default(),
        #[cfg(feature = "testing")]
        fixture_bind: uniji_daemon::testing::Held::default(),
        #[cfg(feature = "testing")]
        fixture_connection_end: uniji_daemon::testing::Held::default(),
        fixture_removal_cut_short: std::sync::atomic::AtomicBool::new(false),
        fixture_removal_held: uniji_daemon::testing::Held::default(),
        usage: uniji_daemon::usage::Usage::default(),
        product_version: semver::Version::new(0, 1, 0),
    })
}

fn push(state: &Arc<SharedState>) {
    state.publish(uniji_daemon::extension::stub::changed());
}

type ClientLines = tokio::io::Lines<BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>>;

/// A connection that has handshaken over a pipe small enough that a peer which
/// stops reading fills it after a few lines.
async fn handshaken(
    state: &Arc<SharedState>,
    profile: Profile,
) -> (
    tokio::task::JoinHandle<anyhow::Result<()>>,
    ClientLines,
    tokio::io::WriteHalf<tokio::io::DuplexStream>,
) {
    let (client, server) = tokio::io::duplex(1024);
    let (server_read, server_write) = tokio::io::split(server);
    let connection = tokio::spawn(ipc::serve_connection(
        ByteLines::new(server_read),
        ByteSink(server_write),
        state.clone(),
    ));

    let (client_read, mut client_write) = tokio::io::split(client);
    let mut lines = BufReader::new(client_read).lines();
    let initialize = Envelope::request(
        RequestId::Number(1),
        method::INITIALIZE,
        serde_json::to_value(uniji_daemon::wire::initialize_as(
            Implementation::new("uniji-test", "0.0.0"),
            profile,
        ))
        .expect("encodes"),
    );
    let mut line = serde_json::to_string(&initialize).expect("encodes");
    line.push('\n');
    client_write
        .write_all(line.as_bytes())
        .await
        .expect("writes");
    tokio::time::timeout(Duration::from_secs(5), lines.next_line())
        .await
        .expect("the handshake is answered")
        .expect("reads")
        .expect("the daemon did not close");
    (connection, lines, client_write)
}

/// The client handshakes, then stops reading while far more is broadcast than
/// the socket, the connection's queue and the channel can hold between them.
/// When it reads again it gets what was queued and then the end of the
/// stream — never a live connection past the point it lost events.
#[tokio::test]
async fn a_client_that_falls_behind_is_disconnected() {
    let dir = tempfile::tempdir().expect("temp dir");
    let state = state(dir.path().to_path_buf(), TRUSTED_WRITE_TIMEOUT);
    let (connection, mut lines, _write) = handshaken(&state, Profile::Client).await;

    let sent = 2_000;
    for _ in 0..sent {
        push(&state);
    }

    let mut received = 0;
    loop {
        let next = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
            .await
            .expect("the connection ends rather than idling past the events it lost")
            .expect("reads");
        if next.is_none() {
            break;
        }
        received += 1;
    }
    assert!(
        received < sent,
        "the test must actually overflow the channel: {received} of {sent} arrived"
    );

    tokio::time::timeout(Duration::from_secs(5), connection)
        .await
        .expect("the connection task ends")
        .expect("the connection task did not panic")
        .expect("a lagged connection ends cleanly");
}

/// Each profile is sent too little to lag, so the write bound alone decides.
#[tokio::test]
async fn a_trusted_connection_that_stops_reading_is_dropped_and_a_client_is_not() {
    let dir = tempfile::tempdir().expect("temp dir");
    let state = state(dir.path().to_path_buf(), Duration::from_millis(150));
    let (trusted, mut trusted_lines, trusted_write) = handshaken(&state, Profile::Trusted).await;
    let (client, _client_lines, _client_write) = handshaken(&state, Profile::Client).await;

    for _ in 0..CHANNEL_DEPTH {
        for _ in 0..2 {
            push(&state);
        }
        tokio::task::yield_now().await;
    }

    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(
        !client.is_finished(),
        "a client is written to without a bound"
    );
    // A pipe's halves share one end, so the peer reads its end once both are gone.
    push(&state);
    let closed = tokio::time::timeout(Duration::from_secs(5), async {
        while let Ok(Some(_)) = trusted_lines.next_line().await {}
    })
    .await;
    assert!(closed.is_ok(), "the trusted connection was held open");

    drop(trusted_write);
    tokio::time::timeout(Duration::from_secs(5), trusted)
        .await
        .expect("the connection task ends")
        .expect("the connection task did not panic")
        .expect("a dropped connection ends cleanly");
}
