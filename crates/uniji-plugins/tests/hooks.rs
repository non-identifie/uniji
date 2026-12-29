//! Drives the plugin surface over a real Unix socket: a plugin handshakes,
//! subscribes, and receives exactly the lifecycle hooks it asked for.
//!
//! The "plugin" here is an in-process stub rather than a spawned script, and
//! deliberately so — what these tests are about is the *protocol* half of the
//! host, and a stub reaches it over the same socket, the same handshake and the
//! same dispatch a spawned process would. The *process* half — spawning,
//! handing over `UNIJI_SOCKET`, surviving a child that crashes or exits — is
//! covered in `src/host/tests.rs`, against real processes. The seam between the two
//! is the socket path, and there is a test on each side of it.

use std::sync::Arc;
use std::time::Duration;
use uniji_protocol::initialize::{InitializeRequestExt as _, InitializeResponseExt, UnijiVersion};

use anyhow::Result;
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::OwnedReadHalf;

use uniji_daemon::adapter::{AdapterCtx, AdapterRegistry, AdapterRunner};
use uniji_daemon::agent_plugins::{AgentPlugins, LIST_PLUGINS, ListPluginsResponse, PluginState};
use uniji_daemon::ipc;
use uniji_daemon::lifecycle::{CloseReason, Lifecycle};
use uniji_daemon::state::{SharedState, TRUSTED_WRITE_TIMEOUT};
use uniji_plugins::wire::{
    self as plugin, HookEvent, HookEventNotification, PLUGIN_PROFILE_REQUIRED, SessionCloseReason,
    SubscribeHooksResponse,
};
use uniji_plugins::{PluginExtension, TOKEN_MEMBER};
use uniji_protocol::daemon::Profile;
use uniji_protocol::{
    Envelope, RequestId, ResponsePayload, RpcError, error_code,
    initialize::Implementation,
    method,
    session::{SessionInfo, SessionInfoMeta, SessionState},
};

struct TestDaemon {
    socket_path: std::path::PathBuf,
    state: Arc<SharedState>,
    plugins: Arc<PluginExtension>,
    _dir: tempfile::TempDir,
}

fn idle_runner() -> AdapterRunner {
    Arc::new(|_ctx: AdapterCtx| Box::pin(async { Ok(()) }) as BoxFuture<'static, Result<()>>)
}

async fn start_daemon(trusted_write_timeout: Duration) -> TestDaemon {
    start(trusted_write_timeout, true).await
}

async fn start(trusted_write_timeout: Duration, linked: bool) -> TestDaemon {
    start_with(trusted_write_timeout, linked, |_| AgentPlugins::default()).await
}

/// Starts a daemon whose plugins are those `installed` puts in its directory.
async fn start_with(
    trusted_write_timeout: Duration,
    linked: bool,
    installed: impl FnOnce(&std::path::Path) -> AgentPlugins,
) -> TestDaemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let socket_path = dir.path().join("uniji.sock");
    let sessions_dir = dir.path().join("sessions");
    tokio::fs::create_dir_all(&sessions_dir)
        .await
        .expect("sessions dir");

    let mut state = SharedState::new(uniji_daemon::state::Parts::new(
        sessions_dir,
        AdapterRegistry::new(vec![("stub".to_string(), idle_runner())]).expect("registry builds"),
        Vec::new(),
        uniji_daemon::push::Push::new(
            std::path::PathBuf::from("/nonexistent/push.json"),
            uniji_daemon::push::Timings::default(),
        ),
        semver::Version::new(0, 1, 0),
    ));
    Arc::get_mut(&mut state)
        .expect("nothing else holds the state yet")
        .trusted_write_timeout = trusted_write_timeout;
    let plugins = PluginExtension::new(&installed(dir.path()));
    if linked {
        state.extensions.link(vec![plugins.clone()]);
    }
    state.extensions.started(&socket_path).await;

    let serve_state = state.clone();
    let serve_path = socket_path.clone();
    let serving = tokio::spawn(ipc::serve(serve_path, serve_state));

    for _ in 0..100 {
        assert!(
            !serving.is_finished(),
            "the daemon did not serve: {:?}",
            serving.await
        );
        if UnixStream::connect(&socket_path).await.is_ok() {
            return TestDaemon {
                socket_path,
                state,
                plugins,
                _dir: dir,
            };
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("daemon did not bind in time");
}

struct Plugin {
    lines: Lines<BufReader<OwnedReadHalf>>,
    write_half: tokio::net::unix::OwnedWriteHalf,
    next_id: i64,
}

impl Plugin {
    async fn connect(daemon: &TestDaemon) -> Self {
        let stream = UnixStream::connect(&daemon.socket_path)
            .await
            .expect("connects");
        let (read_half, write_half) = stream.into_split();
        Self {
            lines: BufReader::new(read_half).lines(),
            write_half,
            next_id: 1,
        }
    }

    async fn request(&mut self, method: &str, params: Value) -> RequestId {
        let id = RequestId::Number(self.next_id);
        self.next_id += 1;
        let mut line =
            serde_json::to_string(&Envelope::request(id.clone(), method, params)).expect("encodes");
        line.push('\n');
        self.write_half
            .write_all(line.as_bytes())
            .await
            .expect("writes");
        id
    }

    /// The next line, or `None` if the daemon closed the connection.
    async fn next_envelope(&mut self) -> Option<Envelope> {
        let line = tokio::time::timeout(Duration::from_secs(5), self.lines.next_line())
            .await
            .expect("the daemon answered in time")
            .expect("reads")?;
        Some(serde_json::from_str(&line).expect("the daemon speaks the Uniji protocol"))
    }

    async fn next_response(&mut self) -> ResponsePayload {
        loop {
            // Anything else on the wire is skipped: a notification may
            // overtake the reply this is waiting for.
            if let Envelope::Response { payload, .. } =
                self.next_envelope().await.expect("connection is open")
            {
                return payload;
            }
        }
    }

    /// The next delivered hook, skipping anything else on the wire.
    async fn next_hook(&mut self) -> HookEventNotification {
        loop {
            match self.next_envelope().await.expect("connection is open") {
                Envelope::Notification { method, params }
                    if method == plugin::notification::HOOK_EVENT =>
                {
                    return serde_json::from_value(params.expect("a hook carries params"))
                        .expect("a hook decodes");
                }
                _ => {}
            }
        }
    }

    async fn initialize(&mut self, profile: Profile) {
        let params = serde_json::to_value(uniji_protocol::daemon::initialize_as(
            Implementation::new("uniji-test", "0.0.0"),
            profile,
        ))
        .expect("serializes");
        self.request(method::INITIALIZE, params).await;
        let ResponsePayload::Result(_) = self.next_response().await else {
            panic!("the handshake must succeed");
        };
    }

    /// Sends `initialize` as `profile` presenting `token`, and returns the reply.
    async fn initialize_with_token(&mut self, profile: Profile, token: &str) -> ResponsePayload {
        let mut initialize = uniji_protocol::daemon::initialize_as(
            Implementation::new("uniji-test", "0.0.0"),
            profile,
        );
        initialize_members(&mut initialize).insert(TOKEN_MEMBER.to_string(), json!(token));
        let params = serde_json::to_value(initialize).expect("serializes");
        self.request(method::INITIALIZE, params).await;
        self.next_response().await
    }

    async fn subscribe(&mut self, events: &[HookEvent]) -> SubscribeHooksResponse {
        self.request(plugin::method::SUBSCRIBE_HOOKS, json!({ "events": events }))
            .await;
        let ResponsePayload::Result(result) = self.next_response().await else {
            panic!("a plugin's subscription must be accepted");
        };
        serde_json::from_value(result).expect("decodes")
    }
}

fn initialize_members(
    initialize: &mut uniji_protocol::initialize::InitializeRequest,
) -> &mut serde_json::Map<String, Value> {
    initialize
        .meta
        .as_mut()
        .and_then(|meta| meta.get_mut(uniji_protocol::meta::key::INITIALIZE))
        .and_then(Value::as_object_mut)
        .expect("the members")
}

fn session_created() -> Lifecycle {
    Lifecycle::SessionStarted(Box::new(uniji_config::SessionStartInput {
        envelope: uniji_config::RaisedEnvelope {
            agent: "stub".to_string(),
            session_id: Some("stub:1".to_string()),
            ..uniji_config::RaisedEnvelope::default()
        },
        source: uniji_config::StartSource::New,
        session: Some(SessionInfo {
            id: "stub:1".to_string(),
            title: "Session 1".to_string(),
            cwd: None,
            updated_at: None,
            additional_directories: Vec::new(),
            archived: None,
            uniji: SessionInfoMeta {
                adapter: "stub".to_string(),
                created_at: 0,
                state: Some(SessionState::Idle),
                last_error: None,
                headline: None,
                capabilities: uniji_protocol::session::SessionInfoCapabilities::default(),
                prompt_capabilities: Box::default(),
                archived_at: None,
                usage: None,
                account: None,
                settings: None,
                checkout: None,
                last_prompt_at: None,
                turn_started_at: None,
                agent_session_id: None,
                background: None,
                background_paused: None,
                unread_since: None,
                mark: uniji_protocol::session::SessionMark::Unmarked,
                needs_user: None,
                attention: None,
                pending_archive: None,
                unattended: false,
                parent: None,
                origin: None,
                subagent: false,
            },
            extensions: serde_json::Map::new(),
        }),
    }))
}

fn turn_payload(stop_reason: &str) -> uniji_config::StopInput {
    uniji_config::StopInput {
        envelope: uniji_config::HookEnvelope {
            agent: "stub".to_string(),
            session_id: "stub:1".to_string(),
            ..Default::default()
        },
        stop_reason: stop_reason.to_string(),
        continuation_active: false,
        armed: false,
    }
}

fn turn_ended() -> Lifecycle {
    Lifecycle::TurnEnded(Box::new(turn_payload("end_turn")))
}

fn turn_end() -> HookEventNotification {
    HookEventNotification::Stop(Box::new(turn_payload("end_turn")))
}

/// The end-to-end shape: a plugin handshakes as `trusted`, names the events it
/// wants, and receives those — **and not the others**. The negative half is the
/// half worth having: a host that delivered everything would pass a test that
/// only checked the subscribed event arrived.
#[tokio::test]
async fn a_plugin_receives_the_events_it_subscribed_to_and_not_the_others() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let mut plugin = Plugin::connect(&daemon).await;
    plugin.initialize(Profile::Trusted).await;

    let recorded = plugin.subscribe(&[HookEvent::Stop]).await;
    assert_eq!(recorded.events, [HookEvent::Stop]);

    // The unsubscribed one first, so a host that ignored subscriptions would
    // fail on the very next assertion rather than pass by ordering luck.
    daemon.state.emit_lifecycle(session_created());
    daemon.state.emit_lifecycle(turn_ended());

    assert_eq!(
        plugin.next_hook().await,
        turn_end(),
        "the unsubscribed SessionStart must not have been delivered"
    );
}

#[tokio::test]
async fn subscribing_to_nothing_receives_nothing() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let mut plugin = Plugin::connect(&daemon).await;
    plugin.initialize(Profile::Trusted).await;
    plugin.subscribe(&[]).await;

    daemon.state.emit_lifecycle(turn_ended());
    daemon.state.emit_lifecycle(session_created());

    let quiet = tokio::time::timeout(Duration::from_millis(300), plugin.next_envelope()).await;
    assert!(
        quiet.is_err(),
        "a plugin that named no events must be sent none, got {quiet:?}"
    );
}

/// A plugin that connects *after* the daemon started — which is every plugin,
/// since the daemon spawns them — still learns that it did.
#[tokio::test]
async fn daemon_started_reaches_a_plugin_that_subscribed_to_it() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let mut plugin = Plugin::connect(&daemon).await;
    let older = UnijiVersion::new(0, 1, 0);
    assert_ne!(
        older,
        uniji_protocol::initialize::protocol_version(),
        "speak a version the daemon does not, or the two cannot be told apart"
    );
    let mut initialize = uniji_protocol::daemon::initialize_as(
        Implementation::new("uniji-test", "0.0.0"),
        Profile::Trusted,
    );
    initialize_members(&mut initialize).insert("version".to_string(), json!(older));
    let params = serde_json::to_value(initialize).expect("serializes");
    plugin.request(method::INITIALIZE, params).await;
    let ResponsePayload::Result(_) = plugin.next_response().await else {
        panic!("the handshake must succeed");
    };
    plugin.subscribe(&[HookEvent::DaemonStart]).await;

    let HookEventNotification::DaemonStart { protocol_version } = plugin.next_hook().await else {
        panic!("DaemonStart must follow the subscription that asked for it");
    };
    assert_eq!(
        protocol_version,
        older.to_string(),
        "the version carried is the one agreed with this plugin"
    );
}

#[tokio::test]
async fn session_closed_reaches_a_subscriber_with_its_reason() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let mut plugin = Plugin::connect(&daemon).await;
    plugin.initialize(Profile::Trusted).await;
    plugin.subscribe(&[HookEvent::SessionEnd]).await;

    daemon.state.emit_lifecycle(Lifecycle::SessionClosed {
        session_id: "stub:1".to_string(),
        reason: CloseReason::AdapterExited,
    });

    assert_eq!(
        plugin.next_hook().await,
        HookEventNotification::SessionEnd {
            session_id: "stub:1".to_string(),
            reason: SessionCloseReason::AdapterExited,
        }
    );
}

#[tokio::test]
async fn an_archive_reaches_a_subscriber_with_what_became_of_the_tree() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let mut plugin = Plugin::connect(&daemon).await;
    plugin.initialize(Profile::Trusted).await;
    plugin.subscribe(&[HookEvent::PostArchive]).await;
    let archived = uniji_config::PostArchiveInput {
        envelope: turn_payload("end_turn").envelope,
        worktree: None,
        removal: uniji_config::TreeRemoval::NoTree,
        kept_because: None,
    };

    daemon
        .state
        .emit_lifecycle(Lifecycle::SessionArchived(Box::new(archived.clone())));

    assert_eq!(
        plugin.next_hook().await,
        HookEventNotification::PostArchive(Box::new(archived))
    );
}

/// The gate, over the real wire rather than through the dispatcher.
#[tokio::test]
async fn a_client_profile_is_refused_the_contribution_verb_over_the_socket() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let mut plugin = Plugin::connect(&daemon).await;
    plugin.initialize(Profile::Client).await;

    plugin
        .request(plugin::method::SUBSCRIBE_HOOKS, json!({"events": ["Stop"]}))
        .await;
    let ResponsePayload::Error(error) = plugin.next_response().await else {
        panic!("a client must not be able to subscribe to hooks");
    };
    assert_eq!(error.code, PLUGIN_PROFILE_REQUIRED);
}

#[tokio::test]
async fn a_client_profile_cannot_ask_for_a_persons_attention() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let mut plugin = Plugin::connect(&daemon).await;
    plugin.initialize(Profile::Client).await;
    let asked = json!({"session_id": "stub:1", "reason": "Look"});
    plugin
        .request(plugin::method::REQUEST_ATTENTION, asked)
        .await;
    let ResponsePayload::Error(error) = plugin.next_response().await else {
        panic!("a client must not file a session under Needs you");
    };
    assert_eq!(error.code, PLUGIN_PROFILE_REQUIRED);
}

#[tokio::test]
async fn asking_attention_for_a_session_that_is_gone_is_refused() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let mut plugin = Plugin::connect(&daemon).await;
    plugin.initialize(Profile::Trusted).await;
    let asked = json!({"session_id": "stub:gone", "reason": "Look"});
    plugin
        .request(plugin::method::REQUEST_ATTENTION, asked)
        .await;
    assert!(matches!(
        plugin.next_response().await,
        ResponsePayload::Error(_)
    ));
}

/// A spawned plugin's token pins it to `trusted`: holding it, it cannot connect
/// as `client`, and the refusal leaves it free to initialize as `trusted`.
#[tokio::test]
async fn a_plugin_holding_its_token_cannot_initialize_as_client() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let token = daemon.plugins.tokens.mint().expect("a token");
    let mut plugin = Plugin::connect(&daemon).await;

    let ResponsePayload::Error(error) = plugin.initialize_with_token(Profile::Client, &token).await
    else {
        panic!("a token holder must not initialize as client");
    };
    assert_eq!(error.code, error_code::INVALID_PARAMS);

    let ResponsePayload::Result(result) =
        plugin.initialize_with_token(Profile::Trusted, &token).await
    else {
        panic!("a token holder initializes as trusted");
    };
    let response: uniji_protocol::initialize::InitializeResponse =
        serde_json::from_value(result).expect("decodes");
    assert!(response.uniji().is_some());
}

/// An undecodable sibling reads `sh.uniji/initialize` as absent, profile included;
/// the token is read on its own, so its holder still cannot land on `client`.
#[tokio::test]
async fn a_token_beside_an_undecodable_member_still_pins_its_holder() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;

    let mut trusted = Plugin::connect(&daemon).await;
    let ResponsePayload::Result(_) =
        initialize_beside_a_bad_version(&daemon, &mut trusted, "trusted").await
    else {
        panic!("the profile is read alone, as the token is, so the holder lands on trusted");
    };
    let recorded = trusted.subscribe(&[HookEvent::Stop]).await;
    assert_eq!(
        recorded.events,
        [HookEvent::Stop],
        "a trusted-only verb is served"
    );

    let mut client = Plugin::connect(&daemon).await;
    let ResponsePayload::Error(error) =
        initialize_beside_a_bad_version(&daemon, &mut client, "client").await
    else {
        panic!("a token holder declaring client must not land on client");
    };
    assert_eq!(error.code, error_code::INVALID_PARAMS);
}

async fn initialize_beside_a_bad_version(
    daemon: &TestDaemon,
    plugin: &mut Plugin,
    profile: &str,
) -> ResponsePayload {
    let token = daemon.plugins.tokens.mint().expect("a token");
    let mut initialize = uniji_protocol::initialize::InitializeRequest::uniji_client(
        Implementation::new("uniji-test", "0.0.0"),
    );
    initialize
        .meta
        .get_or_insert_with(serde_json::Map::new)
        .insert(
            uniji_protocol::meta::key::INITIALIZE.to_string(),
            json!({"profile": profile, "version": "not-semver", "pluginToken": token}),
        );
    plugin
        .request(
            method::INITIALIZE,
            serde_json::to_value(initialize).expect("serializes"),
        )
        .await;
    plugin.next_response().await
}

#[tokio::test]
async fn a_token_this_daemon_never_handed_out_is_refused() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let mut plugin = Plugin::connect(&daemon).await;

    let ResponsePayload::Error(error) = plugin
        .initialize_with_token(Profile::Trusted, "not-a-minted-token")
        .await
    else {
        panic!("an unknown token must be refused");
    };
    assert_eq!(error.code, error_code::INVALID_PARAMS);
}

/// A plugin that stops reading its socket.
///
/// Two things have to hold, and the second is the one that matters. The wedged
/// plugin is dropped rather than held forever — and it costs *only itself*: a
/// healthy plugin keeps receiving throughout, and the emitting side never
/// blocked, which is what "fire-and-forget" has to mean in practice.
#[tokio::test]
async fn a_plugin_that_never_reads_is_dropped_and_costs_only_itself() {
    let daemon = start_daemon(Duration::from_millis(150)).await;

    let mut wedged = Plugin::connect(&daemon).await;
    wedged.initialize(Profile::Trusted).await;
    wedged.subscribe(&[HookEvent::Stop]).await;

    // Subscribed to a *different* event on purpose. A bystander that shared
    // `Stop` would be handed the same unread megabytes and wedge too —
    // which would make this test assert the opposite of what it claims.
    let mut healthy = Plugin::connect(&daemon).await;
    healthy.initialize(Profile::Trusted).await;
    healthy.subscribe(&[HookEvent::SessionEnd]).await;

    // `wedged` never reads again from here. Enough payload to fill the socket
    // buffer, so the daemon's write to it genuinely blocks rather than being
    // absorbed by the kernel.
    let bulky = Lifecycle::TurnEnded(Box::new(turn_payload(&"x".repeat(512 * 1024))));
    let emitted = std::time::Instant::now();
    for _ in 0..4 {
        daemon.state.emit_lifecycle(bulky.clone());
    }
    assert!(
        emitted.elapsed() < Duration::from_millis(100),
        "emitting a hook must never wait on a plugin"
    );

    // Nothing reads `wedged` until well past the bound — reading is exactly
    // what would un-wedge it. Only then drain, to EOF: a connection the daemon
    // had kept open would never produce one.
    tokio::time::sleep(Duration::from_millis(600)).await;
    let closed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match wedged.lines.next_line().await {
                // The buffered bytes draining, on the way to EOF.
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => return,
            }
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "a plugin that never reads must be dropped, not held open forever"
    );

    // ...and the bystander is untouched by any of it: still promoted, still
    // subscribed, still served.
    daemon.state.emit_lifecycle(Lifecycle::SessionClosed {
        session_id: "stub:1".to_string(),
        reason: CloseReason::AdapterExited,
    });
    let seen = tokio::time::timeout(Duration::from_secs(5), healthy.next_hook())
        .await
        .expect("one wedged plugin must not cost another its delivery");
    assert!(matches!(seen, HookEventNotification::SessionEnd { .. }));
}

async fn subscribing(events: Value) -> (Plugin, ResponsePayload, TestDaemon) {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let mut plugin = Plugin::connect(&daemon).await;
    plugin.initialize(Profile::Trusted).await;
    plugin
        .request(plugin::method::SUBSCRIBE_HOOKS, json!({ "events": events }))
        .await;
    let answered = plugin.next_response().await;
    (plugin, answered, daemon)
}

#[tokio::test]
async fn a_plugin_subscribes_and_is_told_what_was_recorded() {
    let (_plugin, answered, _daemon) = subscribing(json!(["Stop", "DaemonStart", "Stop"])).await;
    let ResponsePayload::Result(result) = answered else {
        panic!("a plugin's subscription must be accepted");
    };
    assert_eq!(result, json!({"events": ["DaemonStart", "Stop"]}));
}

#[tokio::test]
async fn subscribing_again_replaces_the_previous_set() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let mut plugin = Plugin::connect(&daemon).await;
    plugin.initialize(Profile::Trusted).await;
    plugin.subscribe(&[HookEvent::SessionStart]).await;
    plugin.subscribe(&[HookEvent::Stop]).await;

    daemon.state.emit_lifecycle(session_created());
    daemon.state.emit_lifecycle(turn_ended());

    assert_eq!(plugin.next_hook().await, turn_end());
}

#[tokio::test]
async fn an_unknown_hook_name_is_invalid_params_not_a_silent_no_op() {
    let (_plugin, answered, _daemon) = subscribing(json!(["turn.finished"])).await;
    let ResponsePayload::Error(error) = answered else {
        panic!("an unknown hook must be refused");
    };
    assert_eq!(error.code, error_code::INVALID_PARAMS);
}

#[tokio::test]
async fn daemon_started_follows_the_reply_that_accepted_it() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let mut plugin = Plugin::connect(&daemon).await;
    plugin.initialize(Profile::Trusted).await;
    plugin
        .request(
            plugin::method::SUBSCRIBE_HOOKS,
            json!({"events": ["DaemonStart"]}),
        )
        .await;
    let first = plugin.next_envelope().await.expect("connection is open");
    assert!(
        matches!(
            &first,
            Envelope::Response {
                payload: ResponsePayload::Result(_),
                ..
            }
        ),
        "got {first:?}"
    );
    let next = plugin.next_envelope().await.expect("connection is open");
    assert!(
        matches!(&next, Envelope::Notification { method, .. }
            if method == plugin::notification::HOOK_EVENT),
        "got {next:?}"
    );
}

#[tokio::test]
async fn a_refused_subscription_delivers_no_hook() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let mut client = Plugin::connect(&daemon).await;
    client.initialize(Profile::Client).await;
    client
        .request(
            plugin::method::SUBSCRIBE_HOOKS,
            json!({"events": ["DaemonStart", "Stop"]}),
        )
        .await;
    assert!(matches!(
        client.next_response().await,
        ResponsePayload::Error(_)
    ));

    daemon.state.emit_lifecycle(turn_ended());

    let quiet = tokio::time::timeout(Duration::from_millis(300), client.next_envelope()).await;
    assert!(quiet.is_err(), "got {quiet:?}");
}

#[tokio::test]
async fn a_contribution_verb_before_initialize_reports_the_handshake() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let mut plugin = Plugin::connect(&daemon).await;
    plugin
        .request(plugin::method::SUBSCRIBE_HOOKS, json!({"events": []}))
        .await;
    let ResponsePayload::Error(error) = plugin.next_response().await else {
        panic!("nothing is served before initialize");
    };
    assert_eq!(
        error,
        RpcError::initialize_required(plugin::method::SUBSCRIBE_HOOKS)
    );
}

async fn advertised(client: &mut Plugin, profile: Profile) -> Option<Value> {
    let params = serde_json::to_value(uniji_protocol::daemon::initialize_as(
        Implementation::new("uniji-test", "0.0.0"),
        profile,
    ))
    .expect("serializes");
    client.request(method::INITIALIZE, params).await;
    let ResponsePayload::Result(result) = client.next_response().await else {
        panic!("the handshake must succeed");
    };
    result["capabilities"]["_meta"]
        .get(uniji_plugins::PLUGINS_KEY)
        .cloned()
}

#[tokio::test]
async fn initialize_advertises_plugins() {
    let daemon = start_daemon(TRUSTED_WRITE_TIMEOUT).await;
    let mut client = Plugin::connect(&daemon).await;
    assert_eq!(
        advertised(&mut client, Profile::Client).await,
        Some(json!({}))
    );
}

#[tokio::test]
async fn a_daemon_without_the_extension_neither_advertises_nor_serves_plugins() {
    let daemon = start(TRUSTED_WRITE_TIMEOUT, false).await;
    for profile in [Profile::Client, Profile::Trusted] {
        let mut connection = Plugin::connect(&daemon).await;
        assert_eq!(advertised(&mut connection, profile).await, None);
        for name in [
            plugin::method::LIST_COMMANDS,
            plugin::method::INVOKE_COMMAND,
            plugin::method::SUBSCRIBE_HOOKS,
            plugin::method::REGISTER_COMMANDS,
            plugin::method::REGISTER_HOOKS,
            plugin::method::PUBLISH_ITEMS,
            plugin::method::INVOKE_CONTROL,
            LIST_PLUGINS,
        ] {
            connection.request(name, Value::Null).await;
            let ResponsePayload::Error(error) = connection.next_response().await else {
                panic!("{name} must be unknown");
            };
            assert_eq!(error.code, error_code::METHOD_NOT_FOUND, "{name}");
        }
    }
}

/// One approved plugin whose program writes the token it was handed and stays.
fn installed_in(dir: &std::path::Path) -> AgentPlugins {
    use std::os::unix::fs::PermissionsExt as _;

    let root = dir.join("agents/keeper");
    std::fs::create_dir_all(&root).expect("a folder");
    let manifest = json!({
        "$schema": "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json",
        "name": "keeper",
        "extensions": {"app.uniji": {"requires": "*", "process": {"command": "./run"}}},
    });
    std::fs::write(root.join("plugin.json"), manifest.to_string()).expect("writes");
    let script =
        "#!/bin/sh\necho \"$UNIJI_PLUGIN_TOKEN $$\" > given\nmv given told\nexec sleep 600\n";
    std::fs::write(root.join("run"), script).expect("writes");
    let executable = std::fs::Permissions::from_mode(0o755);
    std::fs::set_permissions(root.join("run"), executable).expect("is executable");
    let plugins = AgentPlugins::at(dir.join("agents"), dir.join("agents-data"))
        .of_daemon(dir.to_path_buf(), semver::Version::new(0, 3, 0));
    for plugin in plugins.read().installed {
        let approved = plugins.approvals().approve(&plugin, None);
        approved.expect("is kept");
    }
    plugins
}

#[tokio::test]
async fn a_plugins_process_starts_with_the_daemon_connects_and_stops_with_it() {
    let daemon = start_with(TRUSTED_WRITE_TIMEOUT, true, installed_in).await;
    let told = daemon
        .socket_path
        .with_file_name("agents")
        .join("keeper/told");
    let told = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(told) = std::fs::read_to_string(&told) {
                return told;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the process starts");
    let (token, pid) = told.trim().split_once(' ').expect("a token and an id");
    let pid = rustix::process::Pid::from_raw(pid.parse().expect("an id")).expect("an id");

    let mut plugin = Plugin::connect(&daemon).await;
    let answered = plugin.initialize_with_token(Profile::Trusted, token).await;
    assert!(
        matches!(answered, ResponsePayload::Result(_)),
        "{answered:?}"
    );
    plugin.request(LIST_PLUGINS, Value::Null).await;
    let ResponsePayload::Result(listed) = plugin.next_response().await else {
        panic!("the plugins are listed");
    };
    let listed: ListPluginsResponse = serde_json::from_value(listed).expect("decodes");
    assert_eq!(listed.plugins[0].folder, "keeper");
    assert_eq!(listed.plugins[0].state, PluginState::Running);

    daemon.state.extensions.stopped().await;
    assert!(
        rustix::process::test_kill_process(pid).is_err(),
        "it is gone"
    );
    assert!(
        plugin.next_envelope().await.is_none(),
        "its connection is closed"
    );
    let refused = Plugin::connect(&daemon)
        .await
        .initialize_with_token(Profile::Trusted, token)
        .await;
    assert!(
        matches!(refused, ResponsePayload::Error(_)),
        "its token is spent"
    );
}
