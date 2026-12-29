//! Drives the command registry over a real Unix socket: a plugin registers verbs, an
//! ordinary *client* sees them, invoking one reaches the owning plugin, and the
//! plugin acts through the same session verbs the client uses.
//!
//! Two connections throughout, on purpose. The reach rule is that plugin output
//! renders on every client, and a test where the plugin was also the observer
//! would pass just as well against a registry the daemon never put on the wire.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::Result;
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::OwnedReadHalf;
use tokio::sync::Mutex;

use uniji_daemon::adapter::{AdapterCtx, AdapterRegistry, AdapterRunner};
use uniji_daemon::agent_plugins::AgentPlugins;
use uniji_daemon::config::SessionConfig;
use uniji_daemon::ipc;
use uniji_daemon::state::{DaemonCommand, LabelOrigin, SessionEntry, SharedState};
use uniji_plugins::PluginExtension;
use uniji_plugins::wire::{
    self as plugin, CommandInvokedNotification, CommandsChangedNotification, ListCommandsResponse,
    RegisterCommandsResponse, RegisteredCommand,
};
use uniji_protocol::daemon::Profile;
use uniji_protocol::{
    Envelope, RequestId, ResponsePayload, error_code,
    event::Event,
    initialize::Implementation,
    method, notification,
    session::{SessionChangedNotification, SessionInfo, SessionInfoMeta, SessionState},
};

fn stand_in_entry(label: String, label_n: u64, adapter: String, generation: u64) -> SessionEntry {
    SessionEntry {
        last_prompt_at: None,
        label_origin: LabelOrigin::Ordinal,
        title_requests: uniji_daemon::state::TitleRequests::default(),
        label,
        label_n,
        adapter,
        generation,
        created_at: 0,
        acp_session_id: None,
        cwd: None,
        repo: None,
        worktree: None,
        source_worktree: None,
        errored: false,
        prompt_tx: None,
        binding: Arc::new(Mutex::new(())),
        admission: Arc::default(),
        turn: None,
        transcript: Arc::new(uniji_daemon::session_file::Transcript::held(Vec::new())),
        last_activity_at: None,
        last_error: None,
        config: SessionConfig::default(),
        config_handle: None,
        steer_handle: None,
        prompt_capabilities: None,
        forks: false,
        system_prompt: None,
        system_prompt_offer: None,
        client_setup: uniji_daemon::client_setup::ClientSetup::default(),
        setup_offer: uniji_protocol::session::SetupOffer::default(),
        started_with_config: false,
        archived_at: None,
        usage: None,
        available_commands: Vec::new(),
        async_tasks: uniji_daemon::air_tasks::AsyncTasks::default(),
        prompt_suggestions: uniji_daemon::air_suggestions::Predicted::default(),
        agent_cursors: uniji_daemon::agent_cursors::AgentCursors::default(),
        message_hops: 0,
        unread_since: None,
        pending_context_lost: None,
        pending_worktree_recut: None,
        pending_worktree_unrestored: None,
        mark: uniji_protocol::session::SessionMark::Unmarked,
        pending_archive: None,
        archive_arm: 0,
        attention: uniji_daemon::attention::Attention::Quiet,
        finish_notice: None,
        notify: true,
        scripted: false,
        unattended: false,
        parent: None,
        origin: None,
        inherits_through: None,
        unfinished_turn: None,
    }
}

/// An adapter stand-in that answers `new_session` by putting a session in the
/// session list and announcing it.
///
/// That is the whole of what this file needs an adapter for: the round trip
/// under test ends in an effect a *client* can observe, and the ACP half of
/// making one — the connection, the turn loop, the transcript — is covered
/// against a real in-process agent elsewhere. Nothing here depends on it.
fn session_list_runner() -> AdapterRunner {
    Arc::new(|ctx: AdapterCtx| {
        let AdapterCtx {
            name,
            generation,
            mut cmd_rx,
            state,
            ready,
            ..
        } = ctx;
        Box::pin(async move {
            // A session request blocks on this, so a runner that never signals
            // never serves one.
            ready.ready();
            while let Some(command) = cmd_rx.recv().await {
                match command {
                    DaemonCommand::NewSession { reply, .. } => {
                        let label_n = state.next_label.fetch_add(1, Ordering::SeqCst);
                        let session_id = format!("{name}:{generation}:{label_n}");
                        let summary = SessionInfo {
                            id: session_id.clone(),
                            title: format!("Session {label_n}"),
                            cwd: None,
                            updated_at: None,
                            additional_directories: Vec::new(),
                            archived: None,
                            uniji: SessionInfoMeta {
                                adapter: name.clone(),
                                created_at: 0,
                                state: Some(SessionState::Idle),
                                last_error: None,
                                headline: None,
                                capabilities:
                                    uniji_protocol::session::SessionInfoCapabilities::default(),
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
                        };
                        state.sessions.lock().await.insert(
                            session_id.clone(),
                            stand_in_entry(
                                summary.title.clone(),
                                label_n,
                                name.clone(),
                                generation,
                            ),
                        );
                        state.publish(Event::SessionChanged(SessionChangedNotification {
                            session: summary,
                        }));
                        let _ = reply.send(Ok(session_id.into()));
                    }
                    DaemonCommand::ResumeSession { reply, .. } => {
                        let _ = reply.send(Err(uniji_protocol::RpcError::unreachable(
                            "this stand-in does not resume",
                        )));
                    }
                    DaemonCommand::Auth(_)
                    | DaemonCommand::ResumeHost { .. }
                    | DaemonCommand::CloseAcpSession { .. }
                    | DaemonCommand::DeleteAcpSession { .. }
                    | DaemonCommand::ArchiveAcpSession { .. }
                    | DaemonCommand::UnarchiveAcpSession { .. }
                    | DaemonCommand::ForkSession { .. }
                    | DaemonCommand::SessionOptions { .. }
                    | DaemonCommand::BindOffer { .. }
                    | DaemonCommand::RebindRewound { .. } => {}
                }
            }
            Ok(())
        }) as BoxFuture<'static, Result<()>>
    })
}

struct TestDaemon {
    socket_path: std::path::PathBuf,
    _dir: tempfile::TempDir,
}

async fn start_daemon() -> TestDaemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let socket_path = dir.path().join("uniji.sock");
    let sessions_dir = dir.path().join("sessions");
    tokio::fs::create_dir_all(&sessions_dir)
        .await
        .expect("sessions dir");

    let state = SharedState::new(uniji_daemon::state::Parts::new(
        sessions_dir,
        // An adapter that actually mints sessions, so the round trip ends in an
        // observable effect rather than an accepted request.
        AdapterRegistry::new(vec![("stub".to_string(), session_list_runner())])
            .expect("registry builds"),
        Vec::new(),
        uniji_daemon::push::Push::new(
            std::path::PathBuf::from("/nonexistent/push.json"),
            uniji_daemon::push::Timings::default(),
        ),
        semver::Version::new(0, 1, 0),
    ));

    state
        .extensions
        .link(vec![PluginExtension::new(&AgentPlugins::default())]);

    let serve_path = socket_path.clone();
    tokio::spawn(async move {
        let _ = ipc::serve(serve_path, state).await;
    });

    for _ in 0..100 {
        if UnixStream::connect(&socket_path).await.is_ok() {
            return TestDaemon {
                socket_path,
                _dir: dir,
            };
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("daemon did not bind in time");
}

struct Peer {
    lines: Lines<BufReader<OwnedReadHalf>>,
    write_half: tokio::net::unix::OwnedWriteHalf,
    next_id: i64,
}

impl Peer {
    async fn connect(daemon: &TestDaemon, profile: Profile) -> Self {
        let stream = UnixStream::connect(&daemon.socket_path)
            .await
            .expect("connects");
        let (read_half, write_half) = stream.into_split();
        let mut peer = Self {
            lines: BufReader::new(read_half).lines(),
            write_half,
            next_id: 1,
        };
        let params = serde_json::to_value(uniji_protocol::daemon::initialize_as(
            Implementation::new("uniji-test", "0.0.0"),
            profile,
        ))
        .expect("serializes");
        peer.request(method::INITIALIZE, params).await;
        let ResponsePayload::Result(_) = peer.next_response().await else {
            panic!("the handshake must succeed");
        };
        peer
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

    async fn next_envelope(&mut self) -> Envelope {
        let line = tokio::time::timeout(Duration::from_secs(5), self.lines.next_line())
            .await
            .expect("the daemon answered in time")
            .expect("reads")
            .expect("the connection is open");
        serde_json::from_str(&line).expect("the daemon speaks the Uniji protocol")
    }

    /// The next response, skipping notifications that overtake it.
    async fn next_response(&mut self) -> ResponsePayload {
        loop {
            if let Envelope::Response { payload, .. } = self.next_envelope().await {
                return payload;
            }
        }
    }

    async fn call(&mut self, method: &str, params: Value) -> Value {
        self.request(method, params).await;
        match self.next_response().await {
            ResponsePayload::Result(result) => result,
            ResponsePayload::Error(error) => panic!("{method} failed: {error}"),
            other => panic!("unknown payload: {other:?}"),
        }
    }

    /// The next notification with this method, skipping everything else.
    async fn next_notification(&mut self, wanted: &str) -> Value {
        loop {
            if let Envelope::Notification { method, params } = self.next_envelope().await
                && method == wanted
            {
                return params.expect("a notification carries params");
            }
        }
    }

    async fn register(&mut self, plugin: &str, commands: Value) -> RegisterCommandsResponse {
        let result = self
            .call(
                plugin::method::REGISTER_COMMANDS,
                json!({"plugin": plugin, "commands": commands}),
            )
            .await;
        serde_json::from_value(result).expect("decodes")
    }

    async fn list_commands(&mut self) -> Vec<RegisteredCommand> {
        let result = self.call(plugin::method::LIST_COMMANDS, Value::Null).await;
        serde_json::from_value::<ListCommandsResponse>(result)
            .expect("decodes")
            .commands
    }

    async fn next_registry(&mut self) -> Vec<RegisteredCommand> {
        let params = self
            .next_notification(plugin::notification::COMMANDS_CHANGED)
            .await;
        serde_json::from_value::<CommandsChangedNotification>(params)
            .expect("decodes")
            .commands
    }

    async fn next_invocation(&mut self) -> CommandInvokedNotification {
        let params = self
            .next_notification(plugin::notification::COMMAND_INVOKED)
            .await;
        serde_json::from_value(params).expect("decodes")
    }
}

fn recap_commands() -> Value {
    json!([{"name": "summarize", "description": "recap the session"}])
}

/// A client learns what plugins offer **through the protocol** — the whole
/// point of the registry being a wire-level fact rather than something a
/// composer knows locally.
#[tokio::test]
async fn a_client_lists_the_commands_a_plugin_registered() {
    let daemon = start_daemon().await;
    let mut plugin = Peer::connect(&daemon, Profile::Trusted).await;
    let recorded = plugin.register("recap", recap_commands()).await;
    assert_eq!(recorded.commands.len(), 1);
    assert_eq!(recorded.commands[0].invoke_as, "summarize");

    let mut client = Peer::connect(&daemon, Profile::Client).await;
    let listed = client.list_commands().await;

    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].plugin, "recap");
    assert_eq!(listed[0].command, "summarize");
    assert_eq!(listed[0].invoke_as, "summarize");
    assert_eq!(listed[0].description, "recap the session");
}

/// The round trip, end to end: the client invokes, the daemon routes to the
/// owning plugin, and the plugin **acts through the same session verbs a client
/// uses** — which is what the invoking client then observes, on the ordinary
/// event stream. Nothing here is a command-specific reply path; there isn't one.
#[tokio::test]
async fn invoking_a_command_reaches_its_plugin_which_acts_through_the_session_verbs() {
    let daemon = start_daemon().await;
    let mut plugin = Peer::connect(&daemon, Profile::Trusted).await;
    plugin.register("recap", recap_commands()).await;

    let mut client = Peer::connect(&daemon, Profile::Client).await;
    client
        .call(
            plugin::method::INVOKE_COMMAND,
            json!({"name": "summarize", "args": "last 3 turns"}),
        )
        .await;

    let invocation = plugin.next_invocation().await;
    assert_eq!(invocation.command, "summarize");
    assert_eq!(invocation.args, "last 3 turns");
    assert_eq!(
        invocation.session_id, None,
        "a composer with no session open sends none"
    );

    // The plugin acts. `new_session` is an ordinary client verb, called on the
    // plugin's own connection — a plugin is a privileged consumer, not a
    // different protocol.
    plugin
        .call(
            method::NEW_SESSION,
            json!({"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}),
        )
        .await;

    // ...and the effect is visible to the client that asked, through the
    // session list, with no plugin-specific channel anywhere between them.
    let created = client
        .next_notification(notification::SESSION_CHANGED)
        .await;
    assert_eq!(
        created["session"]["_meta"]["sh.uniji/session"]["agent"],
        "stub"
    );
}

/// The session the composer was in reaches the plugin: a command acting on
/// "this session" has no other way to learn which one that is.
#[tokio::test]
async fn an_invocation_carries_the_session_the_composer_was_in() {
    let daemon = start_daemon().await;
    let mut plugin = Peer::connect(&daemon, Profile::Trusted).await;
    plugin.register("recap", recap_commands()).await;

    let mut client = Peer::connect(&daemon, Profile::Client).await;
    let created = client
        .call(
            method::NEW_SESSION,
            json!({"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}),
        )
        .await;
    let session_id = created["sessionId"].as_str().expect("an id").to_string();

    client
        .call(
            plugin::method::INVOKE_COMMAND,
            json!({"name": "summarize", "session_id": session_id}),
        )
        .await;

    let invocation = plugin.next_invocation().await;
    assert_eq!(invocation.session_id.as_deref(), Some(session_id.as_str()));
    assert_eq!(invocation.args, "", "no arguments is an empty tail");
}

/// Registration reaching a client that was **already connected** — the half
/// that makes a composer usable at all, since a plugin registering after a
/// client connected is the ordinary case rather than the exception.
#[tokio::test]
async fn a_registration_reaches_an_already_connected_client_without_a_reconnect() {
    let daemon = start_daemon().await;
    let mut client = Peer::connect(&daemon, Profile::Client).await;
    assert!(
        client.list_commands().await.is_empty(),
        "nothing is registered yet"
    );

    let mut plugin = Peer::connect(&daemon, Profile::Trusted).await;
    plugin.register("recap", recap_commands()).await;

    let pushed = client.next_registry().await;
    assert_eq!(pushed.len(), 1);
    assert_eq!(pushed[0].invoke_as, "summarize");
}

/// ...and so does deregistration, which is not a verb: the plugin's connection
/// ending *is* the deregistration.
#[tokio::test]
async fn a_plugin_that_exits_is_no_longer_offered_and_the_client_is_told() {
    let daemon = start_daemon().await;
    let mut plugin = Peer::connect(&daemon, Profile::Trusted).await;
    plugin.register("recap", recap_commands()).await;

    let mut client = Peer::connect(&daemon, Profile::Client).await;
    assert_eq!(client.list_commands().await.len(), 1);

    drop(plugin);

    assert!(
        client.next_registry().await.is_empty(),
        "a command whose plugin has gone must not stay on offer"
    );
    assert_eq!(
        client.list_commands().await,
        [] as [uniji_plugins::wire::RegisteredCommand; 0]
    );

    // ...and invoking it now says so, rather than accepting an invocation
    // nothing will ever run.
    client
        .request(plugin::method::INVOKE_COMMAND, json!({"name": "summarize"}))
        .await;
    let ResponsePayload::Error(error) = client.next_response().await else {
        panic!("a command with no plugin behind it must be refused");
    };
    assert_eq!(error.code, uniji_plugins::wire::UNKNOWN_COMMAND);
}

/// The collision rule, over the wire. Neither plugin keeps the bare alias, and
/// the qualified names both work.
#[tokio::test]
async fn two_plugins_claiming_one_name_are_both_offered_qualified() {
    let daemon = start_daemon().await;
    let mut alpha = Peer::connect(&daemon, Profile::Trusted).await;
    alpha.register("alpha", recap_commands()).await;
    let mut beta = Peer::connect(&daemon, Profile::Trusted).await;
    let recorded = beta.register("beta", recap_commands()).await;
    assert_eq!(
        recorded.commands[0].invoke_as, "beta:summarize",
        "a plugin is told when its bare name was taken by a collision"
    );

    let mut client = Peer::connect(&daemon, Profile::Client).await;
    let listed: Vec<String> = client
        .list_commands()
        .await
        .into_iter()
        .map(|command| command.invoke_as)
        .collect();
    assert_eq!(listed, ["alpha:summarize", "beta:summarize"]);

    // The bare name resolves to neither, and says what it could have meant.
    client
        .request(plugin::method::INVOKE_COMMAND, json!({"name": "summarize"}))
        .await;
    let ResponsePayload::Error(error) = client.next_response().await else {
        panic!("a contested bare name must not pick a winner");
    };
    assert_eq!(error.code, uniji_plugins::wire::AMBIGUOUS_COMMAND);
    assert_eq!(
        error.data.expect("candidates are carried")["candidates"],
        json!(["alpha:summarize", "beta:summarize"])
    );

    // The qualified one reaches exactly the plugin it names.
    client
        .call(
            plugin::method::INVOKE_COMMAND,
            json!({"name": "beta:summarize"}),
        )
        .await;
    assert_eq!(
        beta.next_invocation().await.command,
        "summarize",
        "the plugin receives the name it registered, not the daemon's way of addressing it"
    );
}

/// The gate, over the real wire: contributing takes the `trusted`
/// profile, and a `client` calling a contribution verb is refused rather than
/// served.
#[tokio::test]
async fn a_client_profile_cannot_register_commands() {
    let daemon = start_daemon().await;
    let mut client = Peer::connect(&daemon, Profile::Client).await;

    client
        .request(
            plugin::method::REGISTER_COMMANDS,
            json!({"plugin": "recap", "commands": recap_commands()}),
        )
        .await;
    let ResponsePayload::Error(error) = client.next_response().await else {
        panic!("a client must not be able to contribute commands");
    };
    assert_eq!(error.code, uniji_plugins::wire::PLUGIN_PROFILE_REQUIRED);
}

/// A name that would make the qualified form ambiguous is refused at
/// registration, where the plugin author can still act on it.
#[tokio::test]
async fn a_command_name_carrying_the_separator_is_refused() {
    let daemon = start_daemon().await;
    let mut plugin = Peer::connect(&daemon, Profile::Trusted).await;

    plugin
        .request(
            plugin::method::REGISTER_COMMANDS,
            json!({"plugin": "recap", "commands": [{"name": "a:b"}]}),
        )
        .await;
    let ResponsePayload::Error(error) = plugin.next_response().await else {
        panic!("a separator in a command name must be refused");
    };
    assert_eq!(error.code, error_code::INVALID_PARAMS);
}

async fn registration_refusal(commands: Value) -> i64 {
    let daemon = start_daemon().await;
    let mut plugin = Peer::connect(&daemon, Profile::Trusted).await;
    plugin
        .request(
            plugin::method::REGISTER_COMMANDS,
            json!({"plugin": "recap", "commands": commands}),
        )
        .await;
    let ResponsePayload::Error(error) = plugin.next_response().await else {
        panic!("the registration must be refused");
    };
    assert!(
        plugin.list_commands().await.is_empty(),
        "nothing is recorded"
    );
    error.code
}

#[tokio::test]
async fn a_registration_over_the_command_limit_is_refused() {
    let commands: Vec<Value> = (0..=uniji_plugins::commands::MAX_COMMANDS)
        .map(|n| json!({"name": format!("c{n}")}))
        .collect();
    assert_eq!(
        registration_refusal(Value::Array(commands)).await,
        error_code::INVALID_PARAMS
    );
}

#[tokio::test]
async fn an_over_long_command_name_is_refused() {
    let name = "n".repeat(uniji_plugins::commands::MAX_NAME_CHARS + 1);
    assert_eq!(
        registration_refusal(json!([{"name": name}])).await,
        error_code::INVALID_PARAMS
    );
}

#[tokio::test]
async fn an_over_long_description_is_refused() {
    let description = "d".repeat(uniji_plugins::commands::MAX_DESCRIPTION_CHARS + 1);
    assert_eq!(
        registration_refusal(json!([{"name": "summarize", "description": description}])).await,
        error_code::INVALID_PARAMS
    );
}

#[tokio::test]
async fn a_registration_at_every_limit_is_accepted() {
    let daemon = start_daemon().await;
    let mut plugin = Peer::connect(&daemon, Profile::Trusted).await;
    let commands: Vec<Value> = (0..uniji_plugins::commands::MAX_COMMANDS)
        .map(|n| {
            json!({
                "name": format!("{n:0>width$}", width = uniji_plugins::commands::MAX_NAME_CHARS),
                "description": "d".repeat(uniji_plugins::commands::MAX_DESCRIPTION_CHARS),
            })
        })
        .collect();
    let registered = plugin.register("recap", Value::Array(commands)).await;
    assert_eq!(
        registered.commands.len(),
        uniji_plugins::commands::MAX_COMMANDS
    );
}
