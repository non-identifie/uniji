//! What `initialize` advertises: capabilities, accounts, adapters, directories and session tools.

use super::*;

/// A client has to be able to tell *what this daemon is running* before
/// deciding whether to reuse it — that is the whole health check.
#[tokio::test]
async fn initialize_declares_a_baseline_prompt_delete_archive_titles_system_prompts_mcp_worktrees_and_marks()
 {
    let result = initialize_result_from(&test_state()).await;

    assert_eq!(
        result.capabilities.session_capabilities(),
        uniji_protocol::initialize::SessionCapabilities::new()
            .prompt(uniji_protocol::prompt::PromptCapabilities::default())
            .delete(uniji_protocol::initialize::SessionDeleteCapabilities::new())
            .archive(uniji_protocol::initialize::SessionArchiveCapabilities::new())
            .title(uniji_protocol::initialize::SessionTitleCapabilities::new())
            .options(uniji_protocol::initialize::SessionOptionsCapabilities::new())
            .fork(uniji_protocol::initialize::SessionForkCapabilities::new())
            .system_prompt(
                uniji_protocol::session::SessionSystemPromptCapabilities::new().mode(
                    uniji_protocol::session::SessionSystemPromptModeCapabilities::new().override_(
                        uniji_protocol::session::SessionSystemPromptOverrideCapabilities::new(),
                    ),
                ),
            )
            .mcp(
                uniji_protocol::session::McpCapabilities::new()
                    .stdio(uniji_protocol::session::McpStdioCapabilities::new())
                    .http(uniji_protocol::session::McpHttpCapabilities::new())
            )
            .additional_directories(
                uniji_protocol::session::SessionAdditionalDirectoriesCapabilities::new()
            )
            .with(key::WORKTREE)
            .with(key::SESSION_OPTIONS)
            .with(key::START_KEY)
            .with(key::PAGE)
            .with(key::ARCHIVE_FORCE)
            .with(key::GENERATE_TITLE)
            .with(key::PARENT)
            .with(key::ATTENTION)
            .with(key::PENDING_ARCHIVE)
            .with_marks(&[
                uniji_protocol::initialize::MarkKind::Pinned,
                uniji_protocol::initialize::MarkKind::SetAside
            ])
    );
    assert_eq!(
        serde_json::to_value(&result.capabilities).unwrap_or_default()["session"],
        json!({"prompt": {}, "delete": {}, "archive": {}, "title": {}, "options": {}, "fork": {}, "systemPrompt": {"mode": {"override": {}}}, "mcp": {"stdio": {}, "http": {}}, "additionalDirectories": {}, "_meta": {
            "sh.uniji/worktree": {},
            "sh.uniji/sessionOptions": {},
            "sh.uniji/startKey": {},
            "sh.uniji/page": {},
            "sh.uniji/archiveForce": {},
            "sh.uniji/generateTitle": {},
            "sh.uniji/parent": {},
            "sh.uniji/attention": {},
            "sh.uniji/pendingArchive": {},
            "sh.uniji/mark": {"marks": ["pinned", "set_aside"]},
        }})
    );
}

#[tokio::test]
async fn initialize_advertises_no_accounts() {
    let result = initialize_result_from(&test_state()).await;

    assert_eq!(result.capabilities.accounts(), None);
    assert_eq!(subscribed_topics(&result), ["sessions", "auth"]);
}

fn subscribed_topics(result: &uniji_protocol::initialize::InitializeResponse) -> Vec<String> {
    result
        .capabilities
        .subscriptions()
        .expect("the daemon serves `_sh.uniji/subscribe`")
        .topics
}

#[tokio::test]
async fn subscribing_to_accounts_is_refused_where_none_are_advertised() {
    let state = test_state();
    let mut promoted = None;
    initialize(&mut promoted, &state).await;

    let error = dispatch(
        method::SUBSCRIBE,
        json!({"topic": "accounts"}),
        &mut promoted,
        &state,
    )
    .await
    .expect_err("a topic this daemon does not serve is refused");
    assert_eq!(error.code, error_code::INVALID_PARAMS);
}

#[tokio::test]
async fn a_daemon_reading_usage_advertises_it_and_lists_it() {
    let state = test_state();
    let account = uniji_usage::source::fake::account("claude:openusage", "claude");
    crate::usage::serving(&state, vec![account.clone()]);
    let mut promoted = None;
    initialize(&mut promoted, &state).await;
    let result = initialize_result_from(&state).await;
    assert_eq!(
        serde_json::to_value(&result.capabilities).unwrap_or_default()["_meta"]
            [uniji_protocol::meta::key::ACCOUNTS],
        json!({"role": "usage"})
    );
    assert_eq!(subscribed_topics(&result), ["sessions", "auth", "accounts"]);
    let listed = dispatch(method::LIST_ACCOUNTS, json!(null), &mut promoted, &state)
        .await
        .expect("listed");
    assert_eq!(listed, json!({"accounts": [account], "seq": 1}));
    let subscribed = dispatch(
        method::SUBSCRIBE,
        json!({"topic": "accounts"}),
        &mut promoted,
        &state,
    )
    .await
    .expect("an advertised topic is served");
    assert_eq!(subscribed, json!({"topic": "accounts", "seq": 1}));
}

#[tokio::test]
async fn a_trusted_connection_neither_lists_accounts_nor_hears_of_them() {
    let state = test_state();
    crate::usage::serving(&state, Vec::new());
    let mut promoted = None;
    initialize_as(Profile::Trusted, &mut promoted, &state).await;

    for (name, params) in [
        (method::LIST_ACCOUNTS, json!(null)),
        (method::SUBSCRIBE, json!({"topic": "accounts"})),
    ] {
        let error = dispatch(name, params, &mut promoted, &state)
            .await
            .expect_err("withheld");
        assert_eq!(error.code, error_code::METHOD_NOT_GRANTED, "{name}");
    }
}

#[tokio::test]
async fn a_daemon_reading_no_usage_serves_no_account_list() {
    let state = test_state();
    let mut promoted = None;
    initialize(&mut promoted, &state).await;

    let error = dispatch(method::LIST_ACCOUNTS, json!(null), &mut promoted, &state)
        .await
        .expect_err("not served");
    assert_eq!(error.code, error_code::METHOD_NOT_FOUND);
}

#[tokio::test]
async fn only_a_subscriber_hears_of_accounts_and_hears_of_everything_else_too() {
    let state = test_state();
    let usage = |at| {
        let mut account = uniji_usage::source::fake::account("claude:openusage", "claude");
        account.observed_at = at;
        vec![account]
    };
    crate::usage::serving(&state, usage(1));
    let mut wire = Wire::open(&state).await;

    crate::usage::serving(&state, usage(2));
    assert_eq!(
        heard(&mut wire, &state).await,
        [notification::SESSION_DELETED, "server/on_no_topic"],
        "a session not active on the connection is heard of only on the list"
    );

    let reply = ask(
        &mut wire,
        2,
        method::SUBSCRIBE,
        json!({"topic": "accounts"}),
    )
    .await;
    assert_eq!(reply["result"]["seq"], 2);
    crate::usage::serving(&state, usage(3));
    assert_eq!(
        heard(&mut wire, &state).await,
        [
            notification::ACCOUNT_CHANGED,
            notification::SESSION_DELETED,
            "server/on_no_topic"
        ],
        "the topic narrows none of the others"
    );
}

#[tokio::test]
async fn initialize_advertises_the_declared_adapters() {
    let (state, _events) = crate::testing::harness_with_specs(
        vec![("claude".to_string(), crate::testing::failing_runner())],
        vec![uniji_protocol::initialize::AdvertisedAgent::new(
            "claude",
            "npx -y some-adapter",
        )],
    );

    let result = initialize_result_from(&state).await;

    let adapters = result.capabilities.adapters();
    assert_eq!(adapters.len(), 1);
    assert_eq!(adapters[0].name, "claude");
    assert_eq!(adapters[0].command, "npx -y some-adapter");
}

#[tokio::test]
async fn the_daemon_is_its_one_backend_and_names_itself_on_each_agent() {
    let (state, _events) = crate::testing::harness_with_specs(
        vec![("claude".to_string(), crate::testing::failing_runner())],
        vec![uniji_protocol::initialize::AdvertisedAgent::new(
            "claude",
            "npx -y some-adapter",
        )],
    );
    let daemon = crate::backend::DaemonBackend::new(state);
    assert_eq!(
        uniji_server::features::check_backend("uniji", &daemon).await,
        Ok(())
    );
}

#[tokio::test]
async fn adapter_list_answers_the_declared_adapters() {
    let declared = vec![uniji_protocol::initialize::AdvertisedAgent::new(
        "claude",
        "npx -y some-adapter",
    )];
    let (state, _events) = crate::testing::harness_with_specs(
        vec![("claude".to_string(), crate::testing::failing_runner())],
        declared.clone(),
    );

    let result = initialize_result_from(&state).await;
    assert!(result.capabilities.adapter_list());
    let listed = handle_request(ClientRequest::ListAgents, &state)
        .await
        .expect("lists");
    let listed: uniji_protocol::session::AgentList =
        serde_json::from_value(listed).expect("decodes");
    let named_for_the_daemon: Vec<_> = declared
        .into_iter()
        .map(|mut agent| {
            agent.backend = Some(state.own_id.clone());
            agent
        })
        .collect();

    assert_eq!(listed.agents, named_for_the_daemon);
}

#[tokio::test]
async fn initialize_advertises_session_options() {
    let result = initialize_result_for_test().await;
    assert_eq!(
        result.capabilities.session_options(),
        uniji_protocol::initialize::SessionOptionsSupport {
            preview: true,
            starting_values: true
        }
    );
}

#[tokio::test]
async fn initialize_advertises_directories() {
    let result = initialize_result_for_test().await;
    assert!(result.capabilities.directories());
}

#[tokio::test]
async fn initialize_advertises_the_directory_a_cwdless_session_runs_in() {
    let result = initialize_result_for_test().await;
    let expected = std::fs::canonicalize(std::env::current_dir().expect("cwd")).expect("canonical");
    assert_eq!(
        result
            .capabilities
            .default_cwd()
            .map(std::path::PathBuf::from),
        Some(expected)
    );
}

#[tokio::test]
async fn initialize_declares_push() {
    let result = initialize_result_for_test().await;
    assert_eq!(result.capabilities.push(), Some(crate::push::capability()));
}

#[tokio::test]
async fn initialize_declares_shutdown_and_reload() {
    let result = initialize_result_for_test().await;
    let meta = result
        .capabilities
        .meta
        .expect("the daemon's own capabilities");
    assert!(meta.contains_key(uniji_protocol::daemon::key::SHUTDOWN));
    assert!(meta.contains_key(uniji_protocol::daemon::key::RELOAD_AGENTS));
}

#[tokio::test]
async fn discovering_servers_is_declared_and_answered_only_with_the_builds_look() {
    use uniji_protocol::daemon::{
        DaemonRequest, DiscoverServersResponse, DiscoveredServer, key, method,
    };

    let state = test_state();
    let declares = |result: InitializeResponse| {
        result
            .capabilities
            .meta
            .is_some_and(|meta| meta.contains_key(key::DISCOVER_SERVERS))
    };
    assert!(!declares(initialize_result_from(&state).await));
    let refused = crate::ipc::handle_daemon_request(DaemonRequest::DiscoverServers, &state)
        .await
        .expect_err("no look to run");
    assert_eq!(
        refused,
        RpcError::method_not_found(method::DISCOVER_SERVERS)
    );

    let found = DiscoveredServer {
        kind: "sample".to_string(),
        address: Some("http://127.0.0.1:8080".to_string()),
        command: "uniji server add --kind sample --address http://127.0.0.1:8080 --relay"
            .to_string(),
    };
    let answered = found.clone();
    assert!(
        state
            .relays
            .discover_with(crate::discover::Discoverer::new(move || vec![
                answered.clone()
            ]))
    );
    assert!(declares(initialize_result_from(&state).await));
    let answer = crate::ipc::handle_daemon_request(DaemonRequest::DiscoverServers, &state)
        .await
        .expect("answered");
    assert_eq!(
        serde_json::from_value::<DiscoverServersResponse>(answer).expect("decodes"),
        DiscoverServersResponse {
            servers: vec![found]
        }
    );
}

#[tokio::test]
async fn the_daemon_advertises_session_tools() {
    let result = initialize_result_for_test().await;
    assert!(
        result
            .capabilities
            .meta
            .as_ref()
            .is_some_and(|meta| meta.contains_key(uniji_protocol::daemon::key::SESSION_TOOLS))
    );
}

#[tokio::test]
async fn a_server_turned_off_is_not_advertised() {
    let state = test_state();
    state.extensions.turn_off(std::collections::BTreeSet::from([
        "uniji".to_string(),
        "other".to_string(),
    ]));
    state.extensions.link(vec![Arc::new(
        crate::extension::stub::StubExtension::serving("other"),
    )]);
    let advertised = initialize_result_from(&state)
        .await
        .capabilities
        .meta
        .expect("capabilities");
    assert!(!advertised.contains_key(uniji_protocol::daemon::key::SESSION_TOOLS));
    assert!(!advertised.contains_key(crate::extension::stub::CAPABILITY));
    assert!(
        state
            .extensions
            .owner(crate::extension::stub::FOLLOWED)
            .is_none()
    );
    state.extensions.mount(vec![crate::mcp_http::HttpMount {
        server: "other",
        path: "/mcp/other",
        tokens: state.extensions.session_tokens().clone(),
        open: Arc::new(|_| Box::pin(async { anyhow::bail!("not reached") })),
    }]);
    assert!(state.extensions.mounts().is_none());
}

#[tokio::test]
async fn a_server_turned_off_still_follows_the_sessions_lifecycle() {
    let state = test_state();
    state
        .extensions
        .turn_off(std::collections::BTreeSet::from(["other".to_string()]));
    let stub = Arc::new(crate::extension::stub::StubExtension::serving("other"));
    state.extensions.link(vec![stub.clone()]);
    state
        .extensions
        .serve_at(std::path::PathBuf::from("/tmp/uniji-extension.sock"));
    let (from, to) = ("stub:1:a".to_string(), "stub:1:b".to_string());

    state.extensions.forked(&from, &to, 4).await;
    state.extensions.rewound(&from, 2).await;
    state.extensions.closed(&to).await;
    state.extensions.deleted(&to).await;

    assert_eq!(
        stub.calls(),
        [
            format!("forked {from} {to} 4"),
            format!("rewound {from} 2"),
            format!("closed {to}"),
            format!("deleted {to}"),
        ]
    );
    assert!(
        state
            .extensions
            .owner(crate::extension::stub::FOLLOWED)
            .is_none()
    );
    assert_eq!(state.extensions.capabilities().count(), 0);
    let (servers, _pending) = state.extensions.session_servers("stub", false);
    assert!(
        servers
            .iter()
            .all(|server| !matches!(server, agent_client_protocol::v1::schema::McpServer::Stdio(stdio) if stdio.name == "other")),
        "{servers:?}"
    );
}

#[tokio::test]
async fn turning_the_session_tools_off_drops_the_tokens_agents_still_hold() {
    let state = test_state();
    let tokens = state.extensions.session_tokens();
    let held = tokens.mint().expect("mints");
    tokens.bind(&held, "stub:1:a".to_string());

    state
        .extensions
        .turn_off(std::collections::BTreeSet::from(["other".to_string()]));
    state.extensions.revoke_tokens_turned_off();
    assert!(tokens.session(&held).is_some());

    let state = test_state();
    let tokens = state.extensions.session_tokens();
    let held = tokens.mint().expect("mints");
    tokens.bind(&held, "stub:1:a".to_string());
    state
        .extensions
        .turn_off(std::collections::BTreeSet::from(["uniji".to_string()]));
    assert!(
        tokens.session(&held).is_some(),
        "kept until the start holds"
    );
    state.extensions.revoke_tokens_turned_off();
    assert_eq!(tokens.session(&held), None);
}

#[tokio::test]
async fn the_handshake_advertises_what_this_build_serves() {
    let result = initialize_result_for_test().await;
    assert_eq!(
        result.capabilities.upload(),
        Some(uniji_protocol::initialize::UploadCapability {
            max_size: uniji_server::upload::MAX_UPLOAD
        })
    );
    assert_eq!(
        result.capabilities.fetch(),
        Some(
            uniji_protocol::initialize::FetchCapability::links(crate::media::MAX_FETCH)
                .with_paths()
        )
    );
    assert_eq!(
        result.uniji().map(|uniji| uniji.version),
        Some(uniji_protocol::initialize::protocol_version()),
        "the widening rides the capability, not the version"
    );
}
