//! uniji-paseo served through `uniji-server`, end to end.

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Arc;
    use uniji_protocol::initialize::AgentCapabilitiesExt;
    use uniji_protocol::initialize::CapabilitiesExt;
    use uniji_protocol::initialize::InitializeResponseExt;

    use futures::StreamExt;
    use insta::assert_json_snapshot;
    use serde_json::{Value, json};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc;
    use uniji_protocol::envelope::{Envelope, RequestId, RpcError, error_code};
    use uniji_protocol::event::Event;
    use uniji_protocol::initialize::SessionCapabilitiesExt;
    use uniji_protocol::initialize::{
        AccountsCapability, AdvertisedAgent, FetchCapability, InitializeResponse, protocol_version,
    };
    use uniji_protocol::method;
    use uniji_protocol::notification::SESSION_UPDATE;
    use uniji_server::backend::Numbered;
    use uniji_server::serve::{EVENT_BACKLOG, connection, dispatch, websocket_config};

    use crate::backend;
    use crate::fixtures::{initialize_params, paseo_listing_one_agent};
    use crate::hub::Hub;
    use crate::snapshot;
    use crate::upstream::{Features, ServerInfo, fake};
    use uniji_server::upload::MAX_UPLOAD;

    fn initialize(
        params: Value,
        adapters: &[AdvertisedAgent],
        accounts: bool,
    ) -> Result<InitializeResponse, RpcError> {
        uniji_server::serve::initialize(
            params,
            backend::implementation(),
            backend::capabilities(),
            adapters,
            accounts,
        )
    }

    fn initialize_bare() -> InitializeResponse {
        initialize(initialize_params(), &[], false).expect("initialize succeeds")
    }

    async fn initialize_from(features: Features) -> (InitializeResponse, Vec<String>) {
        let (upstream, requested) = fake(paseo_listing_one_agent);
        let info = ServerInfo {
            features,
            ..ServerInfo::default()
        };
        let hub = Hub::start(upstream, info).await.expect("started");
        let _client = hub.connected();
        let reading = tokio::spawn(Arc::clone(&hub).read_accounts());
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        reading.abort();
        let result = initialize(
            initialize_params(),
            &hub.adapters().await,
            hub.advertises_accounts(),
        )
        .expect("initialize succeeds");
        let requested = requested.lock().expect("unpoisoned").clone();
        (result, requested)
    }

    #[tokio::test]
    async fn a_paseo_without_usage_sources_gets_no_accounts_and_no_read() {
        let (result, requested) = initialize_from(Features::default()).await;
        let capabilities = result.capabilities;
        assert_eq!(capabilities.accounts(), None);
        assert!(
            !requested
                .iter()
                .any(|kind| kind == "usage.list_reports.request"),
            "{requested:?}"
        );

        let (result, requested) = initialize_from(Features {
            usage_sources: true,
            ..Features::default()
        })
        .await;
        let capabilities = result.capabilities;
        assert_eq!(capabilities.accounts(), Some(AccountsCapability::default()));
        assert!(
            requested
                .iter()
                .any(|kind| kind == "usage.list_reports.request"),
            "the same fake does get read once Paseo serves usage: {requested:?}"
        );
    }

    #[test]
    fn initialize_keeps_its_capability_order() {
        let capabilities = serde_json::to_value(initialize_bare().capabilities).unwrap_or_default();
        let keys: Vec<&String> = capabilities
            .as_object()
            .expect("an object")
            .keys()
            .collect();
        assert_eq!(keys, ["session", "_meta"]);
        let declared: Vec<&String> = capabilities["_meta"]
            .as_object()
            .expect("Uniji's capabilities")
            .keys()
            .collect();
        assert_eq!(
            declared,
            [
                uniji_protocol::meta::key::UPLOAD,
                uniji_protocol::meta::key::FETCH,
                uniji_protocol::meta::key::DIRECTORIES,
                uniji_protocol::meta::key::AGENTS,
                uniji_protocol::meta::key::AGENT_LIST,
            ]
        );
    }

    #[test]
    fn a_frame_carrying_the_largest_upload_is_accepted() {
        let base64 = usize::try_from(MAX_UPLOAD.div_ceil(3) * 4).expect("fits");
        let config = websocket_config();
        assert!(config.max_frame_size.is_some_and(|max| max > base64));
        assert!(config.max_message_size.is_some_and(|max| max > base64));
    }

    #[test]
    fn initialize_advertises_upload_with_its_limit() {
        let capabilities = initialize_bare().capabilities;
        assert_eq!(
            capabilities.upload(),
            Some(uniji_protocol::initialize::UploadCapability {
                max_size: 32 * 1024 * 1024
            })
        );
    }

    #[test]
    fn initialize_declares_images_delete_archive_and_worktrees() {
        let capabilities = initialize_bare().capabilities;
        assert_eq!(
            capabilities.session_capabilities(),
            uniji_protocol::initialize::SessionCapabilities::new()
                .prompt(crate::map::prompt_capabilities())
                .delete(uniji_protocol::initialize::SessionDeleteCapabilities::new())
                .archive(uniji_protocol::initialize::SessionArchiveCapabilities::new())
                .title(uniji_protocol::initialize::SessionTitleCapabilities::new())
                .options(uniji_protocol::initialize::SessionOptionsCapabilities::new())
                .fork(uniji_protocol::initialize::SessionForkCapabilities::new())
                .with(uniji_protocol::meta::key::WORKTREE)
                .with(uniji_protocol::meta::key::SESSION_OPTIONS)
                .with(uniji_protocol::meta::key::PAGE)
        );
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(capabilities.session);
    }

    #[test]
    fn initialize_advertises_session_options() {
        let capabilities = initialize_bare().capabilities;
        assert_eq!(
            capabilities.session_options(),
            uniji_protocol::initialize::SessionOptionsSupport {
                preview: true,
                starting_values: true
            }
        );
    }

    #[test]
    fn initialize_advertises_directories() {
        let capabilities = initialize_bare().capabilities;
        assert!(capabilities.directories());
    }

    #[test]
    fn initialize_sends_the_always_present_capabilities_with_no_adapters() {
        let result = initialize_bare();
        assert_eq!(
            result
                .capabilities
                .capability::<serde_json::Value>(uniji_protocol::meta::key::AGENTS)
                .as_ref(),
            Some(&json!([]))
        );
        assert!(result.capabilities.session.is_some());
        assert!(
            result
                .capabilities
                .capability::<serde_json::Value>(uniji_protocol::meta::key::UPLOAD)
                .is_some()
        );
    }

    #[tokio::test]
    async fn a_refused_initialize_leaves_the_connection_unpromoted() {
        let mut client = ws_client(serving_one_agent().await).await;
        let below = json!({"protocolVersion": 1, "info": {"name": "old", "version": "0"}});

        let refused = ask(&mut client, 1, method::INITIALIZE, below).await;
        assert_eq!(
            refused["error"]["code"],
            json!(error_code::UNSUPPORTED_ACP_VERSION)
        );
        let early = ask(&mut client, 2, method::LIST_SESSIONS, Value::Null).await;
        assert_eq!(
            early["error"],
            json!(RpcError::initialize_required(method::LIST_SESSIONS))
        );

        let acp = json!({
            "protocolVersion": 2,
            "info": {"name": "zed", "version": "0.200.0"},
        });
        let greeted = ask(&mut client, 3, method::INITIALIZE, acp).await;
        assert!(greeted["result"]["_meta"]["sh.uniji/initialize"].is_object());
        let cancel = ask(&mut client, 4, method::TOOL_CALL_CANCEL, Value::Null).await;
        assert_eq!(
            cancel["error"]["code"],
            json!(error_code::INVALID_PARAMS),
            "a client is granted cancel, so its params are read"
        );
    }

    #[tokio::test]
    async fn a_mark_is_refused_as_an_unserved_verb() {
        let (upstream, _requested) = fake(paseo_listing_one_agent);
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");

        let error = dispatch(
            &*hub,
            &hub.connected(),
            method::SET_MARK,
            json!({"sessionId": "s1", "mark": "pinned"}),
        )
        .await
        .expect_err("refused");

        assert_eq!(error.code, error_code::METHOD_NOT_FOUND);
    }

    #[test]
    fn initialize_advertises_fetch_with_its_limit() {
        let capabilities = initialize_bare().capabilities;
        assert_eq!(
            capabilities.fetch(),
            Some(FetchCapability::links(32 * 1024 * 1024).with_paths())
        );
    }

    type Client = tokio_tungstenite::WebSocketStream<TcpStream>;

    async fn greeted_client(address: SocketAddr) -> Client {
        use futures::SinkExt;
        use tokio_tungstenite::tungstenite::Message;

        let tcp = TcpStream::connect(address).await.expect("connects");
        let (mut client, _) = tokio_tungstenite::client_async(format!("ws://{address}/"), tcp)
            .await
            .expect("upgrades");
        let initialize = Envelope::request(
            RequestId::Number(1),
            method::INITIALIZE,
            initialize_params(),
        );
        let line = serde_json::to_string(&initialize).expect("encodes");
        client.send(Message::text(line)).await.expect("sends");
        client.next().await.expect("answered").expect("readable");
        client
    }

    async fn plain_answer(request: &[u8]) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (upstream, _) = fake(paseo_listing_one_agent);
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("binds");
        let address = listener.local_addr().expect("bound");
        let serving = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accepts");
            connection(stream, hub, None).await
        });

        let mut tcp = TcpStream::connect(address).await.expect("connects");
        tcp.write_all(request).await.expect("writes");
        let mut answer = String::new();
        tcp.read_to_string(&mut answer).await.expect("reads");
        serving
            .await
            .expect("joins")
            .expect("a plain request is not an error");
        answer
    }

    #[tokio::test]
    async fn a_plain_http_request_is_told_to_upgrade_rather_than_dropped() {
        let answer = plain_answer(b"GET / HTTP/1.1\r\nHost: uniji\r\n\r\n").await;
        assert!(answer.starts_with("HTTP/1.1 426 "), "answered {answer:?}");
        assert!(
            answer.contains("\r\nUpgrade: websocket\r\n"),
            "answered {answer:?}"
        );
        assert!(
            answer.contains("\r\nConnection: Upgrade, close\r\n"),
            "answered {answer:?}"
        );
    }

    #[tokio::test]
    async fn a_head_request_is_told_to_upgrade_without_a_body() {
        let answer = plain_answer(b"HEAD / HTTP/1.1\r\nHost: uniji\r\n\r\n").await;
        assert!(answer.starts_with("HTTP/1.1 426 "), "answered {answer:?}");
        assert!(answer.ends_with("\r\n\r\n"), "answered {answer:?}");
    }

    #[tokio::test]
    async fn a_client_that_resets_before_initialize_leaves_no_task_behind() {
        use std::time::Duration;

        let (upstream, _) = fake(paseo_listing_one_agent);
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("binds");
        let address = listener.local_addr().expect("bound");
        let metrics = tokio::runtime::Handle::current().metrics();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let before = metrics.num_alive_tasks();

        let serving = tokio::spawn({
            let hub = Arc::clone(&hub);
            async move {
                let (stream, _) = listener.accept().await.expect("accepts");
                connection(stream, hub, None).await
            }
        });
        let tcp = TcpStream::connect(address).await.expect("connects");
        let (client, _) = tokio_tungstenite::client_async(format!("ws://{address}/"), tcp)
            .await
            .expect("upgrades");
        drop(client.into_inner());
        let _ = tokio::time::timeout(Duration::from_secs(5), serving)
            .await
            .expect("the connection ended");

        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            metrics.num_alive_tasks(),
            before,
            "a task outlived the connection it served"
        );
    }

    async fn serving_one_agent() -> SocketAddr {
        let (upstream, _) = fake(paseo_listing_one_agent);
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("binds");
        let address = listener.local_addr().expect("bound");
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accepts");
                tokio::spawn(connection(stream, Arc::clone(&hub), None));
            }
        });
        address
    }

    async fn ask(client: &mut Client, id: i64, method: &str, params: Value) -> Value {
        use futures::SinkExt;
        use tokio_tungstenite::tungstenite::Message;

        let request = Envelope::request(RequestId::Number(id), method, params);
        let line = serde_json::to_string(&request).expect("encodes");
        client.send(Message::text(line)).await.expect("sends");
        loop {
            let message = client.next().await.expect("answered").expect("readable");
            let reply: Value =
                serde_json::from_str(message.to_text().expect("text")).expect("json");
            if reply["id"] == json!(id) {
                return reply;
            }
        }
    }

    async fn ws_client(address: SocketAddr) -> Client {
        let tcp = TcpStream::connect(address).await.expect("connects");
        let (client, _) = tokio_tungstenite::client_async(format!("ws://{address}/"), tcp)
            .await
            .expect("upgrades");
        client
    }

    #[tokio::test]
    async fn an_acp_initialize_is_answered_as_acp_and_promotes_a_client() {
        let mut client = ws_client(serving_one_agent().await).await;
        let params = json!({
            "protocolVersion": 2,
            "info": {"name": "zed", "version": "0.200.0"},
        });

        let reply = ask(&mut client, 1, method::INITIALIZE, params).await;

        let result: uniji_protocol::entry::v2::InitializeResponse =
            serde_json::from_value(reply["result"].clone()).expect("an ACP client decodes it");
        assert_eq!(
            result.protocol_version,
            uniji_protocol::initialize::ACP_PROTOCOL_VERSION
        );
        assert_eq!(result.info.name, "uniji-paseo");
        assert!(result.capabilities.session.is_some());
        let listed = ask(&mut client, 2, method::LIST_SESSIONS, Value::Null).await;
        assert!(listed.get("result").is_some(), "got {listed}");
    }

    #[tokio::test]
    async fn a_uniji_initialize_promotes_and_one_after_a_request_is_refused() {
        let mut client = ws_client(serving_one_agent().await).await;

        let reply = ask(&mut client, 1, method::INITIALIZE, initialize_params()).await;

        let result: InitializeResponse =
            serde_json::from_value(reply["result"].clone()).expect("decodes");
        let uniji = result.uniji().expect("Uniji's members");
        assert_eq!(uniji.version, protocol_version());
        assert!(
            result
                .capabilities
                .capability::<serde_json::Value>(uniji_protocol::meta::key::UPLOAD)
                .is_some()
        );
        let listed = ask(&mut client, 2, method::LIST_SESSIONS, Value::Null).await;
        assert!(listed.get("result").is_some(), "got {listed}");
        let again = ask(&mut client, 3, method::INITIALIZE, initialize_params()).await;
        assert_eq!(again["error"], json!(RpcError::already_initialized()));
    }

    #[tokio::test]
    async fn hello_is_an_unknown_method() {
        let mut client = ws_client(serving_one_agent().await).await;
        ask(&mut client, 1, method::INITIALIZE, initialize_params()).await;

        let reply = ask(&mut client, 2, "hello", json!({})).await;

        assert_eq!(reply["error"]["code"], json!(error_code::METHOD_NOT_FOUND));
    }

    #[tokio::test]
    async fn a_client_that_stops_reading_is_disconnected() {
        use futures::SinkExt;
        use std::time::Duration;
        use tokio_tungstenite::tungstenite::Message;

        let (upstream, _) = fake(paseo_listing_one_agent);
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("binds");
        let address = listener.local_addr().expect("bound");
        let serving = {
            let hub = Arc::clone(&hub);
            tokio::spawn(async move {
                loop {
                    let (stream, _) = listener.accept().await.expect("accepts");
                    tokio::spawn(connection(stream, Arc::clone(&hub), None));
                }
            })
        };

        let mut stalled = greeted_client(address).await;
        let flood = "x".repeat(4 * 1024);
        for _ in 0..12_000 {
            hub.send(vec![(
                Event::SessionDeleted(uniji_protocol::session::SessionDeletedNotification {
                    session_id: flood.clone(),
                }),
                None,
            )]);
            tokio::task::yield_now().await;
        }

        let drained = tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(Ok(message)) = stalled.next().await {
                if message.is_close() {
                    break;
                }
            }
        })
        .await;
        assert!(
            drained.is_ok(),
            "a reader that stopped was never disconnected"
        );

        let mut other = greeted_client(address).await;
        let list = Envelope::request(RequestId::Number(2), method::LIST_SESSIONS, json!({}));
        let line = serde_json::to_string(&list).expect("encodes");
        other.send(Message::text(line)).await.expect("sends");
        let answered = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(Ok(message)) = other.next().await {
                if message
                    .to_text()
                    .is_ok_and(|text| text.contains("\"id\":2"))
                {
                    return true;
                }
            }
            false
        })
        .await;
        assert_eq!(
            answered,
            Ok(true),
            "another connection stopped being answered"
        );
        serving.abort();
    }

    async fn listening(hub: Arc<Hub>) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("binds");
        let address = listener.local_addr().expect("bound");
        let serving = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accepts");
                tokio::spawn(connection(stream, Arc::clone(&hub), None));
            }
        });
        (address, serving)
    }

    async fn send_text(client: &mut Client, text: &str) {
        use futures::SinkExt;
        use tokio_tungstenite::tungstenite::Message;

        client.send(Message::text(text)).await.expect("sends");
    }

    async fn next_response(client: &mut Client) -> Value {
        let reading = async {
            loop {
                let message = client.next().await.expect("open").expect("readable");
                let Ok(text) = message.to_text() else {
                    continue;
                };
                let value: Value = serde_json::from_str(text).expect("JSON");
                if value.get("method").is_none() {
                    return value;
                }
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), reading)
            .await
            .expect("answered in time")
    }

    #[tokio::test]
    async fn json_that_is_not_a_request_is_an_invalid_request_and_the_connection_stays() {
        let (upstream, _) = fake(paseo_listing_one_agent);
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let (address, serving) = listening(hub).await;
        let mut client = greeted_client(address).await;

        send_text(&mut client, r#"{"jsonrpc":"2.0","id":1}"#).await;
        let answer = next_response(&mut client).await;
        assert_eq!(answer["error"]["code"], json!(error_code::INVALID_REQUEST));

        send_text(&mut client, "not json").await;
        let answer = next_response(&mut client).await;
        assert_eq!(answer["error"]["code"], json!(error_code::PARSE_ERROR));

        let list = Envelope::request(RequestId::Number(2), method::LIST_SESSIONS, json!({}));
        send_text(&mut client, &serde_json::to_string(&list).expect("encodes")).await;
        let answer = next_response(&mut client).await;
        assert_eq!(answer["id"], json!(2), "{answer}");
        assert!(answer.get("result").is_some(), "{answer}");
        serving.abort();
    }

    #[tokio::test]
    async fn a_batch_is_refused_once_and_the_connection_stays() {
        let (upstream, _) = fake(paseo_listing_one_agent);
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let (address, serving) = listening(hub).await;
        let mut client = greeted_client(address).await;

        let list = Envelope::request(RequestId::Number(2), method::LIST_SESSIONS, json!({}));
        for batch in [json!([list, list]), json!([])] {
            send_text(&mut client, &batch.to_string()).await;
            let refused = next_response(&mut client).await;
            assert_eq!(refused["id"], Value::Null, "{refused}");
            assert_eq!(
                refused["error"]["code"],
                json!(error_code::INVALID_REQUEST),
                "{refused}"
            );
        }

        send_text(&mut client, &serde_json::to_string(&list).expect("encodes")).await;
        let served = next_response(&mut client).await;
        assert_eq!(served["id"], json!(2), "{served}");
        assert!(served.get("result").is_some(), "{served}");
        serving.abort();
    }

    #[tokio::test]
    async fn a_request_naming_no_session_waits_on_a_slower_one_before_it() {
        let (upstream, _) = crate::upstream::fake_delaying(
            Some((
                "project.list.request",
                std::time::Duration::from_millis(300),
            )),
            |request| match request["type"].as_str() {
                Some("project.list.request") => {
                    vec![json!({"type": "reply", "payload": {"projects": []}})]
                }
                _ => paseo_listing_one_agent(request),
            },
        );
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let (address, serving) = listening(hub).await;
        let mut client = greeted_client(address).await;

        let slow = Envelope::request(RequestId::Number(2), method::LIST_DIRECTORY, json!({}));
        let quick = Envelope::request(RequestId::Number(3), method::LIST_SESSIONS, json!({}));
        send_text(&mut client, &serde_json::to_string(&slow).expect("encodes")).await;
        send_text(
            &mut client,
            &serde_json::to_string(&quick).expect("encodes"),
        )
        .await;

        let first = next_response(&mut client).await;
        let second = next_response(&mut client).await;
        assert_eq!(
            (first["id"].clone(), second["id"].clone()),
            (json!(2), json!(3)),
            "{first} then {second}"
        );
        serving.abort();
    }

    #[tokio::test]
    async fn a_closed_connection_stops_answering_its_queued_requests() {
        use std::time::Duration;

        let (upstream, requested) = crate::upstream::fake_delaying(
            Some(("project.list.request", Duration::from_secs(3))),
            |request| match request["type"].as_str() {
                Some("project.list.request") => {
                    vec![json!({"type": "reply", "payload": {"projects": []}})]
                }
                _ => paseo_listing_one_agent(request),
            },
        );
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let (address, serving) = listening(Arc::clone(&hub)).await;
        let mut client = greeted_client(address).await;

        for id in 2..5 {
            let slow = Envelope::request(RequestId::Number(id), method::LIST_DIRECTORY, json!({}));
            send_text(&mut client, &serde_json::to_string(&slow).expect("encodes")).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(client);
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert_eq!(
            hub.client_count(),
            0,
            "a closed connection still holds its client"
        );
        let listed = requested
            .lock()
            .expect("unpoisoned")
            .iter()
            .filter(|kind| *kind == "project.list.request")
            .count();
        assert_eq!(
            listed, 1,
            "requests queued behind the first were still sent"
        );
        serving.abort();
    }

    fn paseo_with_history(request: &Value) -> Vec<Value> {
        if request["type"] == "fetch_agent_timeline_request" {
            let at = |seq: u64| json!({"turnId": "t0", "timestamp": "2026-10-12T08:00:00Z", "seqEnd": seq});
            let mut user = at(1);
            user["item"] = json!({"type": "user_message", "text": "hi"});
            let mut assistant = at(2);
            assistant["item"] = json!({"type": "assistant_message", "text": "hello"});
            return vec![json!({"type": "reply", "payload": {"entries": [user, assistant]}})];
        }
        paseo_listing_one_agent(request)
    }

    const LONG_HISTORY: u64 = EVENT_BACKLOG as u64 + 500;

    fn paseo_with_long_history(request: &Value) -> Vec<Value> {
        if request["type"] == "fetch_agent_timeline_request" {
            let entries: Vec<Value> = (1..=LONG_HISTORY)
                .map(|seq| {
                    json!({
                        "turnId": format!("t{seq}"), "timestamp": "2026-10-12T08:00:00Z",
                        "seqEnd": seq, "item": {"type": "user_message", "text": format!("m{seq}")},
                    })
                })
                .collect();
            return vec![json!({"type": "reply", "payload": {"entries": entries}})];
        }
        paseo_listing_one_agent(request)
    }

    fn paseo_with_history_running(request: &Value) -> Vec<Value> {
        let mut replies = paseo_with_history(request);
        if request["type"] == "fetch_agents_request" {
            replies[0]["payload"]["entries"][0]["agent"]["status"] = json!("running");
        }
        replies
    }

    async fn serving_pushed() -> (SocketAddr, mpsc::UnboundedSender<Value>) {
        serving_pushed_from(paseo_with_history).await
    }

    /// A server whose Paseo holds `a1` with a two-message history, and whose
    /// pushes the test sends.
    async fn serving_pushed_from(
        paseo: fn(&Value) -> Vec<Value>,
    ) -> (SocketAddr, mpsc::UnboundedSender<Value>) {
        let (upstream, _) = fake(paseo);
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let (push, pushes) = mpsc::unbounded_channel();
        tokio::spawn(Arc::clone(&hub).pump(pushes));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("binds");
        let address = listener.local_addr().expect("bound");
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accepts");
                tokio::spawn(connection(stream, Arc::clone(&hub), None));
            }
        });
        (address, push)
    }

    fn streamed(event: &Value) -> Value {
        json!({"type": "agent_stream", "payload": {
            "agentId": "a1", "timestamp": "2026-10-12T09:00:00Z", "event": event,
        }})
    }

    fn timeline(item: &Value) -> Value {
        streamed(&json!({"type": "timeline", "turnId": "t1", "item": item}))
    }

    fn bare_initialize() -> Value {
        json!({"protocolVersion": 2, "info": {"name": "zed", "version": "0.200.0"}})
    }

    /// Every frame up to and including the reply to `id`.
    async fn frames_through(
        client: &mut Client,
        id: i64,
        method: &str,
        params: Value,
    ) -> Vec<Value> {
        use futures::SinkExt;
        use tokio_tungstenite::tungstenite::Message;

        let request = Envelope::request(RequestId::Number(id), method, params);
        let line = serde_json::to_string(&request).expect("encodes");
        client.send(Message::text(line)).await.expect("sends");
        let mut frames = Vec::new();
        loop {
            let message = client.next().await.expect("answered").expect("readable");
            let frame: Value =
                serde_json::from_str(message.to_text().expect("text")).expect("json");
            let answered = frame["id"] == json!(id);
            frames.push(frame);
            if answered {
                return frames;
            }
        }
    }

    /// Every frame heard until `quiet` passes with none.
    async fn frames_until_quiet(client: &mut Client, quiet: std::time::Duration) -> Vec<Value> {
        let mut frames = Vec::new();
        while let Ok(Some(Ok(message))) = tokio::time::timeout(quiet, client.next()).await {
            frames.push(serde_json::from_str(message.to_text().expect("text")).expect("json"));
        }
        frames
    }

    fn methods(frames: &[Value]) -> Vec<&str> {
        frames
            .iter()
            .filter_map(|frame| frame["method"].as_str())
            .collect()
    }

    fn session_updates(frames: &[Value]) -> Vec<Value> {
        frames
            .iter()
            .filter(|frame| frame["method"] == SESSION_UPDATE)
            .map(|frame| {
                let decoded: uniji_protocol::entry::v2::UpdateSessionNotification =
                    serde_json::from_value(frame["params"].clone()).expect("decodes as ACP v2");
                assert_eq!(decoded.session_id.to_string(), "a1");
                frame["params"]["update"].clone()
            })
            .collect()
    }

    fn tags(updates: &[Value]) -> Vec<String> {
        updates
            .iter()
            .map(|update| {
                update["sessionUpdate"]
                    .as_str()
                    .expect("tagged")
                    .to_string()
            })
            .collect()
    }

    const QUIET: std::time::Duration = std::time::Duration::from_millis(300);

    async fn a_turn_heard_by(initialize: Value) -> Vec<Value> {
        let (address, push) = serving_pushed().await;
        let mut client = ws_client(address).await;
        ask(&mut client, 1, method::INITIALIZE, initialize).await;
        ask(
            &mut client,
            2,
            method::OPEN_SESSION,
            json!({"sessionId": "a1"}),
        )
        .await;
        ask(&mut client, 3, method::RESUME, json!({"sessionId": "a1"})).await;
        frames_until_quiet(&mut client, QUIET).await;
        for event in [
            timeline(&json!({"type": "user_message", "text": "go"})),
            timeline(&json!({"type": "reasoning", "text": "hm"})),
            timeline(&json!({"type": "assistant_message", "text": "Sure"})),
            timeline(
                &json!({"type": "tool_call", "callId": "c1", "name": "Read", "status": "running"}),
            ),
            timeline(
                &json!({"type": "tool_call", "callId": "c1", "name": "Read", "status": "completed"}),
            ),
            timeline(&json!({"type": "todo", "items": [{"text": "a", "completed": false}]})),
            streamed(&json!({"type": "turn_completed"})),
        ] {
            push.send(event).expect("pump alive");
        }
        frames_until_quiet(&mut client, QUIET).await
    }

    #[tokio::test]
    async fn a_bare_acp_client_hears_a_turn_as_session_updates() {
        let frames = a_turn_heard_by(bare_initialize()).await;

        let tags = tags(&session_updates(&frames));
        for expected in [
            "user_message",
            "agent_thought",
            "agent_message",
            "tool_call_update",
            "plan_update",
        ] {
            assert!(
                tags.iter().any(|tag| tag == expected),
                "{expected} in {tags:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_uniji_client_hears_the_same_session_update_with_its_entry_envelope() {
        let frames = a_turn_heard_by(initialize_params()).await;

        let methods = methods(&frames);
        assert!(methods.contains(&SESSION_UPDATE), "heard {methods:?}");
        assert!(
            frames
                .iter()
                .any(|frame| frame["params"]["_meta"]["sh.uniji/entry"]["id"].is_u64()),
            "no frame carried sh.uniji/entry"
        );
    }

    #[tokio::test]
    async fn a_resume_with_replay_from_start_seeds_and_replays_before_answering() {
        let (address, _push) = serving_pushed().await;
        let mut client = ws_client(address).await;
        ask(&mut client, 1, method::INITIALIZE, bare_initialize()).await;

        let frames = frames_through(
            &mut client,
            2,
            method::RESUME,
            json!({"sessionId": "a1", "replayFrom": {"type": "start"}}),
        )
        .await;

        let (reply, before) = frames.split_last().expect("answered");
        assert!(reply.get("result").is_some(), "got {reply}");
        let updates = session_updates(before);
        assert_eq!(
            tags(&updates),
            [
                "user_message",
                "agent_message",
                "_sh.uniji/turn_end",
                "replay_complete",
                "state_update",
            ]
        );
        assert_eq!(updates[1]["content"][0]["text"], "hello");
    }

    #[tokio::test]
    async fn a_resume_without_replay_from_replays_nothing_but_the_state() {
        let (address, _push) = serving_pushed().await;
        let mut client = ws_client(address).await;
        ask(&mut client, 1, method::INITIALIZE, bare_initialize()).await;

        let frames =
            frames_through(&mut client, 2, method::RESUME, json!({"sessionId": "a1"})).await;

        let (reply, before) = frames.split_last().expect("answered");
        assert!(reply.get("result").is_some(), "got {reply}");
        assert_eq!(tags(&session_updates(before)), ["state_update"]);
    }

    #[tokio::test]
    async fn a_bare_resume_with_an_unknown_cursor_is_refused() {
        let (address, _push) = serving_pushed().await;
        let mut client = ws_client(address).await;
        ask(&mut client, 1, method::INITIALIZE, bare_initialize()).await;

        let reply = ask(
            &mut client,
            2,
            method::RESUME,
            json!({"sessionId": "a1", "replayFrom": {"type": "later"}}),
        )
        .await;

        assert_eq!(
            reply["error"]["code"],
            json!(uniji_protocol::envelope::error_code::INVALID_PARAMS),
            "got {reply}"
        );
    }

    #[tokio::test]
    async fn a_uniji_clients_replay_from_start_is_served_as_a_bare_clients_is() {
        let (address, _push) = serving_pushed().await;
        let mut client = ws_client(address).await;
        ask(&mut client, 1, method::INITIALIZE, initialize_params()).await;

        let frames = frames_through(
            &mut client,
            2,
            method::RESUME,
            json!({"sessionId": "a1", "replayFrom": {"type": "start"}}),
        )
        .await;

        assert_eq!(
            tags(&session_updates(&frames)),
            [
                "user_message",
                "agent_message",
                "_sh.uniji/turn_end",
                "replay_complete",
                "state_update"
            ]
        );
    }

    async fn bare_replay(
        paseo: fn(&Value) -> Vec<Value>,
    ) -> (Client, mpsc::UnboundedSender<Value>, Vec<Value>) {
        let (address, push) = serving_pushed_from(paseo).await;
        let mut client = ws_client(address).await;
        ask(&mut client, 1, method::INITIALIZE, bare_initialize()).await;
        let frames = frames_through(
            &mut client,
            2,
            method::RESUME,
            json!({"sessionId": "a1", "replayFrom": {"type": "start"}}),
        )
        .await;
        (client, push, frames)
    }

    #[tokio::test]
    async fn a_replay_ends_with_the_sessions_state() {
        let (_client, _push, frames) = bare_replay(paseo_with_history_running).await;

        let updates = session_updates(&frames);
        let state = updates
            .iter()
            .rfind(|update| update["sessionUpdate"] == "state_update")
            .expect("a state update");
        assert_eq!(state["state"], "running");
    }

    #[tokio::test]
    async fn a_replay_longer_than_the_outbound_queue_is_delivered_whole() {
        let (_client, _push, frames) = bare_replay(paseo_with_long_history).await;

        let replayed = session_updates(&frames)
            .into_iter()
            .filter(|update| update["sessionUpdate"] == "user_message")
            .count();
        assert_eq!(replayed as u64, LONG_HISTORY);
    }

    #[tokio::test]
    async fn a_replay_numbers_through_the_chunk_it_already_holds() {
        let (upstream, _) = fake(paseo_with_history_running);
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let (push, pushes) = mpsc::unbounded_channel();
        tokio::spawn(Arc::clone(&hub).pump(pushes));
        hub.seed_known("a1").await.expect("seeded");
        let mut events = hub.greet();
        push.send(streamed(
            &json!({"type": "timeline", "turnId": "t0", "item": {
                "type": "assistant_message", "text": " again",
            }}),
        ))
        .expect("pump alive");
        let chunk = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if let Ok(Numbered {
                    number,
                    emitted: (Event::TranscriptAppend(_), _),
                    via: None,
                }) = events.recv().await
                {
                    return number;
                }
            }
        })
        .await
        .expect("the chunk was broadcast");

        let (history, through) = hub.replay("a1").await.expect("replayed");
        assert!(through >= chunk, "{through} does not cover {chunk}");
        let updates: Vec<Value> = history
            .into_iter()
            .map(|event| event.params().expect("encodes"))
            .collect();
        let text: String = updates
            .iter()
            .map(|notification| &notification["update"])
            .filter(|update| update["sessionUpdate"] == "agent_message")
            .flat_map(|update| update["content"].as_array().cloned().unwrap_or_default())
            .filter_map(|block| block["text"].as_str().map(String::from))
            .collect();
        assert_eq!(text, "hello again");
    }

    #[tokio::test]
    async fn a_seeded_running_turn_keeps_streaming_to_a_bare_client() {
        let (mut client, push, frames) = bare_replay(paseo_with_history_running).await;
        let replayed = session_updates(&frames);
        let message = replayed
            .iter()
            .find(|update| update["sessionUpdate"] == "agent_message")
            .expect("the replayed answer");

        push.send(streamed(
            &json!({"type": "timeline", "turnId": "t0", "item": {
                "type": "assistant_message", "text": " again",
            }}),
        ))
        .expect("pump alive");
        let live = session_updates(&frames_until_quiet(&mut client, QUIET).await);

        let chunk = live
            .iter()
            .find(|update| update["sessionUpdate"] == "agent_message_chunk")
            .unwrap_or_else(|| panic!("no chunk in {live:?}"));
        assert_eq!(chunk["messageId"], message["messageId"]);
    }

    /// A bare ACP client that has resumed `a1` and sent `session/cancel` for it as a
    /// notification, the frames up to the reply to a later request, and what
    /// Paseo was asked meanwhile.
    async fn a_cancel_notification_on(
        paseo: fn(&Value) -> Vec<Value>,
    ) -> (Vec<Value>, Arc<std::sync::Mutex<Vec<String>>>) {
        let (upstream, requested) = fake(paseo);
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let (address, _serving) = listening(hub).await;
        let mut client = ws_client(address).await;
        ask(&mut client, 1, method::INITIALIZE, bare_initialize()).await;
        let resumed = ask(&mut client, 3, method::RESUME, json!({"sessionId": "a1"})).await;
        assert!(resumed.get("result").is_some(), "{resumed}");
        let cancel = Envelope::notification(
            uniji_protocol::notification::CANCEL,
            json!({"sessionId": "a1"}),
        );
        send_text(
            &mut client,
            &serde_json::to_string(&cancel).expect("encodes"),
        )
        .await;
        let frames = frames_through(&mut client, 2, method::LIST_SESSIONS, json!({})).await;
        (frames, requested)
    }

    fn answered(frames: &[Value]) -> Vec<&Value> {
        frames
            .iter()
            .filter(|frame| frame.get("method").is_none())
            .map(|frame| &frame["id"])
            .collect()
    }

    #[tokio::test]
    async fn a_cancel_notification_cancels_the_turn_unanswered() {
        let (frames, requested) = a_cancel_notification_on(paseo_with_history_running).await;

        assert_eq!(answered(&frames), [&json!(2)], "{frames:?}");
        let sent = |kind: &str| {
            requested
                .lock()
                .expect("unpoisoned")
                .iter()
                .any(|sent| sent == kind)
        };
        assert!(sent("cancel_agent_request"));
    }

    #[tokio::test]
    async fn a_refused_cancel_notification_sends_nothing() {
        let (frames, requested) = a_cancel_notification_on(paseo_with_history).await;

        assert_eq!(answered(&frames), [&json!(2)], "{frames:?}");
        let sent = |kind: &str| {
            requested
                .lock()
                .expect("unpoisoned")
                .iter()
                .any(|sent| sent == kind)
        };
        assert!(!sent("cancel_agent_request"));
    }
}
