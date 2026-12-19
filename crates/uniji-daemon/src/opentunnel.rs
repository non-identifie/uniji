//! Remote access: the daemon served through an embedded `OpenTunnel` client as well.

use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use tokio::net::{TcpListener, UnixListener};
use uniji_server::devices::DeviceStore;

use crate::state::SharedState;

/// [`crate::serve_all`], plus the tunnel when `opentunnel.on` is set. A tunnel that cannot be
/// reached is retried in the background and never ends the daemon.
///
/// # Errors
///
/// What [`crate::serve_all`] fails with, or, with the tunnel on, a loopback port that cannot
/// be bound, an `opentunnel.server` that is not a URL, or an unreadable device store.
pub(crate) async fn serve_all(
    listener: UnixListener,
    ws_listener: Option<(TcpListener, DeviceStore)>,
    state: Arc<SharedState>,
    opentunnel: &uniji_config::OpenTunnel,
    instance: &uniji_config::Instance,
    devices_file: &Path,
) -> Result<()> {
    forget_address(&instance.opentunnel_address_file());
    if !opentunnel.on {
        return crate::serve_all(listener, ws_listener, state).await;
    }
    serve_tunnelled(
        listener,
        ws_listener,
        state,
        opentunnel,
        instance,
        devices_file,
    )
    .await
}

/// The address stays only while the tunnel that answers at it may be up, so `uniji pair`
/// never prints a code for a tunnel that is off or under another server.
fn forget_address(file: &Path) {
    match std::fs::remove_file(file) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => tracing::warn!(file = %file.display(), "removing the tunnel's address: {err}"),
    }
}

#[cfg(feature = "opentunnel")]
async fn serve_tunnelled(
    listener: UnixListener,
    ws_listener: Option<(TcpListener, DeviceStore)>,
    state: Arc<SharedState>,
    opentunnel: &uniji_config::OpenTunnel,
    instance: &uniji_config::Instance,
    devices_file: &Path,
) -> Result<()> {
    use anyhow::Context as _;
    use uniji_server::proxied::ProxiedListener;

    let dir = instance.opentunnel_dir();
    uniji_config::create_private_dir(&dir)
        .with_context(|| format!("creating {}", dir.display()))?;
    let tunnelled = ProxiedListener::bind()
        .await
        .context("binding the tunnel's loopback port")?;
    let target = tunnelled.local_addr();
    let keeping = uniji_server::opentunnel::Tunnel::new(
        &dir,
        instance.opentunnel_address_file(),
        opentunnel.server.as_deref(),
        target,
    )?;
    let gate = match &ws_listener {
        Some((_, devices)) => devices.clone(),
        None => DeviceStore::open(devices_file)?,
    };
    let keeping = AbortOnDrop(tokio::spawn(keeping.run()));
    tracing::info!(%target, "opentunnel.on is set; bringing the tunnel up");
    let served = tokio::try_join!(
        crate::serve_all(listener, ws_listener, state.clone()),
        crate::ws::serve_tunnelled(tunnelled, state, gate),
    );
    drop(keeping);
    served.map(|_| ())
}

#[cfg(not(feature = "opentunnel"))]
async fn serve_tunnelled(
    listener: UnixListener,
    ws_listener: Option<(TcpListener, DeviceStore)>,
    state: Arc<SharedState>,
    _opentunnel: &uniji_config::OpenTunnel,
    _instance: &uniji_config::Instance,
    _devices_file: &Path,
) -> Result<()> {
    tracing::warn!(
        "opentunnel.on is set, but this build has no OpenTunnel client; serving without it"
    );
    crate::serve_all(listener, ws_listener, state).await
}

#[cfg(feature = "opentunnel")]
struct AbortOnDrop(tokio::task::JoinHandle<()>);

#[cfg(feature = "opentunnel")]
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
#[cfg(feature = "opentunnel")]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpStream, UnixStream};

    use super::*;

    #[tokio::test]
    async fn an_unreachable_tunnel_leaves_the_socket_and_the_listener_serving() {
        let (state, _events) =
            crate::testing::harness(vec![("stub".to_string(), crate::testing::failing_runner())]);
        let dir = tempfile::tempdir().expect("temp dir");
        let instance = uniji_config::Instance::at(dir.path());
        let socket = instance.socket();
        let devices_file = dir.path().join(uniji_server::devices::DEVICES_FILE);
        let listener = crate::ipc::bind(&socket).expect("binds the socket");
        let (tcp, devices) = crate::ws::bind_gated(([127, 0, 0, 1], 0).into(), &devices_file)
            .await
            .expect("binds the listener");
        let tcp_addr = tcp.local_addr().expect("bound");
        let relay = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("binds the relay");
        let opentunnel: uniji_config::OpenTunnel = toml::from_str(&format!(
            "on = true\nserver = \"http://{}\"",
            relay.local_addr().expect("bound")
        ))
        .expect("parses");

        let serving = tokio::spawn(async move {
            serve_all(
                listener,
                Some((tcp, devices)),
                state,
                &opentunnel,
                &instance,
                &devices_file,
            )
            .await
        });

        let (attempt, _) = tokio::time::timeout(Duration::from_secs(10), relay.accept())
            .await
            .expect("the client tried the relay")
            .expect("accepts");
        drop(attempt);
        drop(relay);

        let mut local = UnixStream::connect(&socket).await.expect("connects");
        local.write_all(b"{}\n").await.expect("writes");
        let mut answer = [0; 1];
        tokio::time::timeout(Duration::from_secs(5), local.read_exact(&mut answer))
            .await
            .expect("the socket answers")
            .expect("reads");

        let mut remote_peer = TcpStream::connect(tcp_addr).await.expect("connects");
        remote_peer
            .write_all(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n")
            .await
            .expect("writes");
        let mut head = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), remote_peer.read_to_end(&mut head))
            .await
            .expect("the listener answers")
            .expect("reads");
        assert!(head.starts_with(b"HTTP/1.1 426 "), "{head:?}");

        assert!(!serving.is_finished(), "the daemon stopped serving");
        assert!(!dir.path().join("opentunnel").join("address").exists());
        serving.abort();
    }

    async fn trade_from(target: std::net::SocketAddr, visitor: &str, code: &str) -> String {
        let body = serde_json::json!({ "code": code, "name": "phone" }).to_string();
        let request = format!(
            "PROXY TCP4 {visitor} 127.0.0.1 51234 443\r\n\
             POST /pair HTTP/1.1\r\nHost: h\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let mut stream = TcpStream::connect(target).await.expect("connects");
        stream.write_all(request.as_bytes()).await.expect("writes");
        let mut answer = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut answer))
            .await
            .expect("answered in time")
            .expect("reads");
        String::from_utf8_lossy(&answer).into_owned()
    }

    #[tokio::test]
    async fn wrong_codes_through_the_tunnel_are_throttled_per_visitor() {
        let (state, _events) =
            crate::testing::harness(vec![("stub".to_string(), crate::testing::failing_runner())]);
        let dir = tempfile::tempdir().expect("temp dir");
        let devices = DeviceStore::open(&dir.path().join(uniji_server::devices::DEVICES_FILE))
            .expect("opens the device store");
        let tunnelled = uniji_server::proxied::ProxiedListener::bind()
            .await
            .expect("binds");
        let target = tunnelled.local_addr();
        tokio::spawn(crate::ws::serve_tunnelled(
            tunnelled,
            state,
            devices.clone(),
        ));

        for _ in 0..uniji_server::devices::PAIR_FAILURE_LIMIT {
            let refused = trade_from(target, "203.0.113.7", "ABCD234567").await;
            assert!(refused.starts_with("HTTP/1.1 401 "), "got {refused:?}");
        }
        let code = devices.mint_code().expect("mints");
        let throttled = trade_from(target, "203.0.113.7", &code).await;
        assert!(throttled.starts_with("HTTP/1.1 429 "), "got {throttled:?}");
        let paired = trade_from(target, "198.51.100.9", &code).await;
        assert!(paired.starts_with("HTTP/1.1 200 "), "got {paired:?}");
    }
}
