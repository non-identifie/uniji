//! The released binary dials the tunnel server its configuration names, and only once told to.

#![cfg(feature = "opentunnel")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::net::{SocketAddr, TcpListener};
use std::process::Stdio;
use std::time::{Duration, Instant};

use uniji_config::Instance;

use crate::support::{self, Stopped, answering, configure};

struct Daemon {
    _child: Stopped,
    instance: Instance,
    _home: tempfile::TempDir,
}

fn daemon(on: bool, server: SocketAddr) -> Daemon {
    let home = tempfile::tempdir().expect("tempdir");
    configure(
        home.path(),
        &format!("[opentunnel]\non = {on}\nserver = \"http://{server}\"\n"),
    );
    let instance = Instance::at(home.path().join("data"));
    let child = support::uniji(home.path())
        .args(["daemon", "--data-dir"])
        .arg(instance.data_dir())
        .current_dir(home.path())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawns the daemon");
    Daemon {
        _child: Stopped(child),
        instance,
        _home: home,
    }
}

fn tunnel_server() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("binds");
    listener.set_nonblocking(true).expect("nonblocking");
    let address = listener.local_addr().expect("bound");
    (listener, address)
}

fn dialled_within(server: &TcpListener, limit: Duration) -> bool {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if server.accept().is_ok() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

#[test]
fn the_tunnel_turned_on_dials_the_configured_server() {
    let (server, address) = tunnel_server();
    let _daemon = daemon(true, address);
    assert!(dialled_within(&server, Duration::from_secs(20)));
}

#[tokio::test]
async fn the_tunnel_left_off_dials_nothing() {
    let (server, address) = tunnel_server();
    let daemon = daemon(false, address);
    answering(&daemon.instance).await;
    assert!(!dialled_within(&server, Duration::from_millis(500)));
}
