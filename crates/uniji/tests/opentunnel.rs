//! The released binary dials the tunnel server its configuration names, and only once told to.

#![cfg(feature = "opentunnel")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod support;

use std::net::{SocketAddr, TcpListener};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use uniji_config::Instance;
use uniji_protocol::initialize::Implementation;

struct Daemon {
    child: Child,
    instance: Instance,
    _home: tempfile::TempDir,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        support::stop(&mut self.child);
    }
}

fn daemon(on: bool, server: SocketAddr) -> Daemon {
    let home = tempfile::tempdir().expect("tempdir");
    let file = home.path().join("config/uniji/config.toml");
    std::fs::create_dir_all(file.parent().expect("parent")).expect("dir");
    std::fs::write(
        &file,
        format!("[opentunnel]\non = {on}\nserver = \"http://{server}\"\n"),
    )
    .expect("writes");
    let instance = Instance::at(home.path().join("data"));
    let child = Command::new(env!("CARGO_BIN_EXE_uniji"))
        .args(["daemon", "--data-dir"])
        .arg(instance.data_dir())
        .current_dir(home.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", home.path().join("config"))
        .env_remove("UNIJI_INSTANCE")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawns the daemon");
    Daemon {
        child,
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
    tokio::time::timeout(Duration::from_secs(20), async {
        while !matches!(
            uniji_client::daemon::connect_existing(
                &daemon.instance.socket(),
                &Implementation::new("test", "0"),
            )
            .await,
            Ok(Some(_))
        ) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the daemon answers");
    assert!(!dialled_within(&server, Duration::from_millis(500)));
}
