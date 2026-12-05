//! Which of the binary's commands reach the ACP registry and npm, read from a proxy that
//! refuses every connection: `uniji agent` does, and a daemon that starts never does.

#![allow(clippy::expect_used, clippy::unwrap_used)]

mod support;

use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use uniji_config::Instance;
use uniji_protocol::initialize::Implementation;

const REGISTRY: &str = "cdn.agentclientprotocol.com:443";
const NPM: &str = "registry.npmjs.org:443";

/// Every `host:port` a client asked the proxy for.
struct Proxy {
    address: String,
    asked: Arc<Mutex<Vec<String>>>,
}

impl Proxy {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("binds");
        let address = format!("http://{}", listener.local_addr().expect("an address"));
        let asked = Arc::new(Mutex::new(Vec::new()));
        let seen = asked.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().map_while(Result::ok) {
                let mut line = String::new();
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let mut request = BufReader::new(stream);
                let _ = request.read_line(&mut line);
                let host = line.split(' ').nth(1).unwrap_or_default().to_string();
                seen.lock().expect("lock").push(host);
                // Closing ends the client, and the test reads `asked` as soon as it exits.
                drop(request);
            }
        });
        Self { address, asked }
    }

    fn asked(&self) -> Vec<String> {
        self.asked.lock().expect("lock").clone()
    }
}

struct Home {
    dir: tempfile::TempDir,
    proxy: Proxy,
}

impl Home {
    /// A configuration file declaring a pinned `npx` adapter whose `npx` is a local stub.
    fn new() -> Self {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().expect("tempdir");
        let npx = dir.path().join("npx");
        std::fs::write(&npx, "#!/bin/sh\nexit 1\n").expect("writes");
        std::fs::set_permissions(&npx, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        let config = dir.path().join("config/uniji/config.toml");
        std::fs::create_dir_all(config.parent().expect("parent")).expect("dir");
        std::fs::write(
            &config,
            format!(
                "[agents.stub]\ncommand = \"{} -y stub-acp@1.0.0\"\n",
                npx.display()
            ),
        )
        .expect("writes");
        Self {
            dir,
            proxy: Proxy::start(),
        }
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn uniji(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_uniji"));
        command
            .args(args)
            .current_dir(self.path())
            .env("HOME", self.path())
            .env("XDG_CONFIG_HOME", self.path().join("config"))
            .env_remove("UNIJI_INSTANCE")
            .env_remove("RUST_LOG")
            .env_remove("NO_PROXY")
            .env_remove("no_proxy")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        for name in ["ALL_PROXY", "all_proxy", "HTTPS_PROXY", "https_proxy"] {
            command.env(name, &self.proxy.address);
        }
        command
    }
}

struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        support::stop(&mut self.0);
    }
}

/// The control the daemon's absence is read against: this proxy sees these fetches.
#[test]
fn the_adapter_commands_reach_the_registry_and_npm_through_the_proxy() {
    let home = Home::new();
    let _ = home.uniji(&["agent", "list"]).status().expect("runs");
    assert!(
        home.proxy.asked().contains(&REGISTRY.to_string()),
        "{:?}",
        home.proxy.asked()
    );
    let _ = home.uniji(&["agent", "outdated"]).status().expect("runs");
    assert!(
        home.proxy.asked().contains(&NPM.to_string()),
        "{:?}",
        home.proxy.asked()
    );
}

#[tokio::test]
async fn a_daemon_that_starts_reaches_neither() {
    let home = Home::new();
    let instance = Instance::at(home.path().join("data"));
    let _daemon = Daemon(
        home.uniji(&["daemon", "--data-dir"])
            .arg(instance.data_dir())
            .spawn()
            .expect("spawns the daemon"),
    );
    let mut up = false;
    for _ in 0..200 {
        if let Ok(Some(_)) = uniji_client::daemon::connect_existing(
            &instance.socket(),
            &Implementation::new("test", "0"),
        )
        .await
        {
            up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(up, "no daemon came up at {}", instance.socket().display());
    tokio::time::sleep(Duration::from_secs(1)).await;

    let asked = home.proxy.asked();
    assert!(
        !asked.iter().any(|host| host == REGISTRY || host == NPM),
        "{asked:?}"
    );
}
