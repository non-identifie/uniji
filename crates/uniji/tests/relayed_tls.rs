//! The released binary, which links two crypto providers, opens TLS to a server it relays.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::{Command, Stdio};
use std::time::Duration;

use tokio::io::AsyncReadExt as _;
use uniji_config::{Credential, Instance, SecretStore};
use uniji_protocol::initialize::Implementation;

const TLS_HANDSHAKE_RECORD: u8 = 0x16;

#[tokio::test]
async fn a_relayed_wss_server_is_dialled_over_tls_and_its_failure_has_a_reason() {
    let far = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a free port");
    let address = format!("wss://{}", far.local_addr().expect("bound"));
    let opened = tokio::spawn(async move {
        let (mut stream, _) = far.accept().await.expect("the daemon dials");
        stream.read_u8().await
    });
    let home = tempfile::tempdir().expect("tempdir");
    let file = home.path().join("config/uniji/config.toml");
    std::fs::create_dir_all(file.parent().expect("parent")).expect("dir");
    let table = format!("[servers.far]\nkind = \"uniji\"\naddress = \"{address}\"\nrelay = true\n");
    std::fs::write(&file, table).expect("writes");
    let instance = Instance::at(home.path().join("data"));
    let credential = Credential {
        token: Some("device-token-for-the-test".to_string()),
        ..Credential::default()
    };
    SecretStore::at(instance.data_dir().join("secrets.json"))
        .set_server("far", credential)
        .expect("keeps the credential");
    let mut daemon = Command::new(env!("CARGO_BIN_EXE_uniji"))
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

    let greeted = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let client = Implementation::new("test", "0");
            if let Ok(Some(connection)) =
                uniji_client::daemon::connect_existing(&instance.socket(), &client).await
            {
                return connection;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    crate::support::stop(&mut daemon);

    let accepted = serde_json::to_value(greeted.expect("greeted").initialized).expect("encodes");
    let far = &accepted["capabilities"]["_meta"]["sh.uniji/backends"][1];
    assert_eq!(far["link"], "reconnecting", "{accepted}");
    let reason = far["reason"].as_str().unwrap_or_default();
    assert!(reason.contains(&address), "{far}");
    let first = opened.await.expect("the server ran").expect("a byte");
    assert_eq!(first, TLS_HANDSHAKE_RECORD);
}
