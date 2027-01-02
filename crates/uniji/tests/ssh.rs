//! A declared `ssh` backend, reached through a fake `ssh` on `PATH` that runs
//! its command as the remote shell would: `uniji connect` against a daemon in
//! this process.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use crate::support::{self, configure, serve_holding};

/// An `ssh` that records its arguments in `seen` and runs what follows
/// `-T -o BatchMode=yes <address>` with `sh -c`, as sshd hands a command to the
/// login shell.
fn fake_ssh(bin: &Path, seen: &Path) {
    std::fs::create_dir_all(bin).expect("a bin dir");
    let ssh = bin.join("ssh");
    std::fs::write(
        &ssh,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" > '{}'\nshift 4\nexec sh -c \"$*\"\n",
            seen.display()
        ),
    )
    .expect("writes the fake");
    std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o755)).expect("executable");
}

#[tokio::test(flavor = "multi_thread")]
async fn session_list_reaches_a_daemon_through_ssh_and_connect() {
    let remote = tempfile::tempdir().expect("tempdir");
    let remote_data = remote.path().join("data");
    serve_holding(&remote_data, &remote_data, "Over SSH").await;

    let home = tempfile::tempdir().expect("tempdir");
    let seen = home.path().join("ssh-argv");
    fake_ssh(&home.path().join("bin"), &seen);
    let uniji = env!("CARGO_BIN_EXE_uniji");
    configure(
        home.path(),
        &format!(
            "[servers.attic]\nkind = \"ssh\"\naddress = \"attic\"\n[servers.attic.ssh]\ncommand = \"{uniji} --data-dir {}\"\n",
            remote_data.display()
        ),
    );
    let path = format!(
        "{}:{}",
        home.path().join("bin").display(),
        std::env::var("PATH").unwrap_or_default()
    );

    let output = tokio::task::spawn_blocking({
        let home = home.path().to_path_buf();
        move || {
            support::uniji(&home)
                .args(["--data-dir"])
                .arg(home.join("data"))
                .args(["session", "list", "--server", "attic"])
                .env("PATH", path)
                .output()
                .expect("runs uniji")
        }
    })
    .await
    .expect("joins");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(stdout.contains("Over SSH"), "{stdout}");
    let argv = std::fs::read_to_string(&seen).expect("the fake ssh ran");
    assert!(
        argv.starts_with(&format!("-T -o BatchMode=yes attic {uniji} --data-dir ")),
        "{argv}"
    );
    assert!(argv.trim_end().ends_with(" connect"), "{argv}");
    assert!(
        !home.path().join("data").join("uniji.sock").exists(),
        "no local daemon was started"
    );
}

/// sshd keeps the relay's stdin open while the far client lives, so the relay
/// must end on the daemon's side closing alone, or the client never sees EOF.
#[tokio::test(flavor = "multi_thread")]
async fn connect_exits_when_the_daemon_hangs_up_while_stdin_stays_open() {
    let home = tempfile::tempdir().expect("tempdir");
    let instance = uniji_config::Instance::at(home.path().join("data"));
    std::fs::create_dir_all(instance.data_dir()).expect("a data dir");
    let listener = tokio::net::UnixListener::bind(instance.socket()).expect("binds");
    let hang_up = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accepts");
        drop(stream);
    });

    let mut relay = support::uniji(home.path())
        .arg("--data-dir")
        .arg(instance.data_dir())
        .arg("connect")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("runs uniji connect");
    let _held_open = relay.stdin.take();
    hang_up.await.expect("the daemon side hangs up");

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = relay.try_wait().expect("polls") {
            break status;
        }
        if std::time::Instant::now() > deadline {
            let _ = relay.kill();
            panic!("uniji connect outlived the daemon's side of the link");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(status.success(), "{status}");
}
