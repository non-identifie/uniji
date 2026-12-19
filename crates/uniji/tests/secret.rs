//! `uniji tool secret set` keeps a named secret in the instance's `secrets.json`, read
//! back by the daemon's reader.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};

use uniji_config::Instance;

fn spawn_set(home: &Path, name: &str, value: &str) -> Child {
    let mut child = Command::new(env!("CARGO_BIN_EXE_uniji"))
        .args(["tool", "secret", "set", name, "--data-dir"])
        .arg(home.join("data"))
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join("config"))
        .env_remove("UNIJI_INSTANCE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawns uniji");
    let mut stdin = child.stdin.take().expect("stdin");
    writeln!(stdin, "{value}").expect("writes the value");
    child
}

fn set(home: &Path, name: &str, value: &str) -> Output {
    let output = spawn_set(home, name, value)
        .wait_with_output()
        .expect("waits");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).expect("stat").permissions().mode() & 0o777
}

#[test]
fn set_creates_the_file_at_0600_and_keeps_the_mode_across_a_rewrite() {
    let home = tempfile::tempdir().expect("tempdir");
    let secrets = Instance::at(home.path().join("data")).secrets();
    set(home.path(), "github", "first");
    assert_eq!(mode(secrets.path()), 0o600);
    set(home.path(), "github", "second");
    assert_eq!(mode(secrets.path()), 0o600);
    assert_eq!(
        secrets.get("github").expect("reads").as_deref(),
        Some("second")
    );
}

#[test]
fn two_concurrent_sets_on_different_names_are_both_kept() {
    let home = tempfile::tempdir().expect("tempdir");
    let children: Vec<Child> = (0..8)
        .map(|n| spawn_set(home.path(), &format!("name-{n}"), &format!("value-{n}")))
        .collect();
    for child in children {
        let output = child.wait_with_output().expect("waits");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let secrets = Instance::at(home.path().join("data")).secrets();
    for n in 0..8 {
        assert_eq!(
            secrets.get(&format!("name-{n}")).expect("reads"),
            Some(format!("value-{n}"))
        );
    }
}

#[test]
fn the_value_read_from_stdin_is_never_printed() {
    let home = tempfile::tempdir().expect("tempdir");
    let value = "hunter2-do-not-print";
    let output = set(home.path(), "linear", value);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stdout.contains("linear"), "{stdout}");
    assert!(!stdout.contains(value), "{stdout}");
    assert!(!stderr.contains(value), "{stderr}");
}

#[test]
fn an_empty_value_keeps_nothing() {
    let home = tempfile::tempdir().expect("tempdir");
    let output = spawn_set(home.path(), "linear", "")
        .wait_with_output()
        .expect("waits");
    assert!(!output.status.success());
    let secrets = Instance::at(home.path().join("data")).secrets();
    assert!(!secrets.path().exists());
}

#[test]
fn a_malformed_file_is_refused_without_printing_what_it_holds() {
    let home = tempfile::tempdir().expect("tempdir");
    let secrets = Instance::at(home.path().join("data")).secrets();
    std::fs::create_dir_all(home.path().join("data")).expect("creates");
    std::fs::write(secrets.path(), r#""ghp_held_at_the_top""#).expect("writes");
    let output = spawn_set(home.path(), "linear", "new-value")
        .wait_with_output()
        .expect("waits");
    assert!(!output.status.success());
    let printed = [output.stdout, output.stderr].concat();
    let printed = String::from_utf8_lossy(&printed);
    assert!(printed.contains("is not a secrets file"), "{printed}");
    assert!(!printed.contains("ghp_held_at_the_top"), "{printed}");
    assert!(!printed.contains("new-value"), "{printed}");
}

mod on_a_terminal {
    use std::fs::File;
    use std::io::{Read as _, Write as _};
    use std::os::fd::OwnedFd;
    use std::process::{Command, Stdio};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
    use rustix::termios::{LocalModes, tcgetattr};
    use uniji_config::Instance;

    fn echoes(terminal: &File) -> bool {
        tcgetattr(terminal)
            .expect("reads the terminal")
            .local_modes
            .contains(LocalModes::ECHO)
    }

    fn wait_for(shown: &Mutex<Vec<u8>>, text: &str) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !String::from_utf8_lossy(&shown.lock().unwrap()).contains(text) {
            assert!(Instant::now() < deadline, "{text:?} never showed");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn echo_is_off_once_the_prompt_shows_and_a_value_typed_then_is_kept_unshown() {
        let main: OwnedFd = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).expect("opens a pty");
        grantpt(&main).expect("grants");
        unlockpt(&main).expect("unlocks");
        let name = ptsname(&main, Vec::new()).expect("names");
        let terminal = File::options()
            .read(true)
            .write(true)
            .open(name.to_str().expect("utf-8"))
            .expect("opens the terminal side");
        let shown = Arc::new(Mutex::new(Vec::new()));
        let mut reader = File::from(main.try_clone().expect("dup"));
        let sink = Arc::clone(&shown);
        std::thread::spawn(move || {
            let mut buf = [0; 256];
            while let Ok(read @ 1..) = reader.read(&mut buf) {
                sink.lock().unwrap().extend_from_slice(&buf[..read]);
            }
        });

        let home = tempfile::tempdir().expect("tempdir");
        let mut child = Command::new(env!("CARGO_BIN_EXE_uniji"))
            .args(["tool", "secret", "set", "linear", "--data-dir"])
            .arg(home.path().join("data"))
            .env("HOME", home.path())
            .env("XDG_CONFIG_HOME", home.path().join("config"))
            .stdin(Stdio::from(terminal.try_clone().expect("dup")))
            .stdout(Stdio::from(terminal.try_clone().expect("dup")))
            .stderr(Stdio::from(terminal.try_clone().expect("dup")))
            .spawn()
            .expect("spawns uniji");

        wait_for(&shown, "Secret linear: ");
        assert!(!echoes(&terminal), "the prompt showed with echo still on");
        File::from(main.try_clone().expect("dup"))
            .write_all(b"typed-at-once\n")
            .expect("types");
        assert!(child.wait().expect("waits").success());
        wait_for(&shown, "Kept secret linear");
        let shown = String::from_utf8_lossy(&shown.lock().unwrap()).into_owned();
        assert!(!shown.contains("typed-at-once"), "{shown}");
        assert_eq!(
            Instance::at(home.path().join("data"))
                .secrets()
                .get("linear")
                .expect("reads")
                .as_deref(),
            Some("typed-at-once")
        );
        assert!(echoes(&terminal));
    }
}
