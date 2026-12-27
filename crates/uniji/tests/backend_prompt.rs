//! The password prompt of `uniji server add` puts the terminal back when it is
//! interrupted, on a real pseudo-terminal.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::fs::File;
use std::os::fd::OwnedFd;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use rustix::process::{Pid, Signal, kill_process};
use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
use rustix::termios::{LocalModes, tcgetattr};

fn echoes(terminal: &File) -> bool {
    tcgetattr(terminal)
        .expect("reads the terminal")
        .local_modes
        .contains(LocalModes::ECHO)
}

fn interrupted_prompt(signal: Signal, code: i32) {
    let main: OwnedFd = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).expect("opens a pty");
    grantpt(&main).expect("grants");
    unlockpt(&main).expect("unlocks");
    let name = ptsname(&main, Vec::new()).expect("names");
    let terminal = File::options()
        .read(true)
        .write(true)
        .open(name.to_str().expect("utf-8"))
        .expect("opens the terminal side");
    assert!(echoes(&terminal));
    // Turning echo off waits for the prompt to drain, so something must read it.
    let mut reader = File::from(main.try_clone().expect("dup"));
    std::thread::spawn(move || std::io::copy(&mut reader, &mut std::io::sink()));

    let home = tempfile::tempdir().expect("tempdir");
    let mut child = Command::new(env!("CARGO_BIN_EXE_uniji"))
        .args([
            "server",
            "add",
            "--kind",
            "ahp",
            "--address",
            "desk",
            "--data-dir",
        ])
        .arg(home.path().join("data"))
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", home.path().join("config"))
        .stdin(Stdio::from(terminal.try_clone().expect("dup")))
        .stdout(Stdio::from(terminal.try_clone().expect("dup")))
        .stderr(Stdio::from(terminal.try_clone().expect("dup")))
        .spawn()
        .expect("spawns uniji");

    let deadline = Instant::now() + Duration::from_secs(30);
    while echoes(&terminal) {
        assert!(
            Instant::now() < deadline,
            "the prompt never turned echo off"
        );
        assert!(
            child.try_wait().expect("polls").is_none(),
            "uniji exited before prompting"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    kill_process(Pid::from_child(&child), signal).expect("signals");
    let status = child.wait().expect("waits");

    assert_eq!(status.code(), Some(code), "{status:?}");
    assert!(echoes(&terminal), "echo is still off after {signal:?}");
    assert!(
        !home
            .path()
            .join("config")
            .join("uniji")
            .join("config.toml")
            .exists()
    );
    drop(main);
}

#[test]
fn an_interrupted_prompt_turns_echo_back_on() {
    interrupted_prompt(Signal::INT, 130);
}

#[test]
fn a_terminated_prompt_turns_echo_back_on() {
    interrupted_prompt(Signal::TERM, 143);
}
