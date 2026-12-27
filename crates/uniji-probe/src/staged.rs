//! What the probes of a staged backend share, in this crate's tests and in a translator's own.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Command;

use uniji_server::pipe::{Delivery, Pipe};

use crate::daemon::Daemon;
use crate::{Reading, Wire, write_jsonl};

/// The recorded turn a backend's agent plays, among this crate's fixtures.
pub const TAPE: &str = "upgrade-probe.tape.jsonl";
/// The program that plays it as an ACP agent, looked up on `PATH`.
pub const PLAYER: &str = "acp-cassette";

/// A translator's in-process pipe, as a [`Wire`].
#[derive(Debug)]
pub struct PipeWire(pub Pipe);

impl Wire for PipeWire {
    fn send(&mut self, frame: String) -> impl Future<Output = anyhow::Result<()>> {
        std::future::ready(
            self.0
                .send(frame)
                .map_err(|_| anyhow::anyhow!("the pipe closed")),
        )
    }

    async fn next(&mut self) -> Option<String> {
        match self.0.next().await {
            Delivery::Frame(frame) => Some(frame),
            Delivery::Closed(_) => None,
        }
    }
}

/// The value of a variable a probe cannot run without.
pub fn required(var: &str) -> String {
    std::env::var(var)
        .unwrap_or_else(|_| panic!("{var} is unset; run through `just backend-check`"))
}

/// The tape a probe's agent plays: `UNIJI_PROBE_TAPE`, or [`TAPE`].
pub fn tape() -> PathBuf {
    std::env::var_os("UNIJI_PROBE_TAPE").map_or_else(
        || {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures")
                .join(TAPE)
        },
        PathBuf::from,
    )
}

/// [`PLAYER`], once it has run.
pub fn player() -> &'static str {
    if let Err(error) = Command::new(PLAYER).arg("--version").output() {
        panic!("{PLAYER} did not run: {error}");
    }
    PLAYER
}

/// Records the group of `daemon` where the check can stop it.
pub fn announce(daemon: &Daemon) {
    if let Some(path) = std::env::var_os("UNIJI_PROBE_PGID") {
        daemon
            .announce(Path::new(&path))
            .expect("the group id is written");
    }
}

/// Writes the readings, then fails on any of `cases` that is not one that passed.
pub fn settle(results: &str, readings: &[Reading], cases: &[&str]) {
    write_jsonl(Path::new(results), readings).expect("results written");
    let failed: Vec<&&str> = cases
        .iter()
        .filter(|case| {
            !readings
                .iter()
                .any(|reading| reading.case == **case && reading.ok)
        })
        .collect();
    assert!(
        failed.is_empty(),
        "failed or absent: {failed:?}\n{readings:#?}"
    );
}
