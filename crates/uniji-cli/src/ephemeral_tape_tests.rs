//! `run --ephemeral` driven end to end against a tape, through the same path the
//! command takes. `#[ignore]`d like the daemon's tape tests, which say how to run it.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::AsyncWrite;
use uniji_protocol::initialize::AdvertisedAgent;

use crate::{print, terminal};

/// Records the reply, and whether the tape player was this process's child
/// when the reply first reached it.
struct Watched {
    reply: Vec<u8>,
    tape: PathBuf,
    player_was_child: Option<bool>,
}

impl Watched {
    fn player_is_child(&self) -> bool {
        std::process::Command::new("pgrep")
            .arg("-P")
            .arg(std::process::id().to_string())
            .arg("-f")
            .arg(&self.tape)
            .stdout(std::process::Stdio::null())
            .status()
            .expect("pgrep runs")
            .success()
    }
}

impl AsyncWrite for Watched {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.player_was_child.is_none() && !buf.is_empty() {
            self.player_was_child = Some(self.player_is_child());
        }
        self.reply.extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl terminal::Output for Watched {
    fn is_terminal(&self) -> bool {
        false
    }
}

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../uniji-daemon/tests/fixtures/acp")
        .join(name)
}

fn files_under(dir: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(dir)
        .expect("the data dir is readable")
        .map(|entry| entry.expect("an entry").path())
        .collect()
}

#[tokio::test]
#[ignore = "needs the tape player UNIJI_TAPE_PLAYER names; run with --ignored"]
async fn an_ephemeral_run_prints_the_reply_and_leaves_nothing_behind() {
    let player =
        std::env::var("UNIJI_TAPE_PLAYER").expect("UNIJI_TAPE_PLAYER names the tape player");
    let tapes = tempfile::tempdir().expect("a tape dir");
    let tape = tapes.path().join("ephemeral-turn.tape.jsonl");
    std::fs::copy(fixture("command-runner-turn.tape.jsonl"), &tape).expect("the tape is copied");
    let data_dir = tempfile::tempdir().expect("a data dir");
    let command = format!(
        "{player} play {} --pace none --strict",
        shell_words::quote(tape.to_str().expect("a UTF-8 temp path"))
    );

    let core = uniji_daemon::ephemeral::serve_under(
        vec![AdvertisedAgent::new("tape", command)],
        uniji_daemon::session_meta::SessionMeta::default(),
        &uniji_daemon::adapter_env::AdapterEnv::default(),
        data_dir.path(),
        semver::Version::new(0, 1, 0),
    )
    .expect("the core starts");
    let mut out = Watched {
        reply: Vec::new(),
        tape,
        player_was_child: None,
    };
    let request = print::PrintRequest {
        prompt: "hello".to_string(),
        target: print::Target::New {
            agent: None,
            cwd: tapes.path().to_path_buf(),
            unattended: false,
        },
        permissions: print::Permissions::Fail,
        timeout: None,
    };
    let ran = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        super::print_on_core(
            core,
            &super::client_implementation(),
            request,
            &mut out,
            &mut print::Seen::default(),
        ),
    )
    .await
    .expect("the run ends");

    ran.expect("the run succeeds");
    assert_eq!(String::from_utf8(out.reply).unwrap(), "from the tape\n");
    assert_eq!(
        out.player_was_child,
        Some(true),
        "the adapter is this process's child, not an adapter host's"
    );
    assert_eq!(files_under(data_dir.path()), Vec::<PathBuf>::new());
}
