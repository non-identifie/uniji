//! A `codex app-server` asked a few things over its standard streams, JSON-RPC one line each.

use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::process::CommandExt as _;
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

/// Long enough for `npx` to fetch the adapter that brings Codex.
pub(super) const WITHIN: Duration = Duration::from_secs(120);

/// What it has to leave by itself once its input closes.
const LEAVES_WITHIN: Duration = Duration::from_secs(2);

pub(super) struct AppServer {
    child: Child,
    input: Option<ChildStdin>,
    lines: Receiver<String>,
    asked: u64,
    deadline: Instant,
}

impl AppServer {
    /// Starts `program`'s app server on the Codex home `home`, and greets it.
    pub(super) fn start(program: &[String], home: &Path, within: Duration) -> Result<Self, String> {
        let (name, words) = program.split_first().ok_or("no program is named")?;
        let mut child = Command::new(name)
            .args(words)
            .arg("app-server")
            .current_dir(home)
            .env("CODEX_HOME", home)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .map_err(|error| format!("`{name}` did not start: {error}"))?;
        let input = child.stdin.take();
        let output = child.stdout.take();
        let (sender, lines) = channel();
        std::thread::spawn(move || {
            let lines = output.map(|output| BufReader::new(output).lines());
            for line in lines.into_iter().flatten().map_while(Result::ok) {
                if sender.send(line).is_err() {
                    return;
                }
            }
        });
        let mut server = Self {
            child,
            input,
            lines,
            asked: 0,
            deadline: Instant::now() + within,
        };
        let client = json!({"name": "uniji", "version": env!("CARGO_PKG_VERSION")});
        server.ask("initialize", &json!({"clientInfo": client}))?;
        server.send(&json!({"method": "initialized"}))?;
        Ok(server)
    }

    fn send(&mut self, message: &Value) -> Result<(), String> {
        let input = self.input.as_mut().ok_or("Codex's input is closed")?;
        writeln!(input, "{message}")
            .and_then(|()| input.flush())
            .map_err(|error| format!("Codex stopped listening: {error}"))
    }

    /// What it answers `method`, past anything else it says meanwhile.
    pub(super) fn ask(&mut self, method: &str, params: &Value) -> Result<Value, String> {
        self.asked += 1;
        let id = self.asked;
        self.send(&json!({"id": id, "method": method, "params": params}))?;
        loop {
            let left = self.deadline.saturating_duration_since(Instant::now());
            // `recv_timeout(0)` still hands over a queued line.
            let line = if left.is_zero() {
                Err(RecvTimeoutError::Timeout)
            } else {
                self.lines.recv_timeout(left)
            };
            let line = line.map_err(|error| match error {
                RecvTimeoutError::Timeout => {
                    format!("Codex gave no answer to `{method}` in time")
                }
                RecvTimeoutError::Disconnected => {
                    format!("Codex ended without an answer to `{method}`")
                }
            })?;
            let Ok(mut said) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if said["id"] != id || said.get("method").is_some() {
                continue;
            }
            return match said.get("error") {
                Some(error) => Err(format!("Codex refused `{method}`: {error}")),
                None => Ok(said["result"].take()),
            };
        }
    }
}

impl Drop for AppServer {
    fn drop(&mut self) {
        self.input = None;
        let deadline = Instant::now() + LEAVES_WITHIN;
        while Instant::now() < deadline {
            if !matches!(self.child.try_wait(), Ok(None)) {
                return;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        if let Some(group) = i32::try_from(self.child.id())
            .ok()
            .and_then(rustix::process::Pid::from_raw)
        {
            let _ = rustix::process::kill_process_group(group, rustix::process::Signal::KILL);
        }
        let _ = self.child.wait();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_that_talks_without_answering_is_left_at_the_deadline() {
        let home = tempfile::tempdir().expect("a home");
        let talks = ["sh", "-c", "while echo '{}'; do :; done"].map(str::to_string);
        let began = Instant::now();
        let error = AppServer::start(&talks, home.path(), Duration::from_millis(50)).err();
        assert!(error.expect("no answer").contains("`initialize`"));
        assert!(began.elapsed() < WITHIN / 4, "{:?}", began.elapsed());
    }
}
