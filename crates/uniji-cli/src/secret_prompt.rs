//! Reading a password without a flag, so it never lands in shell history, and
//! the name a daemon lists this machine under.

use std::io::{BufRead, IsTerminal as _, Write as _};
use std::sync::{Mutex, OnceLock};

use anyhow::{Context, Result, bail};
use rustix::termios::{LocalModes, OptionalActions, Termios, tcgetattr, tcsetattr};
use tokio::signal::unix::{SignalKind, signal};

/// The settings to put back if the process is interrupted while echo is off.
static INTERRUPTED_RESTORES: Mutex<Option<Termios>> = Mutex::new(None);
static ON_SIGNAL: OnceLock<()> = OnceLock::new();

/// The first line, without its line ending.
pub(crate) fn read_line(input: &mut impl BufRead) -> Result<String> {
    let mut line = String::new();
    input.read_line(&mut line).context("reading stdin")?;
    Ok(line.trim_end_matches(['\r', '\n']).to_string())
}

/// Asks on the terminal with echo off, restoring it whatever happens.
pub(crate) fn ask_terminal(what: &str) -> Result<String> {
    let stdin = std::io::stdin();
    if !stdin.is_terminal() {
        bail!("no terminal to ask for the {what} on: pass --password-stdin");
    }
    let saved = tcgetattr(&stdin).context("reading the terminal's settings")?;
    let mut silent = saved.clone();
    silent.local_modes.remove(LocalModes::ECHO);
    restore_on_signal()?;
    *restores() = Some(saved.clone());
    if let Err(err) = tcsetattr(&stdin, OptionalActions::Flush, &silent) {
        *restores() = None;
        return Err(err).context("turning echo off");
    }
    let answer = prompt(what).and_then(|()| read_line(&mut stdin.lock()));
    let restored = tcsetattr(&stdin, OptionalActions::Now, &saved);
    *restores() = None;
    eprintln!();
    echo_restored(restored)?;
    answer
}

fn echo_restored(restored: rustix::io::Result<()>) -> Result<()> {
    restored.context("turning echo back on; if typing stays hidden, run `stty echo`")
}

fn prompt(what: &str) -> Result<()> {
    eprint!("{what}: ");
    std::io::stderr().flush().context("showing the prompt")
}

fn restores() -> std::sync::MutexGuard<'static, Option<Termios>> {
    INTERRUPTED_RESTORES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// SIGINT and SIGTERM end the process as their default would, after putting the
/// terminal back. Kept for the process's life: tokio never uninstalls a handler,
/// so dropping it would leave both signals ignored.
fn restore_on_signal() -> Result<()> {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return Ok(());
    };
    if ON_SIGNAL.get().is_some() {
        return Ok(());
    }
    let _entered = runtime.enter();
    let mut interrupt = signal(SignalKind::interrupt()).context("watching for SIGINT")?;
    let mut terminate = signal(SignalKind::terminate()).context("watching for SIGTERM")?;
    runtime.spawn(async move {
        let code = tokio::select! {
            _ = interrupt.recv() => 130,
            _ = terminate.recv() => 143,
        };
        if let Some(saved) = restores().take() {
            let restored = tcsetattr(std::io::stdin(), OptionalActions::Now, &saved);
            eprintln!();
            if let Err(err) = echo_restored(restored) {
                eprintln!("{err:#}");
            }
        }
        std::process::exit(code);
    });
    let _ = ON_SIGNAL.set(());
    Ok(())
}

/// The host's name, without macOS's `.local`.
pub fn device_name() -> String {
    let uname = rustix::system::uname();
    let name = uname.nodename().to_string_lossy();
    let name = name.strip_suffix(".local").unwrap_or(&name);
    if name.is_empty() {
        "uniji".to_string()
    } else {
        name.to_string()
    }
}

/// [`device_name`] up to its first dot: a network's domain says nothing to a person.
pub(crate) fn short_host_name() -> String {
    let name = device_name();
    name.split('.').next().unwrap_or(&name).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_is_read_without_its_ending_and_nothing_after_it() {
        assert_eq!(
            read_line(&mut "hunter2\r\nnext\n".as_bytes()).expect("reads"),
            "hunter2"
        );
        assert_eq!(read_line(&mut "".as_bytes()).expect("reads"), "");
    }

    #[test]
    fn a_failed_echo_restore_tells_the_person_how_to_get_echo_back() {
        let err = echo_restored(Err(rustix::io::Errno::IO)).expect_err("fails");
        assert!(format!("{err:#}").contains("stty echo"), "{err:#}");
    }

    #[test]
    fn a_device_is_named_after_its_host() {
        assert_ne!(device_name(), "");
        assert!(!short_host_name().contains('.'));
    }
}
