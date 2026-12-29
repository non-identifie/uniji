//! What `uniji` exits with.

use std::process::ExitCode;

/// A kind of failure a script acts on. A new kind takes the next number, and a
/// number is never reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum ExitKind {
    Failed,
    Usage,
    NoDaemon,
    AgentUnavailable,
    TurnFailed,
    RequiresAction,
    SessionBusy,
    Interrupted,
    TimedOut,
    Refused,
    NotFound,
    NotPending,
}

impl ExitKind {
    pub(crate) const ALL: [Self; 12] = [
        Self::Failed,
        Self::Usage,
        Self::NoDaemon,
        Self::AgentUnavailable,
        Self::TurnFailed,
        Self::RequiresAction,
        Self::SessionBusy,
        Self::Interrupted,
        Self::TimedOut,
        Self::Refused,
        Self::NotFound,
        Self::NotPending,
    ];

    /// The row of the design page's exit-code table, which a test holds it to.
    #[must_use]
    pub(crate) const fn meaning(self) -> &'static str {
        match self {
            Self::Failed => "Failed, for a reason not listed below.",
            Self::Usage => "Used wrongly.",
            Self::NoDaemon => "No daemon or server to talk to.",
            Self::AgentUnavailable => "The agent is unavailable.",
            Self::TurnFailed => "The turn failed.",
            Self::RequiresAction => "A person is needed.",
            Self::SessionBusy => "The session is busy.",
            Self::Interrupted => "Interrupted.",
            Self::TimedOut => "Timed out.",
            Self::Refused => "The server refused this client.",
            Self::NotFound => "No such session, device, agent host or plugin.",
            Self::NotPending => "The request no longer waits for an answer.",
        }
    }

    #[must_use]
    pub(crate) const fn code(self) -> u8 {
        match self {
            Self::Failed => 1,
            Self::Usage => 2,
            Self::NoDaemon => 3,
            Self::AgentUnavailable => 4,
            Self::TurnFailed => 5,
            Self::RequiresAction => 6,
            Self::SessionBusy => 7,
            Self::Interrupted => 130,
            Self::TimedOut => 8,
            Self::Refused => 9,
            Self::NotFound => 10,
            Self::NotPending => 11,
        }
    }
}

/// An error that knows its exit code. Carried inside `anyhow`, so context added
/// on the way up keeps the kind.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub(crate) struct Failure {
    pub(crate) kind: ExitKind,
    pub(crate) message: String,
}

impl Failure {
    pub(crate) fn error(kind: ExitKind, message: impl Into<String>) -> anyhow::Error {
        Self {
            kind,
            message: message.into(),
        }
        .into()
    }

    /// The adapter dying mid-turn reads the same whichever frame reports it.
    #[must_use]
    pub(crate) fn adapter_exited() -> anyhow::Error {
        Self::error(
            ExitKind::AgentUnavailable,
            "the agent exited before the turn finished",
        )
    }
}

#[must_use]
pub(crate) fn no_session(id: &str) -> anyhow::Error {
    Failure::error(
        ExitKind::NotFound,
        format!("no session {id}; `uniji session list` shows them"),
    )
}

#[must_use]
pub(crate) fn no_device(who: &str) -> anyhow::Error {
    Failure::error(
        ExitKind::NotFound,
        format!("no paired device named or numbered {who}; `uniji device list` shows them"),
    )
}

#[must_use]
pub(crate) fn no_adapter_host(name: &str) -> anyhow::Error {
    Failure::error(
        ExitKind::NotFound,
        format!("no agent host named {name}; `uniji agent-host list` shows them"),
    )
}

/// `place` is the folder of plugins, when one is read.
#[must_use]
pub(crate) fn no_plugin(folder: &str, place: Option<&str>) -> anyhow::Error {
    let place = place.map_or_else(|| "no folder is read".into(), |place| format!("in {place}"));
    Failure::error(
        ExitKind::NotFound,
        format!("no plugin {folder}, {place}; `uniji plugin list` shows them"),
    )
}

/// Marks `error` as the backend refusing this client, keeping its message and its causes as text.
#[must_use]
pub fn refused(error: anyhow::Error) -> anyhow::Error {
    classify(ExitKind::Refused, error)
}

/// An error for a command used wrongly.
#[must_use]
pub fn usage(message: impl Into<String>) -> anyhow::Error {
    Failure::error(ExitKind::Usage, message)
}

/// Marks `error` as `kind`, keeping its message and its causes as text: the
/// causes cannot be walked or downcast afterwards.
pub(crate) fn classify(kind: ExitKind, error: anyhow::Error) -> anyhow::Error {
    if kind_of(&error).is_some() {
        return error;
    }
    Failure::error(kind, format!("{error:#}"))
}

fn kind_of(error: &anyhow::Error) -> Option<ExitKind> {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<Failure>())
        .map(|failure| failure.kind)
}

#[must_use]
pub(crate) fn exit_kind(error: &anyhow::Error) -> ExitKind {
    kind_of(error).unwrap_or(ExitKind::Failed)
}

#[must_use]
/// The exit code `error` ends the program with.
pub fn code_of(error: &anyhow::Error) -> u8 {
    exit_kind(error).code()
}

/// The reader of standard output closed it, as `uniji docs | head -1` does: what it wanted
/// is printed, so the run succeeded.
#[derive(Debug, thiserror::Error)]
#[error("standard output was closed")]
pub(crate) struct StdoutClosed;

/// Writes what `print` prints to standard output in one go, after it succeeded, so a reader
/// closing the pipe early is [`StdoutClosed`] rather than `Broken pipe`.
///
/// # Errors
///
/// When `print` fails or standard output cannot be written.
pub(crate) fn printed(
    print: impl FnOnce(&mut Vec<u8>) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    use std::io::Write;
    let mut text = Vec::new();
    print(&mut text)?;
    let mut stdout = std::io::stdout().lock();
    closed_or(stdout.write_all(&text).and_then(|()| stdout.flush()))
}

pub(crate) fn closed_or(written: std::io::Result<()>) -> anyhow::Result<()> {
    match written {
        Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => Err(StdoutClosed.into()),
        written => Ok(written?),
    }
}

/// One line on standard error, the program's name first, then the exit code.
pub fn report(result: anyhow::Result<()>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error)
            if error
                .chain()
                .any(<dyn std::error::Error>::is::<StdoutClosed>) =>
        {
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!(
                "uniji: {}",
                crate::terminal::on_stderr(&format!("{error:#}"))
            );
            ExitCode::from(code_of(&error))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_kind_survives_context() {
        let error = Failure::error(ExitKind::SessionBusy, "busy").context("running");
        assert_eq!(code_of(&error), 7);
        assert_eq!(format!("{error:#}"), "running: busy");
    }

    #[test]
    fn exit_six_names_a_person_needed() {
        let kind = ExitKind::RequiresAction;
        assert_eq!(kind.code(), 6);
        assert_eq!(kind.meaning(), "A person is needed.");
        assert_eq!(
            serde_json::to_value(kind).expect("a kind"),
            "requiresAction"
        );
    }

    #[test]
    fn exit_ten_names_what_does_not_exist() {
        let kind = ExitKind::NotFound;
        assert_eq!(kind.code(), 10);
        assert_eq!(
            kind.meaning(),
            "No such session, device, agent host or plugin."
        );
        assert_eq!(serde_json::to_value(kind).expect("a kind"), "notFound");
        for error in [
            no_session("s1"),
            no_device("kitchen-ipad"),
            no_adapter_host("claude.2"),
            no_plugin("notes", None),
        ] {
            assert_eq!(code_of(&error), 10, "{error:#}");
        }
    }

    #[test]
    fn an_untyped_error_is_one() {
        assert_eq!(code_of(&anyhow::anyhow!("no")), 1);
    }

    #[test]
    fn a_closed_stdout_succeeds_and_another_broken_pipe_fails() {
        let closed = closed_or(Err(std::io::ErrorKind::BrokenPipe.into())).unwrap_err();
        assert_eq!(report(Err(closed.context("printing"))), ExitCode::SUCCESS);
        let socket: anyhow::Error = std::io::Error::from(std::io::ErrorKind::BrokenPipe).into();
        assert_eq!(report(Err(socket)), ExitCode::from(1));
    }

    #[test]
    fn classifying_keeps_an_existing_kind() {
        let error = classify(ExitKind::NoDaemon, Failure::adapter_exited());
        assert_eq!(code_of(&error), 4);
    }
}
