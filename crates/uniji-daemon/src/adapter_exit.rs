//! How an adapter ended, as far as the daemon could learn it, and what its sessions are told.

use std::fmt;
use std::iter::Peekable;
use std::str::Chars;

use rustix::process::Signal;
use uniji_protocol::RpcError;
use uniji_protocol::entry::{EntryBody, SessionFailure};

use uniji_adapter_host::attach::HostExit;

const STDERR_LINES: usize = 20;
const STDERR_CHARS: usize = 2000;
const CAUSE_CHARS: usize = 500;

/// The error an adapter's connection ends with, shown whole to a bring-up that failed and in
/// part to the sessions of one that did not. Its stderr is redacted here, once, so every
/// surface that shows it (transcript, clients, the sessions topic, the log) reads the same text.
#[derive(Debug, Default)]
pub(crate) struct AdapterExit {
    cause: Option<String>,
    host: Option<HostExit>,
    stderr: Option<String>,
}

impl AdapterExit {
    pub(crate) fn new(cause: Option<&anyhow::Error>, host: Option<HostExit>, stderr: &str) -> Self {
        Self {
            cause: cause.map(|cause| crate::redact::redactor().redact(&cause.to_string())),
            host,
            stderr: last_lines(&crate::redact::redactor().redact(&plain(stderr))),
        }
    }

    pub(crate) fn headline(&self, adapter: &str) -> String {
        match (self.host.and_then(how), &self.cause) {
            (Some(how), _) => format!("agent {adapter:?} {how}"),
            (None, Some(cause)) => {
                let cause: String = plain(cause).chars().take(CAUSE_CHARS).collect();
                format!("agent {adapter:?} exited: {cause}")
            }
            (None, None) => format!("agent {adapter:?} exited"),
        }
    }

    /// Never empty.
    pub(crate) fn stderr(&self) -> Option<&str> {
        self.stderr.as_deref()
    }
}

impl fmt::Display for AdapterExit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cause = self.cause.as_deref();
        f.write_str(cause.unwrap_or("the connection ended before it was ready"))?;
        match &self.stderr {
            Some(stderr) => write!(f, "\nagent stderr:\n{stderr}"),
            None => Ok(()),
        }
    }
}

impl std::error::Error for AdapterExit {}

/// The `_sh.uniji/error` a turn cut off by its adapter's exit records, and the `error` it ends
/// with.
pub(crate) fn turn_failure(headline: &str, stderr: Option<&str>) -> (EntryBody, RpcError) {
    let mut error = RpcError::agent_unavailable(headline);
    let mut recorded = uniji_server::turn::failure(&error);
    if let Some(stderr) = stderr {
        let failure = SessionFailure {
            category: "connection".to_string(),
            reason: None,
            details: Some(stderr.to_string()),
            actions: Vec::new(),
            resets_at: None,
        };
        error.data = Some(serde_json::json!({ crate::air_failure::ERROR_DATA_KEY: failure }));
        if let EntryBody::Error(body) = &mut recorded {
            body.failure = Some(failure);
        }
    }
    (recorded, error)
}

fn how(exit: HostExit) -> Option<String> {
    if let Some(code) = exit.code {
        return Some(format!("exited with code {code}"));
    }
    let signal = exit.signal?;
    Some(match name_of(signal) {
        Some(name) => format!("was ended by signal {signal} ({name})"),
        None => format!("was ended by signal {signal}"),
    })
}

fn name_of(signal: i32) -> Option<&'static str> {
    [
        (Signal::HUP, "SIGHUP"),
        (Signal::INT, "SIGINT"),
        (Signal::QUIT, "SIGQUIT"),
        (Signal::ILL, "SIGILL"),
        (Signal::TRAP, "SIGTRAP"),
        (Signal::ABORT, "SIGABRT"),
        (Signal::BUS, "SIGBUS"),
        (Signal::FPE, "SIGFPE"),
        (Signal::KILL, "SIGKILL"),
        (Signal::SEGV, "SIGSEGV"),
        (Signal::PIPE, "SIGPIPE"),
        (Signal::TERM, "SIGTERM"),
    ]
    .into_iter()
    .find_map(|(named, name)| (named.as_raw() == signal).then_some(name))
}

fn last_lines(raw: &str) -> Option<String> {
    let text = plain(raw);
    let lines: Vec<&str> = text.trim().lines().map(str::trim_end).collect();
    let kept = lines[lines.len().saturating_sub(STDERR_LINES)..].join("\n");
    let over = kept.chars().count().saturating_sub(STDERR_CHARS);
    let cut = if over == 0 {
        kept
    } else {
        format!("…{}", kept.chars().skip(over + 1).collect::<String>())
    };
    (!cut.is_empty()).then_some(cut)
}

/// `text` without terminal escape sequences and control characters other than line breaks
/// and tabs.
fn plain(text: &str) -> String {
    let mut plain = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(char) = chars.next() {
        match char {
            '\u{1b}' => skip_escape(&mut chars),
            '\r' if chars.peek().is_some_and(|next| *next != '\n') => plain.push('\n'),
            '\n' | '\t' => plain.push(char),
            char if char.is_control() => {}
            char => plain.push(char),
        }
    }
    plain
}

fn skip_escape(chars: &mut Peekable<Chars<'_>>) {
    match chars.next_if(|char| !char.is_control()) {
        Some('[') => {
            while chars
                .next_if(|char| ('\u{20}'..='\u{3f}').contains(char))
                .is_some()
            {}
            chars.next_if(|char| ('@'..='~').contains(char));
        }
        Some(']' | 'P' | 'X' | '^' | '_') => {
            while chars
                .next_if(|char| !matches!(char, '\u{7}' | '\u{1b}' | '\n'))
                .is_some()
            {}
            if chars.next_if_eq(&'\u{1b}').is_some() {
                chars.next_if_eq(&'\\');
            }
        }
        Some(' '..='/') => {
            chars.next_if(|char| !char.is_control());
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headline(code: Option<i32>, signal: Option<i32>) -> String {
        let exit = HostExit {
            seq: 0,
            code,
            signal,
        };
        AdapterExit::new(None, Some(exit), "").headline("a")
    }

    #[test]
    fn the_headline_says_how_the_adapter_exited() {
        assert_eq!(headline(Some(3), None), "agent \"a\" exited with code 3");
        assert_eq!(headline(Some(0), None), "agent \"a\" exited with code 0");
        assert_eq!(
            headline(None, Some(9)),
            "agent \"a\" was ended by signal 9 (SIGKILL)"
        );
        assert_eq!(headline(None, None), "agent \"a\" exited");
    }

    #[test]
    fn the_headline_falls_back_to_what_is_known() {
        assert_eq!(AdapterExit::default().headline("a"), "agent \"a\" exited");
        let caused = AdapterExit::new(Some(&anyhow::anyhow!("boom")), None, "");
        assert_eq!(caused.headline("a"), "agent \"a\" exited: boom");
    }

    #[test]
    fn a_known_status_outranks_the_connections_own_error() {
        let exit = AdapterExit::new(
            Some(&anyhow::anyhow!("ACP connection error")),
            Some(HostExit {
                code: Some(1),
                ..HostExit::default()
            }),
            "",
        );
        assert_eq!(exit.headline("a"), "agent \"a\" exited with code 1");
    }

    #[test]
    fn blank_stderr_is_no_detail() {
        for stderr in ["", "\n\n", "  \n\t\n", "\u{1b}[0m\n"] {
            assert_eq!(last_lines(stderr), None, "{stderr:?}");
        }
    }

    #[test]
    fn stderr_keeps_its_last_lines() {
        let long: Vec<String> = (0..100).map(|n| format!("line {n}")).collect();
        let kept = last_lines(&long.join("\n")).expect("lines");
        assert_eq!(kept.lines().count(), STDERR_LINES);
        assert_eq!(kept.lines().last(), Some("line 99"));
    }

    #[test]
    fn one_huge_stderr_line_is_cut_at_its_start() {
        let kept = last_lines(&format!("{}the reason", "é".repeat(50_000))).expect("a line");
        assert_eq!(kept.chars().count(), STDERR_CHARS);
        assert!(kept.starts_with('…'));
        assert!(kept.ends_with("the reason"));
    }

    #[test]
    fn stderr_loses_its_terminal_escapes() {
        assert_eq!(
            last_lines("\u{1b}[1;31merror\u{1b}[0m: \u{1b}]8;;file:///x\u{1b}\\no\u{7} space\r\n"),
            Some("error: no space".to_string())
        );
        for (raw, read) in [
            ("cut \u{1b}[\nnext", "cut\nnext"),
            ("cut \u{1b}\nnext", "cut\nnext"),
            ("\u{1b}(Bplain", "plain"),
            ("\u{1b}Pq#0\u{1b}\\after", "after"),
            ("10%\r50%\r\ndone", "10%\n50%\ndone"),
        ] {
            assert_eq!(last_lines(raw).as_deref(), Some(read), "{raw:?}");
        }
    }

    const TOKEN: &str = "ghp_0123456789abcdefghijABCDEF";

    #[test]
    fn stderr_is_redacted_on_every_rendering() {
        let exit = AdapterExit::new(None, None, &format!("auth failed\nused {TOKEN}\n"));
        let shown = [
            exit.stderr().unwrap_or_default().to_string(),
            exit.to_string(),
            format!("{exit:?}"),
        ];
        for text in shown {
            assert!(!text.contains(TOKEN), "{text}");
            assert!(text.contains("used [redacted]"), "{text}");
        }
    }

    #[test]
    fn a_startup_error_carrying_stderr_is_redacted() {
        let launcher = anyhow::anyhow!("the adapter host did not start:\nused {TOKEN}");
        let exit = AdapterExit::new(Some(&launcher), None, "");
        let shown = [exit.headline("a"), exit.to_string(), format!("{exit:?}")];
        for text in shown {
            assert!(!text.contains(TOKEN), "{text}");
            assert!(text.contains("[redacted]"), "{text}");
        }
    }

    #[test]
    fn the_bounds_hold_after_redaction() {
        let many: Vec<String> = (0..100).map(|n| format!("{n} {TOKEN}")).collect();
        let kept = AdapterExit::new(None, None, &many.join("\n"));
        let kept = kept.stderr().expect("lines");
        assert_eq!(kept.lines().count(), STDERR_LINES);
        assert_eq!(kept.lines().last(), Some("99 [redacted]"));

        let short = "ab=".repeat(1000);
        let wide = AdapterExit::new(None, None, &format!("{short} token {TOKEN}"));
        let wide = wide.stderr().expect("a line");
        assert_eq!(wide.chars().count(), STDERR_CHARS);
        assert!(wide.ends_with("token [redacted]"), "{wide}");
    }

    #[test]
    fn a_failed_turn_without_stderr_carries_no_failure() {
        let (recorded, error) = turn_failure("agent \"a\" exited with code 0", None);
        assert_eq!(error.data, None);
        assert!(matches!(recorded, EntryBody::Error(body) if body.failure.is_none()));
    }
}
