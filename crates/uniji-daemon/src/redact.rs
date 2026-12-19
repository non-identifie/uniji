//! What the daemon blanks out of a child process's own text before passing it on: tokens
//! whose vendor prefix names them as credentials, and nothing else.

use std::sync::OnceLock;

use regex::Regex;

pub(crate) const REDACTED: &str = "[redacted]";

const VENDOR_TOKENS: &[&str] = &[
    r"\bsk-[A-Za-z0-9_-]{16,}",
    r"\bgh[pousr]_[A-Za-z0-9]{20,}",
    r"\bgithub_pat_[A-Za-z0-9_]{20,}",
    r"\bxox[abeoprs]-[A-Za-z0-9-]{10,}",
    r"\bAKIA[0-9A-Z]{16}\b",
    r"\bAIza[0-9A-Za-z_-]{35}",
    r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}",
];

#[derive(Debug)]
pub(crate) struct Redactor {
    tokens: Option<Regex>,
}

impl Redactor {
    // The shapes are literals of this file, pinned by its tests.
    #[allow(clippy::expect_used)]
    pub(crate) fn vendor_tokens() -> Self {
        Self {
            tokens: Some(Regex::new(&VENDOR_TOKENS.join("|")).expect("the token shapes compile")),
        }
    }

    pub(crate) fn off() -> Self {
        Self { tokens: None }
    }

    pub(crate) fn configured(redact: bool) -> Self {
        if redact {
            Self::vendor_tokens()
        } else {
            Self::off()
        }
    }

    pub(crate) fn redact(&self, text: &str) -> String {
        match &self.tokens {
            Some(tokens) => tokens.replace_all(text, REDACTED).into_owned(),
            None => text.to_string(),
        }
    }
}

static INSTALLED: OnceLock<Redactor> = OnceLock::new();

/// The process's redactor: the one [`install`] chose, or else the vendor tokens.
pub(crate) fn redactor() -> &'static Redactor {
    INSTALLED.get_or_init(Redactor::vendor_tokens)
}

/// A child's stderr as text to hand on: lossy UTF-8, trimmed, through [`redactor`].
pub(crate) fn child_stderr(stderr: &[u8]) -> String {
    redactor().redact(String::from_utf8_lossy(stderr).trim())
}

/// Installs `redactor` for the process unless one is already in use; the one in use is kept.
pub(crate) fn install(redactor: Redactor) -> &'static Redactor {
    INSTALLED.get_or_init(|| redactor)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn on() -> Redactor {
        Redactor::vendor_tokens()
    }

    #[test]
    fn each_vendor_token_reads_redacted() {
        for (raw, read) in [
            ("key sk-ant-api03-AbCdEfGhIjKlMnOp", "key [redacted]"),
            ("ghp_0123456789abcdefghijABCDEF used", "[redacted] used"),
            ("gho_0123456789abcdefghijABCDEF", "[redacted]"),
            ("ghs_0123456789abcdefghijABCDEF", "[redacted]"),
            ("ghu_0123456789abcdefghijABCDEF", "[redacted]"),
            ("ghr_0123456789abcdefghijABCDEF", "[redacted]"),
            (
                "pat github_pat_11ABCDEFG0123456789_abcdef",
                "pat [redacted]",
            ),
            ("slack xoxb-1234-5678-abcdefghij", "slack [redacted]"),
            ("aws AKIAIOSFODNN7EXAMPLE,", "aws [redacted],"),
        ] {
            assert_eq!(on().redact(raw), read, "{raw:?}");
        }
        // Assembled from parts: the public export's secret scan flags these shapes as literals.
        let google = ["AI", "za", "SyA0123456789abcdefghijABCDEFGHIJK_"].concat();
        let jwt = [
            "ey",
            "JhbGciOiJIUzI1NiJ9.",
            "eyJzdWIiOiIxMjM0In0.c2lnbmF0dXJlMTIz",
        ]
        .concat();
        for token in [google, jwt] {
            assert_eq!(on().redact(&format!("x {token} end")), "x [redacted] end");
        }
    }

    #[test]
    fn text_without_a_vendor_prefix_is_unchanged() {
        for clean in [
            "commit 0123456789abcdef0123456789abcdef01234567",
            "sha256 9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
            "error: auth_token: missing",
            "Authorization: Bearer abcDEF123456789",
            "a_very_long_identifier_name_that_is_still_only_lowercase_words",
            "aVeryLongCamelCaseIdentifierThatCarries2Digits9AndKeepsGoing",
            "blob QWxhZGRpbjpvcGVuIHNlc2FtZQ0123456789abcdefXYZ",
            "error: could not open /usr/local/lib/node_modules/some-package/index.js",
            "thread 'main' panicked at src/main.rs:12:5",
        ] {
            assert_eq!(on().redact(clean), clean);
        }
    }

    #[test]
    fn a_token_in_child_stderr_reads_redacted() {
        let stderr =
            b"fatal: unable to access 'https://x:ghp_0123456789abcdefghijABCDEF@github.com/o/r/'\n";
        assert_eq!(
            child_stderr(stderr),
            "fatal: unable to access 'https://x:[redacted]@github.com/o/r/'"
        );
    }

    #[test]
    fn a_failed_git_step_reports_its_stderr_redacted() {
        use std::os::unix::process::ExitStatusExt as _;
        let failed = std::process::Output {
            status: std::process::ExitStatus::from_raw(128 << 8),
            stdout: Vec::new(),
            stderr: b"fatal: could not read from https://x:ghp_0123456789abcdefghijABCDEF@h/r"
                .to_vec(),
        };
        let said = crate::worktree::failure_of("fetch", std::path::Path::new("/r"), Ok(failed));
        assert_eq!(
            said.as_deref(),
            Some("git fetch at /r: fatal: could not read from https://x:[redacted]@h/r")
        );
    }

    #[test]
    fn redaction_turned_off_by_config_leaves_a_token() {
        let config: uniji_config::UserConfig =
            toml::from_str("[redaction]\nagent-stderr = false\n").expect("parses");
        let token = "used ghp_0123456789abcdefghijABCDEF";
        assert_eq!(
            Redactor::configured(config.redaction.adapter_stderr).redact(token),
            token
        );
        let default: uniji_config::UserConfig = toml::from_str("").expect("parses");
        assert_eq!(
            Redactor::configured(default.redaction.adapter_stderr).redact(token),
            "used [redacted]"
        );
    }
}
