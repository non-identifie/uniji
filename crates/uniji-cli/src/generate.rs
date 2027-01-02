//! `uniji completions` and `uniji man`: the shell completions and the man page, read off the
//! same definitions the arguments are parsed with.

use std::io::Write;

use anyhow::Result;
use clap::ValueEnum;

/// A shell `uniji completions` writes a script for.
#[derive(Clone, Copy, Debug, ValueEnum)]
#[non_exhaustive]
pub enum Shell {
    /// Bash, through `bash-completion`.
    Bash,
    /// Zsh, through `compinit`.
    Zsh,
    /// Fish.
    Fish,
}

impl From<Shell> for clap_complete::Shell {
    fn from(shell: Shell) -> Self {
        match shell {
            Shell::Bash => Self::Bash,
            Shell::Zsh => Self::Zsh,
            Shell::Fish => Self::Fish,
        }
    }
}

/// Writes `command`'s completion script for `shell`.
///
/// # Errors
///
/// When `out` cannot be written.
pub(crate) fn completions(
    mut command: clap::Command,
    shell: Shell,
    out: &mut impl Write,
) -> Result<()> {
    let name = command.get_name().to_owned();
    // `clap_complete::generate` panics on a closed pipe, so it writes to memory first.
    let mut script = Vec::new();
    clap_complete::generate(
        clap_complete::Shell::from(shell),
        &mut command,
        name,
        &mut script,
    );
    out.write_all(&script)?;
    Ok(())
}

/// Writes `command`'s man page, section 1.
///
/// # Errors
///
/// When `out` cannot be written.
pub(crate) fn man_page(command: clap::Command, out: &mut impl Write) -> Result<()> {
    clap_mangen::Man::new(command).render(out)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    fn public() -> clap::Command {
        crate::command_with(&[], &crate::server_kind::every(&[]))
    }

    #[test]
    fn every_shell_completes_the_verbs() {
        for shell in Shell::value_variants() {
            let mut out = Vec::new();
            completions(public(), *shell, &mut out).unwrap();
            let script = String::from_utf8(out).unwrap();
            for verb in ["daemon", "session", "completions", "man"] {
                assert!(script.contains(verb), "{shell:?} script lacks `{verb}`");
            }
        }
    }

    #[test]
    fn the_man_page_names_the_command_and_its_verbs() {
        let mut out = Vec::new();
        man_page(public(), &mut out).unwrap();
        let page = String::from_utf8(out).unwrap();
        assert!(page.contains(".TH uniji 1"), "no man header");
        assert!(
            page.contains("uniji\\-session(1)"),
            "no session subcommand entry"
        );
    }
}
