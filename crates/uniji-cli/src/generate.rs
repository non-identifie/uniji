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
