//! The translators are a binary of their own, `uniji-translator`, released beside `uniji`:
//! where this binary finds it, and `uniji translator`, which runs one and keeps its
//! listener token.

use std::ffi::OsString;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::Result;
use clap::Subcommand;
use clap::builder::PossibleValuesParser;

use crate::instance_args::InstanceArgs;

/// The translators' binary.
pub const PROGRAM: &str = "uniji-translator";

/// `uniji-translator` beside the running executable when it is there, else the bare
/// name, which starting it looks up on `PATH`. Beside first: a launchd job's `PATH`
/// does not hold the directory `uniji` is installed in.
pub fn program() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|dir| dir.join(PROGRAM)))
        .filter(|beside| beside.is_file())
        .unwrap_or_else(|| PathBuf::from(PROGRAM))
}

#[derive(Subcommand)]
pub(crate) enum TranslatorAction {
    /// Run a translator in the foreground: hands everything after `run` to
    /// `uniji-translator`, found beside this binary or on `PATH`.
    Run {
        #[arg(
            trailing_var_arg = true,
            allow_hyphen_values = true,
            required = true,
            value_name = "KIND [FLAGS]"
        )]
        /// The server kind, then its flags, which `uniji-translator run <KIND> --help`
        /// lists.
        args: Vec<OsString>,
    },
    /// Print the link and QR code a device pairs with a translator from, carrying
    /// its listener token.
    Pair {
        #[arg(value_parser = translated())]
        kind: String,
        /// The address a device dials, `ws://HOST:PORT` or `wss://HOST`.
        address: String,
        /// The name the device lists the server under.
        #[arg(long)]
        name: Option<String>,
    },
    /// Replace a translator's listener token; each of its devices must pair again.
    RotateToken {
        #[arg(value_parser = translated())]
        kind: String,
    },
}

fn translated() -> PossibleValuesParser {
    PossibleValuesParser::new(
        crate::translated::kinds()
            .into_iter()
            .filter(|kind| kind.translator_dir.is_some())
            .map(|kind| kind.name),
    )
}

pub(crate) fn run(
    action: TranslatorAction,
    instance: InstanceArgs,
    out: &mut impl Write,
) -> Result<()> {
    match action {
        TranslatorAction::Run { args } => {
            let (instance, forwarded) = split_globals(instance, args);
            Err(exec_run(instance.resolve()?.data_dir(), forwarded))
        }
        TranslatorAction::Pair {
            kind,
            address,
            name,
        } => crate::pair::print(
            &token_path(&instance, &kind)?,
            &address,
            name.as_deref(),
            out,
        ),
        TranslatorAction::RotateToken { kind } => {
            crate::pair::rotate(&token_path(&instance, &kind)?, "uniji translator pair", out)
        }
    }
}

fn token_path(instance: &InstanceArgs, kind: &str) -> Result<PathBuf> {
    let dir = crate::translated::kinds()
        .into_iter()
        .find(|registered| registered.name == kind)
        .and_then(|registered| registered.translator_dir)
        .ok_or_else(|| anyhow::anyhow!("a {kind} server runs no translator here"))?;
    crate::listener_token_path(&instance.resolve()?.translator_dir(dir))
}

/// The instance flags given after `translator run <KIND>`, which clap leaves in the
/// passthrough, win over those given before; `--config` is dropped, as the translator reads none.
fn split_globals(mut globals: InstanceArgs, args: Vec<OsString>) -> (InstanceArgs, Vec<OsString>) {
    let mut forwarded = Vec::new();
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let text = arg.to_string_lossy();
        let (flag, inline) = match text.split_once('=') {
            Some((flag, value)) => (flag.to_string(), Some(OsString::from(value))),
            None => (text.to_string(), None),
        };
        if !matches!(flag.as_str(), "--instance" | "--data-dir" | "--config") {
            forwarded.push(arg);
            continue;
        }
        let Some(value) = inline.or_else(|| args.next()) else {
            forwarded.push(arg);
            break;
        };
        match flag.as_str() {
            "--instance" => globals.instance = Some(value.to_string_lossy().into_owned()),
            "--data-dir" => globals.data_dir = Some(PathBuf::from(value)),
            _ => {}
        }
    }
    (globals, forwarded)
}

/// Replaces this process with `uniji-translator --data-dir <dir> run <args…>`, so the
/// translator's exit code and stdio are this command's. Returns only when it cannot.
fn exec_run(data_dir: &Path, args: Vec<OsString>) -> anyhow::Error {
    use std::os::unix::process::CommandExt as _;
    let program = program();
    let error = std::process::Command::new(program)
        .arg("--data-dir")
        .arg(data_dir)
        .arg("run")
        .args(args)
        .exec();
    anyhow::anyhow!("`uniji translator run` needs {PROGRAM} beside this binary or on PATH: {error}")
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use super::*;

    fn parse(argv: &[&str]) -> Result<TranslatorAction, clap::Error> {
        let command = TranslatorAction::augment_subcommands(
            clap::Command::new("translator")
                .subcommand_required(true)
                .arg_required_else_help(true),
        );
        let matches = command
            .try_get_matches_from(std::iter::once("translator").chain(argv.iter().copied()))?;
        clap::FromArgMatches::from_arg_matches(&matches)
    }

    fn run_args(argv: &[&str]) -> Vec<OsString> {
        match parse(argv) {
            Ok(TranslatorAction::Run { args }) => args,
            _ => panic!("`translator run` must parse as the passthrough"),
        }
    }

    #[test]
    fn translator_run_hands_every_argument_on() {
        assert_eq!(
            run_args(&["run", "translated", "--listen", "7778"]),
            ["translated", "--listen", "7778"]
        );
    }

    #[test]
    fn translator_run_keeps_the_global_flags_given_after_the_kind() {
        let args = run_args(&[
            "run",
            "translated",
            "--instance",
            "work",
            "--config=sessions.server=\"desk\"",
            "--listen",
            "7778",
            "--data-dir=/tmp/work",
        ]);
        let given = InstanceArgs {
            instance: Some("home".into()),
            data_dir: None,
        };
        let (globals, forwarded) = split_globals(given, args);
        assert_eq!(globals.instance.as_deref(), Some("work"));
        assert_eq!(globals.data_dir.as_deref(), Some(Path::new("/tmp/work")));
        assert_eq!(forwarded, ["translated", "--listen", "7778"]);
    }
}
