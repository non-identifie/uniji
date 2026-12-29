//! uniji — one binary over every part of Uniji: the daemon, the terminal
//! interface, and the command-line surface.
//!
//! Nothing but the async runtime lives here. What the arguments mean and which
//! client they reach is `uniji-cli`'s, whose `run_with` is the entry point, so all of it
//! stays testable as a library rather than as a binary. This build links one daemon
//! extension, the experimental plugin surface of `uniji-plugins`. The translators that serve
//! the Uniji protocol from another backend are a binary of their own, which it leaves out.
//!
//! The Rust API carries no stability promise: the package is a binary, and what a release
//! promises is the command line, as `uniji docs` prints it, less the commands it marks
//! experimental.

use std::process::ExitCode;

use uniji_cli::{DaemonExtras, Extras};
use uniji_plugins::PluginExtension;

#[tokio::main]
async fn main() -> ExitCode {
    uniji_cli::exit::report(uniji_cli::run_with(extras()).await)
}

fn extras() -> Extras {
    Extras {
        daemon: Some(|| DaemonExtras {
            extensions: vec![PluginExtension::factory()],
            ..DaemonExtras::default()
        }),
        ..Extras::default()
    }
}
