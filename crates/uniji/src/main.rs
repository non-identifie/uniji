//! uniji — one binary over every part of Uniji: the daemon, the terminal
//! interface, and the command-line surface.
//!
//! Nothing but the async runtime lives here. What the arguments mean and which
//! client they reach is uniji-cli's, so all of it stays testable as a library
//! rather than as a binary.
//!
//! The Rust API carries no stability promise: the package is a binary, and what a release
//! promises is the command line, as `uniji docs` prints it.

use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    uniji_cli::exit::report(uniji_cli::run().await)
}
