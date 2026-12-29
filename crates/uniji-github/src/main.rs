//! uniji-github — the GitHub plugin of Uniji: its process, its hook, and the commands that change
//! which session owns which pull request.

use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    uniji_cli::exit::report(uniji_github::run().await)
}
