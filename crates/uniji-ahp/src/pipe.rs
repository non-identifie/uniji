use uniji_server::pipe::{self, OpenError, Pipe};

use crate::vscode::Registry;
use crate::{Hub, Login};

/// A translator in this process, serving one client over the returned pipe.
/// It runs on the caller's tokio runtime until the pipe is dropped.
///
/// # Errors
///
/// When the host cannot be reached, refuses, or speaks no version this build knows.
pub async fn open_pipe(login: Login) -> Result<Pipe, OpenError> {
    Ok(pipe::serve(Hub::connect(login).await?))
}

/// As [`open_pipe`], for VS Code's own host, looked up in `registry` at each connection. Its
/// agents' sign-ins are VS Code's: it is sent none.
///
/// # Errors
///
/// [`OpenError::Away`] while no host there can be used.
pub async fn open_vscode_pipe(registry: Registry) -> Result<Pipe, OpenError> {
    let hub = Hub::connect_vscode(registry).await?;
    let given_up = hub.refused();
    Ok(pipe::serve_until(hub, given_up))
}
