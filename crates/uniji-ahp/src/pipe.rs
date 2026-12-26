use uniji_server::pipe::{self, OpenError, Pipe};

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
