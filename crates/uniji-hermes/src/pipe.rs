use std::sync::{Arc, Weak};

use tokio::sync::oneshot;

use uniji_server::pipe::{self, OpenError, Pipe};

use crate::{Hub, Login, SharedSession};

/// A translator in this process, serving one client over the returned pipe.
/// It runs on the caller's tokio runtime until the pipe is dropped.
///
/// # Errors
///
/// When the login fails or the dashboard's Hermes is too old.
pub async fn open_pipe(login: Login) -> Result<Pipe, OpenError> {
    open_pipe_resumable(login).await.map(|(pipe, _)| pipe)
}

/// [`open_pipe`], logging in through `session` with the other translators that share it.
///
/// # Errors
///
/// As [`open_pipe`].
pub async fn open_pipe_sharing(login: Login, session: SharedSession) -> Result<Pipe, OpenError> {
    Ok(pipe::serve(Hub::connect_sharing(login, session).await?))
}

/// [`open_pipe`], with the handle an app tells of its return to the foreground.
///
/// # Errors
///
/// As [`open_pipe`].
pub async fn open_pipe_resumable(login: Login) -> Result<(Pipe, Resumer), OpenError> {
    let hub = Hub::connect(login).await?;
    let resumer = Resumer(Arc::downgrade(&hub));
    Ok((pipe::serve(hub), resumer))
}

/// Weak, so it never keeps a translator alive past its pipe.
#[derive(Clone, Debug)]
pub struct Resumer(Weak<Hub>);

impl Resumer {
    /// Probes the gateway, and dials again when it does not answer, telling `held` once a
    /// later call would wait for the verdict; see [`Hub::resumed_once_held`].
    pub async fn resumed(&self, held: oneshot::Sender<()>) {
        if let Some(hub) = self.0.upgrade() {
            hub.resumed_once_held(held).await;
        }
    }
}
