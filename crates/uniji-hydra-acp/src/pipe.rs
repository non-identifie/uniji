//! The Uniji protocol over a pair of channels, for a client in the same process.

use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use uniji_server::pipe::{self, OpenError};

use crate::hub::{Archived, Hub};

/// A connected client's end, which also hears archive records from elsewhere.
pub struct Pipe {
    served: pipe::Pipe,
    hub: Arc<Hub>,
    runtime: tokio::runtime::Handle,
}

impl std::fmt::Debug for Pipe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pipe")
            .field("hub", &self.hub)
            .finish_non_exhaustive()
    }
}

impl Pipe {
    /// The served pipe alone, for a client that hears no archive records from elsewhere.
    #[must_use]
    pub fn into_served(self) -> pipe::Pipe {
        self.served
    }

    /// Applied on the runtime the pipe was opened on, so the caller need not be in it.
    pub fn archive_arrived(&self, record: String) {
        let hub = Arc::clone(&self.hub);
        self.runtime
            .spawn(async move { hub.archive_arrived(&record).await });
    }
}

impl Deref for Pipe {
    type Target = pipe::Pipe;

    fn deref(&self) -> &pipe::Pipe {
        &self.served
    }
}

impl DerefMut for Pipe {
    fn deref_mut(&mut self) -> &mut pipe::Pipe {
        &mut self.served
    }
}

/// A translator in this process, serving one client over the returned pipe.
/// It runs on the caller's tokio runtime until the pipe is dropped.
///
/// # Errors
///
/// When the translator cannot reach hydra, as `OpenError` says.
pub async fn open_pipe(url: &str, token: &str) -> Result<Pipe, OpenError> {
    open_pipe_archived(url, token, None).await
}

/// [`open_pipe`], starting from the record `archived` holds and keeping it.
///
/// # Errors
///
/// As [`open_pipe`].
pub async fn open_pipe_archived(
    url: &str,
    token: &str,
    archived: Option<Archived>,
) -> Result<Pipe, OpenError> {
    let hub = Hub::connect_archived(url, token, crate::Liveness::default(), archived).await?;
    Ok(Pipe {
        served: pipe::serve(Arc::clone(&hub)),
        hub,
        runtime: tokio::runtime::Handle::current(),
    })
}
