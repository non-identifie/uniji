//! An Agent Host Protocol (AHP) host, reached through the translator this build links in
//! process rather than through a translator binary.

use std::future::Future;
use std::io;
use std::pin::Pin;

use anyhow::Result;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use uniji_client::backends::Declared;
use uniji_client::{Incoming, LineSink, LineSource, Link, Refused};
use uniji_server::pipe::{Delivery, OpenError, Pipe};

/// The credential field holding the token its agents' protected resources are signed in with.
pub(crate) const RESOURCE_TOKEN: &str = "resource-token";

/// A link to the host `declared` names, its token as the URL's `tkn=` and its resource token,
/// when it keeps one, as the sign-in of its agents.
///
/// # Errors
///
/// When the host cannot be reached, speaks no version this build knows, or refuses, the
/// refusal as a [`Refused`].
pub(crate) async fn connect(declared: Declared) -> Result<Box<dyn Link>> {
    let token = declared.credential.token.as_deref().unwrap_or_default();
    let login = uniji_ahp::Login::new(&declared.backend.address, token).with_resource_token(
        declared
            .credential
            .field(RESOURCE_TOKEN)
            .unwrap_or_default(),
    );
    match uniji_ahp::open_pipe(login).await {
        Ok(pipe) => Ok(Box::new(PipeLink(pipe))),
        Err(OpenError::Refused(reason)) => Err(Refused(reason).into()),
        Err(error) => Err(error.into()),
    }
}

/// A translator in this process, carried as a link.
#[derive(Debug)]
pub(crate) struct PipeLink(pub(crate) Pipe);

impl Link for PipeLink {
    fn split(self: Box<Self>) -> (Box<dyn LineSink>, Box<dyn LineSource>) {
        let (outgoing, mut to_send) = mpsc::unbounded_channel::<String>();
        let (deliver, incoming) = mpsc::unbounded_channel();
        let mut pipe = self.0;
        let carrying = tokio::spawn(async move {
            let mut sending = true;
            loop {
                tokio::select! {
                    line = to_send.recv(), if sending => match line {
                        Some(line) => {
                            if pipe.send(line).is_err() {
                                let _ = deliver.send(Incoming::Closed { reason: None });
                                return;
                            }
                        }
                        None => sending = false,
                    },
                    delivery = pipe.next() => {
                        let (incoming, last) = match delivery {
                            Delivery::Frame(frame) => (Incoming::Line(frame), false),
                            Delivery::Closed(reason) => (Incoming::Closed { reason }, true),
                        };
                        if deliver.send(incoming).is_err() || last {
                            return;
                        }
                    }
                }
            }
        });
        (
            Box::new(PipeSink(outgoing)),
            Box::new(PipeSource {
                incoming,
                carrying: carrying.abort_handle(),
            }),
        )
    }
}

#[derive(Debug)]
struct PipeSink(mpsc::UnboundedSender<String>);

impl LineSink for PipeSink {
    fn send_line<'a>(
        &'a mut self,
        line: &'a str,
    ) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>> {
        let sent = self
            .0
            .send(line.to_string())
            .map_err(|_| io::Error::other("the AHP translator has stopped"));
        Box::pin(std::future::ready(sent))
    }
}

#[derive(Debug)]
struct PipeSource {
    incoming: mpsc::UnboundedReceiver<Incoming>,
    carrying: AbortHandle,
}

impl LineSource for PipeSource {
    fn next_incoming(&mut self) -> Pin<Box<dyn Future<Output = Incoming> + Send + '_>> {
        Box::pin(async move {
            self.incoming
                .recv()
                .await
                .unwrap_or(Incoming::Closed { reason: None })
        })
    }
}

impl Drop for PipeSource {
    fn drop(&mut self) {
        self.carrying.abort();
    }
}
