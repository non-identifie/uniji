//! An Agent Host Protocol (AHP) host, reached through the translator this build links in
//! process rather than through a translator binary.

use std::future::Future;
use std::io;
use std::pin::Pin;

use anyhow::Result;
use tokio::sync::mpsc;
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
        (
            Box::new(PipeSink(self.0.sender())),
            Box::new(PipeSource(self.0)),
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

/// Dropping it drops the pipe, which stops the translator.
#[derive(Debug)]
struct PipeSource(Pipe);

impl LineSource for PipeSource {
    fn next_incoming(&mut self) -> Pin<Box<dyn Future<Output = Incoming> + Send + '_>> {
        Box::pin(async move {
            match self.0.next().await {
                Delivery::Frame(frame) => Incoming::Line(frame),
                Delivery::Closed(reason) => Incoming::Closed { reason },
            }
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[tokio::test]
    async fn dropping_the_source_ends_the_sending_side_too() {
        let (mut pipe, ends) = Pipe::new();
        let translator = tokio::spawn(async move {
            let _ends = ends;
            std::future::pending::<()>().await;
        });
        pipe.abort_on_drop(translator.abort_handle());
        let (mut sink, source) = Box::new(PipeLink(pipe)).split();
        sink.send_line("while it runs").await.unwrap();

        drop(source);

        assert!(translator.await.unwrap_err().is_cancelled());
        assert!(sink.send_line("once it stopped").await.is_err());
    }

    #[tokio::test]
    async fn the_close_carries_the_translators_reason() {
        let (pipe, ends) = Pipe::new();
        let (_sink, mut source) = Box::new(PipeLink(pipe)).split();
        let gone = Delivery::Closed(Some("the host went away".to_string()));
        ends.closing.send(gone).await.unwrap();

        let Incoming::Closed { reason } = source.next_incoming().await else {
            panic!("a close");
        };
        assert_eq!(reason.as_deref(), Some("the host went away"));
    }
}
