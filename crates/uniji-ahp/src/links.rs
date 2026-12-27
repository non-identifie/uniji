//! The links a turn's agent messages and tool call locations gain when it ends.

use std::path::PathBuf;

use uniji_server::file_links::{KeptLinks, Named};
use uniji_server::transcript::Sink;

use crate::reader::{Lookup, Reader};

/// What a chat links files through: the host's reads, the directory a relative path starts from,
/// and the links its turns gained.
#[derive(Clone)]
pub(crate) struct Linker {
    pub reader: Reader,
    pub cwd: Option<PathBuf>,
    pub kept: KeptLinks,
}

impl Linker {
    /// The same reads for another chat, which keeps links of its own.
    pub(crate) fn for_another_chat(&self) -> Self {
        Self {
            kept: KeptLinks::default(),
            ..self.clone()
        }
    }

    pub(crate) async fn link_open_turn<X: Named + Send>(&self, sink: &Sink<'_, X>) {
        let lookup = Lookup {
            reader: &self.reader,
            base: self.cwd.clone(),
        };
        self.kept.link(sink, std::future::ready(Some(lookup))).await;
    }
}
