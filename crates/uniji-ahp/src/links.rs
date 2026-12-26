//! The links a turn's agent messages and tool call locations gain when it ends.

use std::path::{Path, PathBuf};

use uniji_server::file_links;
use uniji_server::sink::TranscriptSink;
use uniji_server::transcript::Sink;

use crate::reader::{Lookup, Reader};

/// What a session links files through: the host's reads, and the directory a relative path
/// starts from.
#[derive(Clone)]
pub(crate) struct Linker {
    pub reader: Reader,
    pub cwd: Option<PathBuf>,
}

impl Linker {
    /// Writes the open turn's links before it ends, within [`file_links::DEADLINE`].
    pub(crate) async fn link_open_turn<X: Send>(&self, sink: &Sink<'_, X>) {
        let entries = {
            let held = sink.transcript.lock().await;
            if !held.turn_open() || !file_links::turn_names_files(held.entries()) {
                return;
            }
            held.entries().to_vec()
        };
        let until = tokio::time::Instant::now() + file_links::DEADLINE;
        let mut lookup = Lookup {
            reader: &self.reader,
            base: self.cwd.as_deref().map(Path::to_path_buf),
        };
        for linked in file_links::link_turn(&entries, &mut lookup, until).await {
            let body = sink
                .find_held(|entry| {
                    (entry.id == linked.entry)
                        .then(|| linked.applies_to(entry))
                        .flatten()
                })
                .await;
            if let Some(body) = body {
                sink.update(linked.entry, body).await;
            }
        }
    }
}
