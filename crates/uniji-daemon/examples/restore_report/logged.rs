//! What a restore logged about each file it read. A restore reports a line it skips or a file it
//! cannot read as a warning naming the file, and a record it keeps without knowing its kind at
//! debug, so those events are the reading.
//!
//! Copied unchanged into a release older than the recipe, whose crates had other names, so it
//! names no crate of the workspace.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use tracing::field::{Field, Visit};
use tracing::{Event, Level, Metadata, Subscriber, span};

/// The warnings about one file.
#[derive(Clone, Debug, Default)]
pub(crate) struct Logged {
    /// Lines skipped or dropped: every line a warning names, once however many name it.
    pub(crate) skipped: BTreeSet<u64>,
    /// Lines kept as records of a kind the build does not know.
    pub(crate) unknown: BTreeSet<u64>,
    /// The file could not be read at all.
    pub(crate) unreadable: bool,
    /// Warnings naming neither a line nor an unreadable file.
    pub(crate) other: u64,
}

/// Collects the warnings of every thread, keyed by the file name they name.
#[derive(Clone, Debug, Default)]
pub(crate) struct Tally(Arc<Mutex<BTreeMap<String, Logged>>>);

/// What `tally` holds, as the report's `logged` member.
pub(crate) fn by_file(tally: &Tally) -> serde_json::Value {
    let files = std::mem::take(&mut *tally.0.lock().unwrap_or_else(PoisonError::into_inner));
    files
        .into_iter()
        .map(|(name, logged)| {
            let held = serde_json::json!({
                "skipped": logged.skipped,
                "unknown": logged.unknown,
                "unreadable": logged.unreadable,
                "warnings": logged.other,
            });
            (name, held)
        })
        .collect()
}

#[derive(Default)]
struct Fields {
    path: Option<String>,
    line: Option<u64>,
    message: String,
}

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        match field.name() {
            "path" => self.path = Some(format!("{value:?}")),
            "line" => self.line = format!("{value:?}").parse().ok(),
            "message" => self.message = format!("{value:?}"),
            _ => {}
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "path" {
            self.path = Some(value.to_string());
        } else {
            self.record_debug(field, &value);
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "line" {
            self.line = Some(value);
        }
    }
}

impl Subscriber for Tally {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() <= Level::DEBUG
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let Some(path) = fields.path else { return };
        let warned = *event.metadata().level() <= Level::WARN;
        if !warned && fields.line.is_none() {
            return;
        }
        let name = Path::new(path.trim_matches('"'))
            .file_name()
            .map_or(path.clone(), |name| name.to_string_lossy().into_owned());
        let mut files = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let logged = files.entry(name).or_default();
        if let Some(line) = fields.line {
            if warned {
                logged.skipped.insert(line);
            } else {
                logged.unknown.insert(line);
            }
        } else if fields.message.contains("unreadable") {
            logged.unreadable = true;
        } else {
            logged.other += 1;
        }
    }

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}
