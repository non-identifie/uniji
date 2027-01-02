//! What a prompt's message records, where that is not what the agent is handed.

use std::borrow::Cow;

use serde_json::{Map, Value};
use uniji_protocol::entry::{Delivery, MessageMeta};
use uniji_protocol::meta::key;
use uniji_protocol::prompt::ContentBlock;

/// The marks and the words a prompt's recorded message carries.
#[derive(Debug, Clone, Default)]
pub struct Recording {
    pub(crate) meta: Map<String, Value>,
    reworded: Option<Reworded>,
}

#[derive(Debug, Clone)]
struct Reworded {
    handed: String,
    recorded: String,
}

impl Recording {
    /// Marks the message with `meta`'s keys.
    #[must_use]
    pub fn marked(meta: Map<String, Value>) -> Self {
        Self {
            meta,
            reworded: None,
        }
    }

    /// Records `recorded` for the text block that hands the agent `handed`. A hook that rewrote
    /// the block had the last word, so its text is recorded.
    #[must_use]
    pub fn reworded(mut self, handed: impl Into<String>, recorded: impl Into<String>) -> Self {
        self.reworded = Some(Reworded {
            handed: handed.into(),
            recorded: recorded.into(),
        });
        self
    }

    /// Marks the message as what a hook had the daemon send, under `name`.
    pub(crate) fn by_a_hook(mut self, name: String) -> Self {
        let marks = MessageMeta {
            delivery: Some(Delivery { name, hook: true }),
            ..MessageMeta::default()
        };
        if let Ok(marks) = serde_json::to_value(marks) {
            self.meta.insert(key::MESSAGE.into(), marks);
        }
        self
    }

    pub(crate) fn of<'a>(&self, blocks: &'a [ContentBlock]) -> Cow<'a, [ContentBlock]> {
        let Some(Reworded { handed, recorded }) = &self.reworded else {
            return Cow::Borrowed(blocks);
        };
        let mut blocks = blocks.to_vec();
        let text = blocks.iter_mut().find_map(|block| match block {
            ContentBlock::Text(text) if text.text == *handed => Some(&mut text.text),
            _ => None,
        });
        if let Some(text) = text {
            text.clone_from(recorded);
        }
        Cow::Owned(blocks)
    }
}
