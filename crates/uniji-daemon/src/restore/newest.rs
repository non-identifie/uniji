//! The configuration each adapter last declared.

use std::collections::HashMap;

use super::{SessionConfig, SessionHeader};

/// Per adapter, the declaration of its most recently created session.
#[derive(Default)]
pub(super) struct NewestDeclarations(HashMap<String, (u64, SessionConfig)>);

impl NewestDeclarations {
    pub(super) fn offer(&mut self, header: &SessionHeader, declared: Option<SessionConfig>) {
        let Some(declared) = declared.filter(|_| !header.scripted) else {
            return;
        };
        let newer = self
            .0
            .get(&header.adapter)
            .is_none_or(|(created_at, _)| header.created_at > *created_at);
        if newer {
            self.0
                .insert(header.adapter.clone(), (header.created_at, declared));
        }
    }

    pub(super) fn into_map(self) -> HashMap<String, SessionConfig> {
        self.0
            .into_iter()
            .map(|(adapter, (_, declared))| (adapter, declared))
            .collect()
    }
}
