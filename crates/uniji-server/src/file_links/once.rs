//! A lookup asked once for each file, however often a text names it.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use super::{FileLookup, Found};

pub(super) struct Once<'l, L> {
    lookup: &'l mut L,
    known: HashMap<PathBuf, Option<Found>>,
}

impl<'l, L> Once<'l, L> {
    pub(super) fn new(lookup: &'l mut L) -> Self {
        Self {
            lookup,
            known: HashMap::new(),
        }
    }
}

impl<L: FileLookup + Send> FileLookup for Once<'_, L> {
    fn base(&self) -> Option<&Path> {
        self.lookup.base()
    }

    async fn file(&mut self, path: &str) -> Option<Found> {
        let named = match self.base() {
            Some(base) if !path.starts_with("~/") => base.join(path),
            _ => PathBuf::from(path),
        };
        if let Some(known) = self.known.get(&named) {
            return known.clone();
        }
        let found = self.lookup.file(path).await;
        self.known.insert(named, found.clone());
        found
    }

    async fn wikilink(&mut self, target: &str) -> Option<Found> {
        self.lookup.wikilink(target).await
    }

    async fn vault_file(&mut self, vault: &str, file: &str) -> Option<Found> {
        self.lookup.vault_file(vault, file).await
    }
}
