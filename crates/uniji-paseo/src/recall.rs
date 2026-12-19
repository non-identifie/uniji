//! What a hub learnt that the next one for the same backend starts from: the
//! embedded translator builds a hub per pipe, and a pipe per wake.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use crate::wire::CheckoutStatus;

#[derive(Default)]
pub(crate) struct Recall(Mutex<Recalled>);

#[derive(Default, Clone)]
pub(crate) struct Recalled {
    /// By agent id: the `updatedAt` a headline was read at, and the headline.
    pub headlines: HashMap<String, (u64, Option<String>)>,
    pub checkouts: HashMap<String, CheckoutStatus>,
}

impl Recall {
    pub(crate) fn recalled(&self) -> Recalled {
        self.held().clone()
    }

    pub(crate) fn headline(&self, id: &str, as_of: u64, phrase: Option<String>) {
        self.held().headlines.insert(id.to_owned(), (as_of, phrase));
    }

    pub(crate) fn checkout(&self, status: &CheckoutStatus) {
        self.held()
            .checkouts
            .insert(status.cwd.clone(), status.clone());
    }

    pub(crate) fn forget(&self, id: &str) {
        self.held().headlines.remove(id);
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Recalled> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
