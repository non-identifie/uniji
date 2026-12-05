//! The network behind [`Fetch`].

use std::time::Duration;

use super::install::{Fetch, FetchError};

/// An archive larger than this is refused rather than held in memory.
const MAX_BYTES: u64 = 512 * 1024 * 1024;

pub(crate) struct UreqFetch {
    agent: ureq::Agent,
}

impl UreqFetch {
    #[must_use]
    pub(crate) fn new() -> Self {
        let agent = ureq::Agent::config_builder()
            .https_only(true)
            .timeout_connect(Some(Duration::from_secs(30)))
            .timeout_global(Some(Duration::from_secs(30 * 60)))
            .build()
            .into();
        Self { agent }
    }
}

impl Default for UreqFetch {
    fn default() -> Self {
        Self::new()
    }
}

impl Fetch for UreqFetch {
    fn get(&self, url: &str) -> Result<Vec<u8>, FetchError> {
        let mut response = self
            .agent
            .get(url)
            .call()
            .map_err(|error| FetchError(format!("{url}: {error}")))?;
        response
            .body_mut()
            .with_config()
            .limit(MAX_BYTES)
            .read_to_vec()
            .map_err(|error| FetchError(format!("{url}: {error}")))
    }
}
