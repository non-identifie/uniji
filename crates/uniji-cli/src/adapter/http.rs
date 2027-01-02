//! The network behind [`Fetch`](super::install::Fetch).

use std::time::Duration;

use super::install::FetchError;

/// An archive larger than this is refused rather than held in memory.
const MAX_BYTES: u64 = 512 * 1024 * 1024;

pub(crate) fn https() -> impl Fn(&str) -> Result<Vec<u8>, FetchError> {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .https_only(true)
        .timeout_connect(Some(Duration::from_secs(30)))
        .timeout_global(Some(Duration::from_secs(30 * 60)))
        .build()
        .into();
    move |url| {
        let mut response = agent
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
