//! The oldest hydra this translator serves.

use uniji_server::pipe::TooOld;

/// The oldest hydra-acp release this translator serves.
pub const MINIMUM_VERSION: &str = "0.1.203";

/// Read off `initialize`'s `agentInfo.version`; a hydra that sends none passes.
///
/// # Errors
///
/// `TooOld` when `found` is older than [`MINIMUM_VERSION`].
pub fn check(found: Option<&str>) -> Result<(), TooOld> {
    uniji_server::version::at_least("hydra", found, MINIMUM_VERSION)
}
