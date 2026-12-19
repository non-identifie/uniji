//! The oldest Paseo this translator serves

use uniji_server::pipe::TooOld;

/// The oldest Paseo release the translator serves.
pub const MINIMUM_VERSION: &str = "0.17.6";

/// Read off `server_info`; a Paseo that sends no version there passes.
///
/// # Errors
///
/// When the version found is older than [`MINIMUM_VERSION`].
pub fn check(found: Option<&str>) -> Result<(), TooOld> {
    uniji_server::version::at_least("Paseo", found, MINIMUM_VERSION)
}
