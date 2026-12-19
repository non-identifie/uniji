//! The oldest Hermes this translator serves.

use uniji_server::pipe::TooOld;

/// The release this translator serves, and the floor below which it refuses.
pub const MINIMUM_VERSION: &str = "0.21.4";

/// An unreadable version passes: a Hermes checkout with no install stamp reports `unknown`.
/// Hermes `hermes_cli/version_info.py`
///
/// # Errors
///
/// [`TooOld`] when `found` is a version below [`MINIMUM_VERSION`].
pub fn check(found: Option<&str>) -> Result<(), TooOld> {
    uniji_server::version::at_least("Hermes", found, MINIMUM_VERSION)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_version_below_the_floor_is_refused_with_both_versions() {
        assert_eq!(
            check(Some("0.21.0")),
            Err(TooOld {
                backend: "Hermes".into(),
                found: "0.21.0".into(),
                minimum: "0.21.4".into(),
            })
        );
    }

    #[test]
    fn the_floor_and_later_pass() {
        for found in ["0.21.4", "0.21.10", "0.23.1", "1.0.0", "0.21.4+3.g1a2b3c"] {
            assert_eq!(check(Some(found)), Ok(()), "{found}");
        }
    }

    #[test]
    fn an_unreadable_or_absent_version_passes() {
        for found in [Some("unknown"), Some("0.21"), None] {
            assert_eq!(check(found), Ok(()), "{found:?}");
        }
    }
}
