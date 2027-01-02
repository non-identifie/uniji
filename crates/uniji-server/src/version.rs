//! The oldest backend release a translator serves.

use crate::pipe::TooOld;

/// Refuses `found` below `minimum`; a prerelease sits below its release, as semver orders it.
/// A version that is absent or does not read as semver passes with a warning.
///
/// # Errors
///
/// [`TooOld`] when `found` reads as semver and sorts below `minimum`.
pub fn at_least(backend: &str, found: Option<&str>, minimum: &str) -> Result<(), TooOld> {
    let Some(floor) = parse(minimum) else {
        tracing::error!("{backend} minimum {minimum} is not semver; no floor checked");
        return Ok(());
    };
    let Some(found) = found else {
        tracing::warn!("{backend} reported no version; serving it as {minimum} or later");
        return Ok(());
    };
    match parse(found) {
        Some(version) if version < floor => Err(TooOld {
            backend: backend.into(),
            found: found.into(),
            minimum: minimum.into(),
        }),
        Some(_) => Ok(()),
        None => {
            tracing::warn!(
                found,
                "{backend} version unreadable; serving it as {minimum} or later"
            );
            Ok(())
        }
    }
}

/// Whether `found` reads as semver and is `since` or later: a feature a release brought is not
/// counted on from a server whose version cannot be read.
pub fn reaches(found: Option<&str>, since: &str) -> bool {
    found
        .and_then(parse)
        .zip(parse(since))
        .is_some_and(|(found, since)| found >= since)
}

fn parse(version: &str) -> Option<semver::Version> {
    semver::Version::parse(version.trim().trim_start_matches('v')).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_version_below_the_floor_is_refused_with_both_versions() {
        assert_eq!(
            at_least("Backend", Some("0.9.1"), "0.9.2"),
            Err(TooOld {
                backend: "Backend".into(),
                found: "0.9.1".into(),
                minimum: "0.9.2".into(),
            })
        );
    }

    #[test]
    fn the_floor_and_later_pass() {
        for found in [
            "0.9.2",
            "v0.9.2",
            "0.9.10",
            "0.10.0-beta.1",
            "1.0.0",
            "0.9.2+3.g1a2b3c",
        ] {
            assert_eq!(at_least("Backend", Some(found), "0.9.2"), Ok(()), "{found}");
        }
    }

    #[test]
    fn a_prerelease_of_the_floor_is_below_it() {
        assert!(at_least("Backend", Some("0.9.2-beta.3"), "0.9.2").is_err());
        assert_eq!(
            at_least("Backend", Some("0.9.2-beta.3"), "0.9.2-beta.1"),
            Ok(())
        );
    }

    #[test]
    fn a_minor_is_compared_as_a_number_not_as_text() {
        assert!(at_least("Backend", Some("0.10.0"), "0.9.2").is_ok());
        assert!(at_least("Backend", Some("0.3.0"), "0.21.4").is_err());
    }

    #[test]
    fn an_unreadable_or_absent_version_passes() {
        for found in [Some("unknown"), Some("0.21"), None] {
            assert_eq!(at_least("Backend", found, "0.9.2"), Ok(()), "{found:?}");
        }
    }

    #[test]
    fn a_feature_is_counted_on_only_from_a_version_that_reads_as_its_release_or_later() {
        for found in ["2.4.0", "v2.4.0", "2.10.0", "3.0.0"] {
            assert!(reaches(Some(found), "2.4.0"), "{found}");
        }
        for found in [Some("2.3.9"), Some("2.4.0-beta.1"), Some("2.4"), None] {
            assert!(!reaches(found, "2.4.0"), "{found:?}");
        }
    }
}
