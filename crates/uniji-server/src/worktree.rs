//! The branch a session asked in a new worktree runs on.

const BRANCH_PREFIX: &str = "uniji-";

/// A fresh `uniji-<8 hex>` branch name.
///
/// # Panics
///
/// Only if the OS random source fails; there is then nothing sound to name
/// the branch with.
#[must_use]
// With no OS random source there is nothing sound to name the branch with; `# Panics` says so.
#[allow(clippy::expect_used)]
pub fn new_branch() -> String {
    let suffix = getrandom::u32().expect("the OS random source is available");
    format!("{BRANCH_PREFIX}{suffix:08x}")
}

/// The hex that names a worktree's directory, from a [`new_branch`] name.
#[must_use]
pub fn branch_suffix(branch: &str) -> &str {
    branch.strip_prefix(BRANCH_PREFIX).unwrap_or(branch)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_branch_is_uniji_and_eight_hex_digits() {
        let branch = new_branch();
        let hex = branch.strip_prefix("uniji-").expect("a uniji- prefix");
        assert_eq!(hex.len(), 8, "{branch}");
        assert!(
            hex.chars().all(|digit| digit.is_ascii_hexdigit()),
            "{branch}"
        );
    }

    #[test]
    fn the_suffix_is_what_follows_the_prefix() {
        assert_eq!(branch_suffix("uniji-0a1b2c3d"), "0a1b2c3d");
    }
}
