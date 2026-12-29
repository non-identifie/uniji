//! What the person set the plugin to pass over.

use anyhow::{Context, Result};
use serde::Deserialize;
use uniji_daemon::agent_plugins::SETTINGS_ENV;

/// The plugin's settings, which its manifest declares.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "kebab-case")]
pub struct Ignored {
    /// A comment that holds one of these wakes nobody. A message asks the agent for the first.
    pub comment_markers: Vec<String>,
    /// A commit status with one of these names is not read.
    pub ignored_statuses: Vec<String>,
}

impl Ignored {
    /// What the daemon gave this process, or nothing when it gave none.
    pub(crate) fn given() -> Result<Self> {
        std::env::var(SETTINGS_ENV).map_or_else(|_| Ok(Self::default()), |given| Self::read(&given))
    }

    /// Leaves out a blank marker, which every comment would hold.
    fn read(given: &str) -> Result<Self> {
        let mut read: Self =
            serde_json::from_str(given).with_context(|| format!("reading {SETTINGS_ENV}"))?;
        read.comment_markers
            .retain(|marker| !marker.trim().is_empty());
        Ok(read)
    }

    pub(crate) fn marks(&self, comment: &str) -> bool {
        let mut markers = self.comment_markers.iter();
        markers.any(|marker| comment.contains(marker))
    }

    pub(crate) fn has_status(&self, name: &str) -> bool {
        self.ignored_statuses.iter().any(|ignored| ignored == name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_blank_marker_marks_no_comment() {
        let ignored = Ignored::read(r#"{"comment-markers": ["", " ", "<!-- bot -->"]}"#);
        let ignored = ignored.expect("reads");
        assert!(!ignored.marks("Look at this."));
        assert!(ignored.marks("Done. <!-- bot -->"));
    }
}
