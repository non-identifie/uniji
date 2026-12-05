//! `[terminal]`: how the terminal client draws on the terminal it runs in.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Which set of marks leads a row in the terminal client.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
// The client matches every value to pick its set, so a new one must fail to compile there.
#[allow(clippy::exhaustive_enums)]
pub enum Glyphs {
    /// Characters every monospace font carries.
    Plain,
    /// Nerd Font symbols, which the terminal's font must carry.
    Extended,
    /// `extended` on a terminal known to ship the symbols itself, `plain` everywhere else.
    #[default]
    Auto,
}

/// What the terminal client raises when a session starts to need its reader
/// while the terminal lacks focus.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
// The client matches every value to pick what it raises, so a new one must fail to compile there.
#[allow(clippy::exhaustive_enums)]
pub enum Notifications {
    /// Nothing.
    Off,
    /// The bell.
    Bell,
    /// The bell and the terminal's notification.
    #[default]
    All,
}

/// Whether the terminal client's session list sits beside a session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
// The client matches every value to place its list, so a new one must fail to compile there.
#[allow(clippy::exhaustive_enums)]
pub enum SessionList {
    /// Open only while it is asked for.
    #[default]
    Drawer,
    /// Beside the transcript wherever the window holds both.
    Pinned,
}

impl SessionList {
    /// The value as the file writes it.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Drawer => "drawer",
            Self::Pinned => "pinned",
        }
    }
}

/// `[terminal]`: how the terminal client draws.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub struct Terminal {
    /// The marks a row leads with: `plain`, `extended`, or `auto`, which takes
    /// `extended` only on a terminal that ships the symbols and says which it is.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "client"))]
    pub glyphs: Glyphs,
    /// What a session that starts to need its reader raises while the terminal
    /// lacks focus: `off`, `bell`, or `all`, the bell and the terminal's
    /// notification (OSC 9).
    #[serde(default)]
    #[schemars(extend("x-read-by" = "client"))]
    pub notifications: Notifications,
    /// Whether the session list sits beside a session: `drawer`, open only
    /// while it is asked for, or `pinned`, beside the transcript wherever the
    /// window holds both. *Pin session list* writes it.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "client"))]
    pub session_list: SessionList,
    #[serde(flatten, skip_serializing)]
    #[schemars(skip)]
    pub(crate) unknown: BTreeMap<String, toml::Value>,
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::UserConfig;

    fn glyphs(source: &str) -> Result<Glyphs, crate::UserConfigError> {
        UserConfig::parse(source, Path::new("config.toml")).map(|config| config.terminal.glyphs)
    }

    #[test]
    fn terminal_glyphs_reads_each_value() {
        assert_eq!(glyphs(""), Ok(Glyphs::Auto));
        assert_eq!(glyphs("[terminal]\n"), Ok(Glyphs::Auto));
        for (written, read) in [
            ("plain", Glyphs::Plain),
            ("extended", Glyphs::Extended),
            ("auto", Glyphs::Auto),
        ] {
            assert_eq!(
                glyphs(&format!("[terminal]\nglyphs = \"{written}\"\n")),
                Ok(read),
                "{written}"
            );
        }
        assert!(glyphs("[terminal]\nglyphs = \"emoji\"\n").is_err());
    }

    fn notifications(source: &str) -> Result<Notifications, crate::UserConfigError> {
        UserConfig::parse(source, Path::new("config.toml"))
            .map(|config| config.terminal.notifications)
    }

    #[test]
    fn terminal_notifications_reads_each_value() {
        assert_eq!(notifications(""), Ok(Notifications::All));
        assert_eq!(notifications("[terminal]\n"), Ok(Notifications::All));
        for (written, read) in [
            ("off", Notifications::Off),
            ("bell", Notifications::Bell),
            ("all", Notifications::All),
        ] {
            assert_eq!(
                notifications(&format!("[terminal]\nnotifications = \"{written}\"\n")),
                Ok(read),
                "{written}"
            );
        }
        assert!(notifications("[terminal]\nnotifications = \"loud\"\n").is_err());
        assert!(notifications("[terminal]\nnotifications = true\n").is_err());
    }

    fn list(source: &str) -> Result<SessionList, crate::UserConfigError> {
        UserConfig::parse(source, Path::new("config.toml"))
            .map(|config| config.terminal.session_list)
    }

    #[test]
    fn terminal_session_list_reads_each_value() {
        assert_eq!(list(""), Ok(SessionList::Drawer));
        for read in [SessionList::Drawer, SessionList::Pinned] {
            assert_eq!(
                list(&format!(
                    "[terminal]\nsession-list = \"{}\"\n",
                    read.as_str()
                )),
                Ok(read)
            );
        }
        assert!(list("[terminal]\nsession-list = \"beside\"\n").is_err());
    }

    #[test]
    fn an_unknown_terminal_key_is_ignored_and_named() {
        let config = UserConfig::parse("[terminal]\nbell = true\n", Path::new("config.toml"))
            .expect("parses");
        assert_eq!(config.unknown_keys(), ["terminal.bell"]);
    }
}
