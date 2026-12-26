//! How far a session's mode lets its agent act without asking, read from the ids agents report.

use crate::session_options::{SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory};

const ACP_MODE_URI: &str = "https://agentclientprotocol.com/protocol/session-modes#";

/// Ordered from the mode that asks the most to the one that asks nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[non_exhaustive]
pub enum ModeRisk {
    /// Plans or reads; changes nothing.
    Guarded,
    /// Asks before acting.
    Asks,
    /// Edits without asking.
    Edits,
    /// Runs anything without asking.
    Unguarded,
}

impl ModeRisk {
    /// The risk of the mode `id` names, read without case, spaces or punctuation so a choice's
    /// name ranks as its id does. An id not listed reads as one that asks.
    #[must_use]
    pub fn of(id: &str) -> Self {
        Self::listed(id).unwrap_or(Self::Asks)
    }

    /// The risk of reaching a session in the mode `id` names: an id not listed may run anything.
    #[must_use]
    pub fn of_target(id: &str) -> Self {
        Self::listed(id).unwrap_or(Self::Unguarded)
    }

    /// The risk of a mode id the table lists, and `None` for any other. An ACP mode URI is read
    /// by its fragment.
    #[must_use]
    pub fn listed(id: &str) -> Option<Self> {
        let named = id.strip_prefix(ACP_MODE_URI).unwrap_or(id);
        let folded: String = named
            .chars()
            .filter(char::is_ascii_alphanumeric)
            .map(|c| c.to_ascii_lowercase())
            .collect();
        match folded.as_str() {
            "plan" | "readonly" => Some(Self::Guarded),
            "default" | "ask" | "write" | "externalsandbox" => Some(Self::Asks),
            "acceptedits" | "autoedit" | "workspacewrite" | "auto" | "autoreview" | "assisted"
            | "agent" => Some(Self::Edits),
            "bypasspermissions" | "fullaccess" | "full" | "yolo" | "agentfullaccess"
            | "allowall" | "autoapprove" | "autopilot" | "dontask" | "build" => {
                Some(Self::Unguarded)
            }
            _ => None,
        }
    }

    /// The risk of the mode `options` hold, or [`Self::Asks`] when they declare none.
    #[must_use]
    pub fn current(options: &[SessionConfigOption]) -> Self {
        current_mode(options).map_or(Self::Asks, Self::of)
    }
}

/// The id of the mode `options` hold, when they declare one.
#[must_use]
pub fn current_mode(options: &[SessionConfigOption]) -> Option<&str> {
    options
        .iter()
        .filter(|option| option.category == Some(SessionConfigOptionCategory::Mode))
        .find_map(|option| match &option.kind {
            SessionConfigKind::Select(select) => Some(&*select.current_value.0),
            _ => None,
        })
}

#[cfg(test)]
mod tests {
    use super::ModeRisk;
    use crate::session_options::{
        SessionConfigOption, SessionConfigOptionCategory, SessionConfigSelectOption,
    };

    #[test]
    fn each_mode_a_supported_agent_offers_is_listed() {
        let uri = |mode| format!("https://agentclientprotocol.com/protocol/session-modes#{mode}");
        for (risk, modes) in [
            (ModeRisk::Guarded, &["plan", "read-only"][..]),
            (
                ModeRisk::Asks,
                &["default", "ask", "write", "external-sandbox"],
            ),
            (
                ModeRisk::Edits,
                &[
                    "acceptEdits",
                    "accept_edits",
                    "autoEdit",
                    "auto_edit",
                    "workspace-write",
                    "auto",
                    "auto-review",
                    "assisted",
                    "agent",
                ],
            ),
            (
                ModeRisk::Unguarded,
                &[
                    "bypassPermissions",
                    "full-access",
                    "full",
                    "yolo",
                    "agent-full-access",
                    "allow-all",
                    "autoApprove",
                    "autopilot",
                    "dont_ask",
                    "build",
                ],
            ),
        ] {
            for mode in modes {
                assert_eq!(ModeRisk::listed(mode), Some(risk), "{mode}");
                assert_eq!(ModeRisk::listed(&uri(mode)), Some(risk), "{mode} as a URI");
            }
        }
    }

    #[test]
    fn a_choices_name_ranks_as_its_id() {
        for (name, risk) in [
            ("Bypass permissions", ModeRisk::Unguarded),
            ("Full access", ModeRisk::Unguarded),
            ("Read-only", ModeRisk::Guarded),
        ] {
            assert_eq!(ModeRisk::of(name), risk, "{name}");
        }
    }

    #[test]
    fn an_unlisted_mode_asks_as_a_session_s_own_and_may_run_anything_as_a_target() {
        assert_eq!(ModeRisk::listed("custom-mode"), None);
        assert_eq!(ModeRisk::of("custom-mode"), ModeRisk::Asks);
        assert_eq!(ModeRisk::of_target("custom-mode"), ModeRisk::Unguarded);
        assert_eq!(ModeRisk::of_target("default"), ModeRisk::Asks);
        assert!(ModeRisk::Guarded < ModeRisk::Asks);
        assert!(ModeRisk::Asks < ModeRisk::Edits);
        assert!(ModeRisk::Edits < ModeRisk::Unguarded);
    }

    #[test]
    fn the_current_risk_is_the_mode_selects_and_asks_without_one() {
        let choices = vec![
            SessionConfigSelectOption::new("ask", "Ask"),
            SessionConfigSelectOption::new("yolo", "Bypass"),
        ];
        let mode = SessionConfigOption::select("mode", "Mode", "yolo", choices.clone())
            .category(SessionConfigOptionCategory::Mode);
        let uncategorised = SessionConfigOption::select("style", "Style", "yolo", choices);

        assert_eq!(ModeRisk::current(&[mode]), ModeRisk::Unguarded);
        assert_eq!(ModeRisk::current(&[uncategorised]), ModeRisk::Asks);
        assert_eq!(ModeRisk::current(&[]), ModeRisk::Asks);
    }
}
