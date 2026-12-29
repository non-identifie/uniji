//! Orca's slash commands as a session's available ones. The Orca backend page § Sessions

use std::collections::HashSet;

use serde_json::Value;
use uniji_protocol::entry::v2;

/// An `AgentSessionSlashCommand` list: those a person can run here by `/name`, each name once.
/// Codex runs a skill by `$name`. `native-chat-agent-profiles.ts`
pub(crate) fn read(listed: &Value, agent: &str) -> Vec<v2::AvailableCommand> {
    let mut seen = HashSet::new();
    listed
        .as_array()
        .into_iter()
        .flatten()
        .filter(|command| command["unavailableReason"].is_null())
        .filter(|command| !(agent == "codex" && command["kind"] == "skill"))
        .filter_map(|command| {
            let name = command["name"].as_str()?;
            if !seen.insert(name) {
                return None;
            }
            let description = command["description"].as_str().unwrap_or_default();
            let input = command["argumentHint"]
                .as_str()
                .filter(|hint| !hint.is_empty())
                .map(|hint| v2::AvailableCommandInput::Text(v2::TextCommandInput::new(hint)));
            Some(v2::AvailableCommand::Command(
                v2::Command::new(name, description).input(input),
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_skill_codex_runs_by_another_name_is_not_a_command() {
        let listed = json!([
            {"name": "goal", "kind": "command"},
            {"name": "review", "kind": "skill", "path": "/s/SKILL.md"},
        ]);
        let names = |agent: &str| {
            let read = serde_json::to_value(read(&listed, agent)).expect("serialises");
            read.as_array()
                .expect("commands")
                .iter()
                .map(|command| command["name"].as_str().expect("a name").to_string())
                .collect::<Vec<_>>()
        };

        assert_eq!(names("codex"), ["goal"]);
        assert_eq!(names("claude"), ["goal", "review"]);
    }
}
