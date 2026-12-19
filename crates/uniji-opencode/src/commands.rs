//! `OpenCode`'s commands as a session's `availableCommands`, and the prompt that runs one.
//! The `OpenCode` backend page § Slash commands

use std::collections::HashSet;

use serde_json::Value;
use uniji_protocol::entry::v2;

#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Commands {
    offered: Vec<v2::AvailableCommand>,
    names: HashSet<String>,
}

impl Commands {
    /// Reads `GET /api/command`'s answer; a row without a name is left out.
    #[must_use]
    pub(crate) fn read(answer: &Value) -> Self {
        let mut commands = Self::default();
        for row in answer["data"].as_array().into_iter().flatten() {
            let Some(name) = row["name"].as_str().filter(|name| !name.is_empty()) else {
                continue;
            };
            if !commands.names.insert(name.to_string()) {
                continue;
            }
            let description = row["description"].as_str().unwrap_or_default();
            commands
                .offered
                .push(v2::AvailableCommand::Command(v2::Command::new(
                    name,
                    description,
                )));
        }
        commands
    }

    #[must_use]
    pub(crate) fn offered(&self) -> &[v2::AvailableCommand] {
        &self.offered
    }

    /// The command `text` runs and its arguments, when it is `/name` or `/name args` and `name`
    /// is one of these: `OpenCode` matches names exactly.
    #[must_use]
    pub(crate) fn invoked<'a>(&self, text: &'a str) -> Option<(&'a str, &'a str)> {
        let rest = text.trim().strip_prefix('/')?;
        let (name, args) = rest.split_once(char::is_whitespace).unwrap_or((rest, ""));
        self.names.contains(name).then(|| (name, args.trim()))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn listed() -> Commands {
        Commands::read(&json!({"location": {"directory": "/w"}, "data": [
            {"name": "review", "description": "Review the diff"},
            {"name": "goal"},
            {"name": ""},
            {"name": "review", "description": "a second review"},
        ]}))
    }

    #[test]
    fn rows_become_commands_once_each_with_or_without_a_description() {
        assert_eq!(
            listed().offered(),
            [
                v2::AvailableCommand::Command(v2::Command::new("review", "Review the diff")),
                v2::AvailableCommand::Command(v2::Command::new("goal", "")),
            ]
        );
    }

    #[test]
    fn a_listed_name_is_invoked_with_its_arguments() {
        let commands = listed();
        assert_eq!(
            commands.invoked("/review src/lib.rs  now "),
            Some(("review", "src/lib.rs  now"))
        );
        assert_eq!(commands.invoked("  /goal"), Some(("goal", "")));
        assert_eq!(
            commands.invoked("/goal\nship it"),
            Some(("goal", "ship it"))
        );
    }

    #[test]
    fn an_unlisted_name_or_plain_text_invokes_nothing() {
        let commands = listed();
        assert_eq!(commands.invoked("/Review"), None);
        assert_eq!(commands.invoked("/compact"), None);
        assert_eq!(commands.invoked("review this"), None);
        assert_eq!(commands.invoked("/"), None);
    }
}
