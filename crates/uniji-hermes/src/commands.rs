//! Hermes' slash commands as a session's `availableCommands`, and what running one answers.

use std::collections::HashSet;

use serde_json::Value;
use uniji_protocol::entry::v2;

/// The terminal client's own commands (`/density`, `/mouse`, …), which no app can run.
const TERMINAL_CATEGORY: &str = "TUI";
const NO_OUTPUT: &str = "(no output)";

#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Catalog {
    offered: Vec<v2::AvailableCommand>,
    /// Lowercase names and aliases, without `/`, that run through `slash.exec`.
    invocable: HashSet<String>,
}

impl Catalog {
    /// Reads `commands.catalog`'s answer; what it cannot read is left out.
    #[must_use]
    pub(crate) fn read(catalog: &Value) -> Self {
        let terminal: HashSet<&str> = catalog["categories"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|category| category["name"] == TERMINAL_CATEGORY)
            .flat_map(|category| pair_keys(&category["pairs"]))
            .collect();
        let mut offered = Vec::new();
        let mut invocable = HashSet::new();
        for pair in catalog["pairs"].as_array().into_iter().flatten() {
            let (Some(key), Some(description)) = (pair[0].as_str(), pair[1].as_str()) else {
                continue;
            };
            let Some(name) = key.strip_prefix('/').filter(|name| !name.is_empty()) else {
                continue;
            };
            let meta = &catalog["commands"][key];
            if terminal.contains(key) || !meta["desktop"].is_null() {
                continue;
            }
            if !invocable.insert(name.to_lowercase()) {
                continue;
            }
            let hint = subcommands(meta, &catalog["sub"][key]);
            let input = (!hint.is_empty())
                .then(|| v2::AvailableCommandInput::Text(v2::TextCommandInput::new(hint)));
            offered.push(v2::AvailableCommand::Command(
                v2::Command::new(name, description).input(input),
            ));
        }
        for (alias, canonical) in catalog["canon"].as_object().into_iter().flatten() {
            let canonical = canonical.as_str().unwrap_or_default();
            if canonical
                .strip_prefix('/')
                .is_some_and(|name| invocable.contains(&name.to_lowercase()))
                && let Some(alias) = alias.strip_prefix('/')
            {
                invocable.insert(alias.to_lowercase());
            }
        }
        Self { offered, invocable }
    }

    #[must_use]
    pub(crate) fn offered(&self) -> &[v2::AvailableCommand] {
        &self.offered
    }

    /// Whether `text` invokes one of these commands: `/name` or `/name args`.
    #[must_use]
    pub(crate) fn invokes(&self, text: &str) -> bool {
        text.strip_prefix('/')
            .and_then(|rest| rest.split(char::is_whitespace).next())
            .is_some_and(|name| self.invocable.contains(&name.to_lowercase()))
    }
}

/// `/name args` as `command.dispatch`'s `name` and `arg`, `None` when there are no arguments.
#[must_use]
pub(crate) fn split(command: &str) -> (&str, Option<&str>) {
    let command = command.strip_prefix('/').unwrap_or(command);
    match command.split_once(char::is_whitespace) {
        Some((name, arg)) if !arg.trim().is_empty() => (name, Some(arg.trim())),
        Some((name, _)) => (name, None),
        None => (command, None),
    }
}

/// `command.dispatch`'s refusal of a name that is no quick, plugin, bundle or skill command,
/// which leaves `slash.exec`'s own refusal as the error (older gateways omit `bundle/`).
#[must_use]
pub(crate) fn names_no_dispatched_command(message: &str) -> bool {
    let message = message.to_lowercase();
    message.contains("not a quick/plugin/") && message.contains("skill command")
}

fn pair_keys(pairs: &Value) -> impl Iterator<Item = &str> {
    pairs
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|pair| pair[0].as_str())
}

/// The subcommands an app may send, else every one Hermes lists, as `a|b|c`.
fn subcommands(meta: &Value, sub: &Value) -> String {
    let listed = meta
        .get("desktop_subcommands")
        .filter(|scoped| scoped.is_array())
        .unwrap_or(sub);
    listed
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>()
        .join("|")
}

/// What `slash.exec` answered a command, as `command.dispatch`'s directives.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Directive {
    /// Text the command printed: the turn's reply.
    Output(String),
    /// A prompt to submit, and what to show for it when it is not the typed line.
    Send {
        message: String,
        shown: Option<String>,
    },
    /// Another command to run with the same arguments.
    Alias(String),
}

impl Directive {
    #[must_use]
    pub(crate) fn read(answer: &Value) -> Self {
        let text = |key: &str| {
            answer[key]
                .as_str()
                .map(str::trim)
                .filter(|text| !text.is_empty())
                .map(ToString::to_string)
        };
        let kind = answer["type"].as_str();
        if kind == Some("alias")
            && let Some(target) = text("target")
        {
            return Self::Alias(target);
        }
        if matches!(kind, Some("send" | "skill"))
            && let Some(message) = text("message")
        {
            return Self::Send {
                message,
                shown: text("display"),
            };
        }
        if kind == Some("prefill") {
            return Self::output([text("notice"), text("message")]);
        }
        Self::output([text("output"), text("warning")])
    }

    fn output(parts: [Option<String>; 2]) -> Self {
        let text = parts.into_iter().flatten().collect::<Vec<_>>().join("\n\n");
        Self::Output(if text.is_empty() {
            NO_OUTPUT.to_string()
        } else {
            text
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn catalog() -> Value {
        json!({
            "pairs": [
                ["/compress", "Compress the context"],
                ["/resume", "Resume a session"],
                ["/mouse", "Set mouse tracking"],
                ["/skills", "Manage skills"],
                ["/deploy", "Deploy the site"],
                ["/work", "Work on a task"]
            ],
            "commands": {
                "/compress": {"argument_mode": "text", "desktop": null},
                "/cmp": {"argument_mode": "text", "desktop": null},
                "/resume": {"argument_mode": null, "desktop": "terminal"},
                "/skills": {"argument_mode": "options", "desktop": null,
                            "desktop_subcommands": ["pending"]}
            },
            "canon": {"/compress": "/compress", "/cmp": "/compress", "/resume": "/resume"},
            "categories": [
                {"name": "Session", "pairs": [["/compress", "Compress the context"]]},
                {"name": "TUI", "pairs": [["/mouse", "Set mouse tracking"]]}
            ],
            "sub": {"/skills": ["install", "pending"], "/compress": []},
            "skills": {"/work": {"usage": 3, "origin": "local"}}
        })
    }

    #[test]
    fn an_app_is_offered_what_it_can_run() {
        let catalog = Catalog::read(&catalog());
        let expected = vec![
            v2::AvailableCommand::Command(v2::Command::new("compress", "Compress the context")),
            v2::AvailableCommand::Command(v2::Command::new("skills", "Manage skills").input(
                v2::AvailableCommandInput::Text(v2::TextCommandInput::new("pending")),
            )),
            v2::AvailableCommand::Command(v2::Command::new("deploy", "Deploy the site")),
            v2::AvailableCommand::Command(v2::Command::new("work", "Work on a task")),
        ];
        assert_eq!(catalog.offered(), expected.as_slice());
    }

    #[test]
    fn an_offered_command_or_its_alias_is_invoked() {
        let catalog = Catalog::read(&catalog());
        assert!(catalog.invokes("/compress"));
        assert!(catalog.invokes("/CMP focus on the tests"));
        assert!(catalog.invokes("/work fix the leak"));
        assert!(!catalog.invokes("/resume 3"));
        assert!(!catalog.invokes("/mouse on"));
        assert!(!catalog.invokes("compress"));
        assert!(!catalog.invokes("/ compress"));
        assert!(!catalog.invokes("/tmp/notes.txt is empty"));
    }

    #[test]
    fn a_command_splits_into_dispatch_s_name_and_arg() {
        assert_eq!(split("/work fix the leak "), ("work", Some("fix the leak")));
        assert_eq!(split("/work"), ("work", None));
        assert_eq!(split("/work   "), ("work", None));
    }

    #[test]
    fn an_unreadable_catalog_offers_nothing() {
        assert_eq!(Catalog::read(&Value::Null), Catalog::default());
    }

    #[test]
    fn directives_read_as_hermes_clients_read_them() {
        assert_eq!(
            Directive::read(&json!({"output": "Compressed 40 messages."})),
            Directive::Output("Compressed 40 messages.".into())
        );
        assert_eq!(
            Directive::read(&json!({"type": "exec", "output": "done"})),
            Directive::Output("done".into())
        );
        assert_eq!(
            Directive::read(&json!({"type": "alias", "target": "compress"})),
            Directive::Alias("compress".into())
        );
        assert_eq!(
            Directive::read(&json!({"type": "skill", "name": "work",
                                    "message": "[skill body]", "display": "/work fix it"})),
            Directive::Send {
                message: "[skill body]".into(),
                shown: Some("/work fix it".into())
            }
        );
        assert_eq!(
            Directive::read(&json!({"type": "send", "message": "go", "notice": "⊙ Goal set"})),
            Directive::Send {
                message: "go".into(),
                shown: None
            }
        );
        assert_eq!(
            Directive::read(&json!({"type": "prefill", "message": "the undone prompt"})),
            Directive::Output("the undone prompt".into())
        );
        assert_eq!(
            Directive::read(&json!({"type": "skill", "name": "work"})),
            Directive::Output(NO_OUTPUT.into())
        );
    }
}
