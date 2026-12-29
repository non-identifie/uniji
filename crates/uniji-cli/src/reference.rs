//! `uniji docs`: the command line as Markdown, for an agent that drives it, read off the
//! same definitions the arguments are parsed with.

use std::io::Write;

use anyhow::Result;
use schemars::schema_for;
use uniji_config::BackendKind;

use crate::document;
use crate::exit::ExitKind;
use crate::kinds;

/// A task an agent does with the CLI, as the commands it runs. Each step is one `uniji`
/// command line, with `$NAME` for a value the caller has; a test runs every step as written.
#[derive(Debug)]
pub struct Recipe {
    /// The recipe's heading.
    pub title: &'static str,
    /// What to know before running it.
    pub prose: &'static str,
    /// The commands, in order.
    pub steps: &'static [Step],
}

/// One command line of a [`Recipe`].
#[derive(Debug)]
pub struct Step {
    /// The command line, with `$NAME` for a value the caller has.
    pub command: &'static str,
    /// A shell variable the step sets from a member of its `--json` document.
    pub capture: Option<Capture>,
}

/// A shell variable a [`Step`] sets.
#[derive(Debug)]
pub struct Capture {
    /// The variable's name.
    pub variable: &'static str,
    /// The `--json` document's member it is set from.
    pub member: &'static str,
}

/// What `uniji docs` prints under Recipes.
pub const RECIPES: &[Recipe] = &[
    Recipe {
        title: "Start a session in a worktree and read its id",
        prose: "`--worktree` cuts a new worktree of the repository holding `--cwd`, and the \
            document's `cwd` is the worktree's path. `start` returns once the first prompt is \
            accepted; the turn runs on.",
        steps: &[Step {
            command: "uniji session start --cwd \"$REPO\" --worktree --title \"Fix the parser\" \
                --prompt \"Make the parser tests pass\" --json",
            capture: Some(Capture {
                variable: "ID",
                member: "sessionId",
            }),
        }],
    },
    Recipe {
        title: "Rename and archive the session this runs in",
        prose: "Run inside a session the daemon started, an omitted id means that session, found \
            from the variables the daemon sets in the agent's environment. The title replaces \
            the session's, a person's included.",
        steps: &[
            Step {
                command: "uniji session rename \"Parser fixed, ready for review\"",
                capture: None,
            },
            Step {
                command: "uniji session archive",
                capture: None,
            },
        ],
    },
    Recipe {
        title: "Change a session's model while it runs",
        prose: "Values are the ones `session start` takes, and a refusal names what the agent \
            offers. `--option` sets any other option by the `configId` that `session show --json` \
            lists under `settings`. A value only a person can confirm exits 6, unchanged. An agent \
            holding the session tools calls `configure_session` instead.",
        steps: &[Step {
            command: "uniji session set \"$ID\" --model opus --effort high",
            capture: None,
        }],
    },
    Recipe {
        title: "Send to a session and wait for its turn",
        prose: "`send` queues behind a running turn and returns once the prompt is accepted. \
            `wait` exits 0 when the turn ends, and with `--until requires_action` exits 6 as soon as \
            the session needs the person. `tail` prints the last reply, and with `--turns <N>` the \
            last N turns, the running one included. An agent holding the session tools calls \
            `send_message`, `wait_session` and `read_reply` instead.",
        steps: &[
            Step {
                command: "uniji session send \"$ID\" \"Run the whole test suite\"",
                capture: None,
            },
            Step {
                command: "uniji session wait \"$ID\" --until requires_action --timeout 600",
                capture: None,
            },
            Step {
                command: "uniji session tail \"$ID\"",
                capture: None,
            },
        ],
    },
    Recipe {
        title: "List what waits on a person",
        prose: "A turn waiting on a permission or a question is `requires_action`; one background \
            work raised leaves the session `idle` with `needsUser` set. A listing asks the daemon \
            that runs and never starts one. A person reads and answers what a session asks with \
            `uniji session answer`, which is refused inside a session.",
        steps: &[Step {
            command: "uniji session list --state requires_action --json",
            capture: None,
        }],
    },
];

/// What a verb's `--json` prints.
enum Document {
    Schema(schemars::Schema),
    /// A shape the wire already has, named rather than restated.
    Wire(&'static str),
}

/// Each verb that takes `--json`, by its path under `uniji`; a test fails on one missing here.
fn documents(verb: &str, offered: &[BackendKind]) -> Vec<(Option<&'static str>, Document)> {
    let schema = |schema| Document::Schema(kinds::name_offered(schema, offered));
    match verb {
        "run" => vec![
            (None, schema(schema_for!(document::Run))),
            (
                Some("With `--detach`"),
                schema(schema_for!(document::Detached)),
            ),
        ],
        "pair" => vec![(None, schema(schema_for!(document::Pairing)))],
        "session list" => vec![(
            None,
            Document::Wire(
                "`{\"sessions\": [...], \"archivedLeftOut\"}`: each a session row (below), \
                 and how many archived sessions `--limit` left out, a member present only \
                 when it left one out.",
            ),
        )],
        "session show" | "session wait" => {
            vec![(None, Document::Wire("The session row (below)."))]
        }
        "session tail" => vec![(
            None,
            Document::Wire(
                "`{\"sessionId\", \"running\", \"transcript\": [...]}`: the last reply's \
                 turn, or with `--turns` the last N, as the protocol's `TranscriptEntry` \
                 values, and whether the last turn printed is still in flight.",
            ),
        )],
        "session answer" => vec![(
            None,
            Document::Wire(
                "`{\"sessionId\", \"pendingPermissions\": [...], \"pendingElicitations\": [...]}`: \
                 what the session waits on, oldest first in each, in the shapes of the protocol's \
                 `_sh.uniji/permission/requested` and `_sh.uniji/elicitation/requested`. An \
                 answer takes no `--json`.",
            ),
        )],
        "session start" => vec![
            (None, schema(schema_for!(document::Started))),
            (
                Some("With `--at`"),
                schema(schema_for!(document::StartedLater)),
            ),
        ],
        "session fork" => vec![(None, schema(schema_for!(document::Forked)))],
        "device list" => vec![(None, schema(schema_for!(document::DeviceList)))],
        "agent list" => vec![(None, schema(schema_for!(document::AdapterList)))],
        "agent outdated" => vec![(None, schema(schema_for!(document::OutdatedList)))],
        "plugin list" => vec![(None, schema(schema_for!(document::PluginList)))],
        "agent-host list" => vec![(None, schema(schema_for!(document::AdapterHostList)))],
        "server list" => vec![(None, schema(schema_for!(document::BackendList)))],
        "server discover" => vec![(None, schema(schema_for!(document::DiscoveredList)))],
        "config list" => vec![(None, schema(schema_for!(document::ConfigList)))],
        "config check" => vec![(None, schema(schema_for!(document::ConfigCheck)))],
        _ => Vec::new(),
    }
}

fn write_session_row(out: &mut impl Write) -> Result<()> {
    writeln!(
        out,
        "## The session row
"
    )?;
    writeln!(
        out,
        "What `session show` and `session wait` print, and each of `session list`'s \
         `sessions`: the protocol's `SessionInfo`, as the wire has it.\n"
    )?;
    let row = schema_for!(uniji_protocol::session::SessionInfo);
    writeln!(
        out,
        "```json\n{}\n```\n",
        serde_json::to_string_pretty(&row)?
    )?;
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tier {
    Public,
    Experimental,
}

impl Tier {
    const fn word(self) -> &'static str {
        match self {
            Self::Public => "public",
            Self::Experimental => "experimental",
        }
    }
}

const EXPERIMENTAL: &str = "(experimental)";

/// A verb as the reference prints it: a command with no subcommand of its own.
struct Verb {
    path: String,
    tier: Tier,
    command: clap::Command,
}

fn verbs(root: &clap::Command) -> Vec<Verb> {
    let mut root = root.clone();
    root.build();
    let mut verbs = vec![Verb {
        path: String::new(),
        tier: Tier::Public,
        command: root.clone(),
    }];
    collect(&root, "", Tier::Public, &mut verbs);
    verbs
}

fn collect(parent: &clap::Command, path: &str, tier: Tier, verbs: &mut Vec<Verb>) {
    for command in parent.get_subcommands() {
        if command.is_hide_set() || command.get_name() == "help" {
            continue;
        }
        let path = format!("{path} {}", command.get_name()).trim().to_string();
        let tier = if about(command).starts_with(EXPERIMENTAL) {
            Tier::Experimental
        } else {
            tier
        };
        if command.has_subcommands() {
            collect(command, &path, tier, verbs);
        } else {
            verbs.push(Verb {
                path,
                tier,
                command: command.clone(),
            });
        }
    }
}

fn about(command: &clap::Command) -> String {
    command
        .get_long_about()
        .or_else(|| command.get_about())
        .map(ToString::to_string)
        .unwrap_or_default()
}

/// `uniji docs`'s arguments.
#[derive(Debug, clap::Args)]
pub struct DocsArgs {
    /// The verb, or group of verbs, to print, as words: `session list`.
    #[arg(value_name = "VERB")]
    verb: Vec<String>,
    /// Print every verb, the whole reference.
    #[arg(long, conflicts_with = "verb")]
    all: bool,
}

impl DocsArgs {
    /// The part these arguments ask for.
    #[must_use]
    pub fn part(&self) -> Part<'_> {
        match (self.verb.as_slice(), self.all) {
            (_, true) => Part::All,
            ([], false) => Part::Overview,
            (words, false) => Part::Verbs(words),
        }
    }
}

/// Which part of the reference `uniji docs` prints.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub enum Part<'a> {
    /// The overview: what every verb shares, the recipes, an index of the verbs and the exit
    /// codes.
    Overview,
    /// The verbs whose path is these words or starts with them.
    Verbs(&'a [String]),
    /// All of it.
    All,
}

/// Prints `part` of the reference.
///
/// # Errors
///
/// When `out` cannot be written, or exits `2` when no verb is named by `Part::Verbs`' words.
pub fn write(
    root: &clap::Command,
    offered: &[BackendKind],
    part: Part<'_>,
    out: &mut impl Write,
) -> Result<()> {
    match part {
        Part::Overview => {
            write_preamble(root, out)?;
            write_index(root, out)?;
            write_exit_codes(out)
        }
        Part::Verbs(words) => {
            let words = words.strip_prefix(&["uniji".to_string()]).unwrap_or(words);
            write_verbs(root, offered, &words.join(" "), out)
        }
        Part::All => {
            write_preamble(root, out)?;
            writeln!(out, "## Verbs\n")?;
            for verb in verbs(root) {
                write_verb(&verb, offered, out)?;
            }
            write_session_row(out)?;
            write_exit_codes(out)
        }
    }
}

fn write_preamble(root: &clap::Command, out: &mut impl Write) -> Result<()> {
    writeln!(out, "# The `uniji` command line\n")?;
    writeln!(
        out,
        "Printed by `uniji docs` from the binary's own definitions, so it describes the build \
         that printed it. A **public** verb's name, arguments, output and exit codes are what a \
         release promises; an **experimental** one may change or leave in any release. \
         Commands a program starts and a person never does are left out.\n"
    )?;
    writeln!(
        out,
        "Bare `uniji docs` prints an overview with an index of the verbs. `uniji docs <verb>` \
         prints a verb's arguments and what its `--json` prints, as `uniji docs session list` \
         does, and `uniji docs session` prints every `session` verb. `uniji docs --all` prints \
         the whole reference.\n"
    )?;
    writeln!(
        out,
        "Standard output is the result and standard error everything else. Human output is not \
         a contract: a script passes `--json`, which prints one object per run with camelCase \
         members. A failed run prints none, only its line on standard error, except \
         `run --json` without `--detach`, whose object carries the failure in `error`, and \
         `session wait --json`, which prints the row it stopped on before exiting non-zero. \
         Adding a member is not a break; removing or renaming one is.\n"
    )?;
    write_globals(root, out)?;
    write_recipes(out)
}

fn write_index(root: &clap::Command, out: &mut impl Write) -> Result<()> {
    writeln!(out, "## Verbs\n")?;
    for verb in verbs(root) {
        let name = format!("uniji {}", verb.path);
        let summary = first_sentence(&about(&verb.command));
        writeln!(out, "- `{}` ({}): {summary}", name.trim(), verb.tier.word())?;
    }
    writeln!(out)?;
    Ok(())
}

fn first_sentence(about: &str) -> String {
    let text = about
        .trim_start_matches(EXPERIMENTAL)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    match text.find(". ") {
        Some(end) => text[..=end].to_string(),
        None => text,
    }
}

const PRINTS_THE_ROW: [&str; 3] = ["session list", "session show", "session wait"];

fn write_verbs(
    root: &clap::Command,
    offered: &[BackendKind],
    named: &str,
    out: &mut impl Write,
) -> Result<()> {
    let chosen: Vec<Verb> = verbs(root)
        .into_iter()
        .filter(|verb| {
            verb.path == named
                || verb
                    .path
                    .strip_prefix(named)
                    .is_some_and(|rest| rest.starts_with(' '))
        })
        .collect();
    if chosen.is_empty() {
        return Err(crate::exit::usage(format!(
            "no verb `uniji {named}`; `uniji docs` lists them"
        )));
    }
    for verb in &chosen {
        write_verb(verb, offered, out)?;
    }
    if chosen
        .iter()
        .any(|verb| PRINTS_THE_ROW.contains(&verb.path.as_str()))
    {
        write_session_row(out)?;
    }
    Ok(())
}

fn write_globals(root: &clap::Command, out: &mut impl Write) -> Result<()> {
    writeln!(out, "## Options every verb takes\n")?;
    let mut root = root.clone();
    root.build();
    for arg in root.get_arguments() {
        if arg.is_global_set() || arg.get_id() == super::SETTINGS {
            write_arg(arg, out)?;
        }
    }
    writeln!(out)?;
    Ok(())
}

fn write_recipes(out: &mut impl Write) -> Result<()> {
    writeln!(out, "## Recipes\n")?;
    for recipe in RECIPES {
        writeln!(out, "### {}\n\n{}\n\n```sh", recipe.title, recipe.prose)?;
        for step in recipe.steps {
            writeln!(out, "{}", render_step(step))?;
        }
        writeln!(out, "```\n")?;
    }
    Ok(())
}

/// One step as a shell line. A capture's `jq -e` fails the assignment when the command
/// printed no document or one without the member, as `pipefail` alone would not.
#[must_use]
pub fn render_step(step: &Step) -> String {
    match &step.capture {
        Some(capture) => format!(
            "{}=$({} | jq -re .{})",
            capture.variable, step.command, capture.member
        ),
        None => step.command.to_string(),
    }
}

fn write_verb(verb: &Verb, offered: &[BackendKind], out: &mut impl Write) -> Result<()> {
    let name = format!("uniji {}", verb.path);
    writeln!(
        out,
        "### `{}`\n\nTier: {}.\n",
        name.trim(),
        verb.tier.word()
    )?;
    let about = about(&verb.command);
    let about = about.trim_start_matches(EXPERIMENTAL).trim();
    if !about.is_empty() {
        writeln!(out, "{}\n", one_paragraph_per_blank_line(about))?;
    }
    let usage = verb
        .command
        .clone()
        .render_usage()
        .to_string()
        .replace("Usage: ", "");
    writeln!(out, "```text\n{usage}\n```\n")?;
    let own: Vec<&clap::Arg> = verb
        .command
        .get_arguments()
        .filter(|arg| {
            !arg.is_hide_set()
                && !arg.is_global_set()
                && !matches!(arg.get_id().as_str(), "help" | "version" | super::SETTINGS)
        })
        .collect();
    for arg in &own {
        write_arg(arg, out)?;
    }
    if !own.is_empty() {
        writeln!(out)?;
    }
    if let Some(setup) = editor_setup(&verb.path) {
        writeln!(out, "{setup}\n")?;
    }
    for (when, document) in documents(&verb.path, offered) {
        match when {
            Some(when) => writeln!(out, "{when}, `--json` prints:\n")?,
            None => writeln!(out, "`--json` prints:\n")?,
        }
        match document {
            Document::Schema(schema) => {
                writeln!(
                    out,
                    "```json\n{}\n```\n",
                    serde_json::to_string_pretty(&schema)?
                )?;
            }
            Document::Wire(shape) => writeln!(out, "{shape}\n")?,
        }
    }
    Ok(())
}

/// How an editor is told to start the verb as its agent.
fn editor_setup(verb: &str) -> Option<&'static str> {
    match verb {
        "acp" => Some(
            "In Zed 1.32 or later, `~/.config/zed/settings.json` names it under \
             `agent_servers`, and the **uniji** agent is then picked from **+** in the Agent \
             panel. The `command` is the absolute path `command -v uniji` prints, since Zed \
             starts an agent without a login shell's `PATH`. Each entry starts its new \
             sessions on one agent, so a second agent is a second entry naming it with \
             `--agent`:\n\n\
             ```json\n\
             {\n  \
             \"agent_servers\": {\n    \
             \"uniji\": {\n      \
             \"type\": \"custom\",\n      \
             \"command\": \"/opt/homebrew/bin/uniji\",\n      \
             \"args\": [\"acp\"]\n    \
             },\n    \
             \"uniji codex\": {\n      \
             \"type\": \"custom\",\n      \
             \"command\": \"/opt/homebrew/bin/uniji\",\n      \
             \"args\": [\"acp\", \"--agent\", \"codex\"]\n    \
             }\n  \
             }\n\
             }\n\
             ```",
        ),
        _ => None,
    }
}

fn one_paragraph_per_blank_line(text: &str) -> String {
    text.split("\n\n")
        .map(|paragraph| paragraph.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn write_arg(arg: &clap::Arg, out: &mut impl Write) -> Result<()> {
    let value = arg.get_value_names().map_or_else(
        || format!("<{}>", arg.get_id().as_str().to_uppercase()),
        |names| {
            names
                .iter()
                .map(|name| format!("<{name}>"))
                .collect::<Vec<_>>()
                .join(" ")
        },
    );
    let takes_value = arg.get_action().takes_values();
    let spelled = match arg.get_long() {
        Some(long) if takes_value => format!("--{long} {value}"),
        Some(long) => format!("--{long}"),
        None => value,
    };
    let help = arg
        .get_long_help()
        .or_else(|| arg.get_help())
        .map(|help| {
            help.to_string()
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
        })
        .unwrap_or_default();
    let mut facts = Vec::new();
    if arg.is_required_set() {
        facts.push("required".to_string());
    }
    let defaults: Vec<String> = arg
        .get_default_values()
        .iter()
        .map(|value| value.to_string_lossy().into_owned())
        .collect();
    if takes_value && !defaults.is_empty() {
        facts.push(format!("default `{}`", defaults.join(",")));
    }
    let choices: Vec<String> = arg
        .get_possible_values()
        .iter()
        .filter(|value| !value.is_hide_set())
        .map(|value| format!("`{}`", value.get_name()))
        .collect();
    if takes_value && !choices.is_empty() {
        facts.push(format!("one of {}", choices.join(", ")));
    }
    let facts = if facts.is_empty() {
        String::new()
    } else {
        format!(" ({})", facts.join("; "))
    };
    let help = if help.is_empty() {
        String::new()
    } else {
        format!(": {help}")
    };
    writeln!(out, "- `{spelled}`{facts}{help}")?;
    Ok(())
}

fn write_exit_codes(out: &mut impl Write) -> Result<()> {
    writeln!(out, "## Exit codes\n")?;
    writeln!(
        out,
        "A code is a kind a script acts on; a new kind takes the next number, and a number is \
         never reused. An error is one line on standard error. `run --json` spells the kind in \
         its `error.kind`.\n"
    )?;
    writeln!(out, "| Code | Kind | Meaning |\n|---|---|---|")?;
    writeln!(out, "| `0` | | Done. |")?;
    let mut kinds = ExitKind::ALL;
    kinds.sort_by_key(|kind| kind.code());
    for kind in kinds {
        let spelled = serde_json::to_value(kind)?;
        writeln!(
            out,
            "| `{}` | `{}` | {} |",
            kind.code(),
            spelled.as_str().unwrap_or_default(),
            kind.meaning()
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part(part: Part<'_>) -> Result<String> {
        let mut out = Vec::new();
        write(
            &crate::command_with(&[], &crate::server_kind::every(&[])),
            &crate::server_kind::names(&crate::server_kind::every(&[])),
            part,
            &mut out,
        )?;
        Ok(String::from_utf8(out).expect("utf-8"))
    }

    fn printed() -> String {
        part(Part::All).expect("prints")
    }

    fn words(named: &str) -> Vec<String> {
        named.split(' ').map(str::to_string).collect()
    }

    #[test]
    fn the_overview_indexes_every_verb_without_its_arguments() {
        let overview = part(Part::Overview).expect("prints");
        for verb in verbs(&crate::command_with(&[], &crate::server_kind::every(&[]))) {
            let name = format!("uniji {}", verb.path);
            assert!(
                overview.contains(&format!("- `{}` ({})", name.trim(), verb.tier.word())),
                "{name}"
            );
        }
        assert!(!overview.contains(&heading("session list")), "{overview}");
        assert!(overview.contains("## Recipes"), "{overview}");
        assert!(overview.contains("## Exit codes"), "{overview}");
        assert!(overview.len() * 4 < printed().len(), "{}", overview.len());
    }

    #[test]
    fn a_verb_prints_its_part_and_the_row_it_prints() {
        let list = part(Part::Verbs(&words("session list"))).expect("prints");
        assert!(list.starts_with(&heading("session list")), "{list}");
        assert!(!list.contains(&heading("session show")), "{list}");
        assert!(list.contains("## The session row"), "{list}");
        let pair = part(Part::Verbs(&words("pair"))).expect("prints");
        assert!(!pair.contains("## The session row"), "{pair}");
    }

    #[test]
    fn the_bare_command_is_named_as_the_index_names_it() {
        let bare = part(Part::Verbs(&words("uniji"))).expect("prints");
        assert!(bare.starts_with(&heading("")), "{bare}");
        let list = part(Part::Verbs(&words("uniji session list"))).expect("prints");
        assert!(list.starts_with(&heading("session list")), "{list}");
    }

    #[test]
    fn a_group_prints_each_of_its_verbs() {
        let session = part(Part::Verbs(&words("session"))).expect("prints");
        for verb in ["session list", "session show", "session archive"] {
            assert!(session.contains(&heading(verb)), "{verb}");
        }
        assert!(!session.contains(&heading("pair")), "{session}");
    }

    #[test]
    fn an_unknown_verb_is_wrong_usage_naming_the_index() {
        for named in ["nope", "sess"] {
            let error = part(Part::Verbs(&words(named))).expect_err(named);
            assert_eq!(crate::exit::code_of(&error), 2, "{error:#}");
            assert!(format!("{error:#}").contains("`uniji docs` lists them"));
        }
    }

    fn heading(path: &str) -> String {
        format!("### `{}`\n", format!("uniji {path}").trim())
    }

    /// Every command help shows, walked apart from the reference's own walk.
    fn shown(command: &clap::Command, path: &str, found: &mut Vec<String>) {
        for sub in command.get_subcommands() {
            if sub.is_hide_set() || sub.get_name() == "help" {
                continue;
            }
            let path = format!("{path} {}", sub.get_name()).trim().to_string();
            if sub.has_subcommands() {
                shown(sub, &path, found);
            } else {
                found.push(path);
            }
        }
    }

    #[test]
    fn every_verb_help_shows_is_in_the_reference() {
        let printed = printed();
        let mut found = vec![String::new()];
        shown(
            &<crate::Cli as clap::CommandFactory>::command(),
            "",
            &mut found,
        );
        assert!(found.iter().any(|path| path == "session wait"), "{found:?}");
        for path in found {
            assert!(
                printed.contains(&heading(&path)),
                "`uniji {path}` is missing"
            );
        }
    }

    #[test]
    fn plumbing_is_left_out() {
        let printed = printed();
        for plumbing in [
            "session-mcp",
            "adapter-host launch",
            "adapter-host serve",
            "tui",
        ] {
            assert!(!printed.contains(&heading(plumbing)), "{plumbing}");
        }
    }

    #[test]
    fn experimental_verbs_say_so_and_public_ones_do_not() {
        let printed = printed();
        for (path, tier) in [
            ("session start", "Tier: experimental."),
            ("agent-host list", "Tier: experimental."),
            ("plugin approve", "Tier: experimental."),
            ("agent-host stop", "Tier: experimental."),
            ("session list", "Tier: public."),
            ("run", "Tier: public."),
        ] {
            let at = printed.find(&heading(path)).expect(path);
            let after = &printed[at + heading(path).len()..];
            assert!(after.trim_start().starts_with(tier), "{path}: {after:.80}");
        }
    }

    #[test]
    fn every_verb_taking_json_names_what_it_prints() {
        for verb in verbs(&crate::command_with(&[], &crate::server_kind::every(&[]))) {
            let takes_json = verb
                .command
                .get_arguments()
                .any(|arg| arg.get_long() == Some("json"));
            assert_eq!(
                takes_json,
                !documents(
                    &verb.path,
                    &crate::server_kind::names(&crate::server_kind::every(&[]))
                )
                .is_empty(),
                "`uniji {}`",
                verb.path
            );
        }
    }

    #[test]
    fn every_exit_code_is_listed() {
        let printed = printed();
        for kind in ExitKind::ALL {
            assert!(
                printed.contains(&format!("| `{}` |", kind.code())),
                "{kind:?}"
            );
        }
    }

    #[test]
    fn a_capture_renders_with_jq_e_so_a_missing_member_fails() {
        let step = Step {
            command: "uniji session start --json",
            capture: Some(Capture {
                variable: "ID",
                member: "sessionId",
            }),
        };
        assert_eq!(
            render_step(&step),
            "ID=$(uniji session start --json | jq -re .sessionId)"
        );
    }

    #[test]
    fn every_recipe_step_is_printed_as_written() {
        let printed = printed();
        for recipe in RECIPES {
            assert!(printed.contains(recipe.title));
            for step in recipe.steps {
                assert!(step.command.starts_with("uniji "), "{}", step.command);
                assert!(printed.contains(&render_step(step)), "{}", step.command);
            }
        }
    }
}
