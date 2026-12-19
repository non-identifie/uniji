//! `uniji session start`: a session a program asks for, its first prompt
//! handed over without waiting for the turn.

use std::path::PathBuf;

use anyhow::{Context, Result};
use tokio::io::AsyncWrite;

use uniji_client::daemon::{Connection, LocalDaemon, Wanted};
use uniji_protocol::meta::{self, key};
use uniji_protocol::prompt::{ContentBlock, IdempotencyKey, PromptRequest, name_sender};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    DeleteSessionRequest, NewSessionRequest, NewSessionResponse, NewWorktree, SessionNewMeta,
};
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionConfigId, SessionConfigKind, SessionConfigOption,
    SessionConfigOptionCategory, SessionConfigOptionValue, SessionConfigSelectOption,
    SessionConfigSelectOptions, SessionOptionsRequest, SessionOptionsResponse,
    SetSessionConfigOptionRequest, SetSessionConfigOptionResponse,
};

use super::caller::{self, Env};
use super::{answered, call, write};
use crate::document;
use crate::exit::{ExitKind, Failure, classify};
use crate::print::await_response;

/// What `uniji session start` asks for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StartRequest {
    /// The adapter, by the id the daemon declares; `None` is its default.
    pub agent: Option<String>,
    /// Where the session runs, or the repository a worktree is cut from.
    pub cwd: PathBuf,
    /// Set as a person sets it, so a title the session generates later leaves it.
    pub title: Option<String>,
    /// Runs the session in a new worktree of the repository holding `cwd`.
    pub worktree: bool,
    /// Asks for an unattended session.
    pub unattended: bool,
    /// A value or a name the agent's `model` option offers.
    pub model: Option<String>,
    /// A value or a name the agent's `thought_level` option offers.
    pub effort: Option<String>,
    /// A value or a name the agent's `mode` option offers.
    pub mode: Option<String>,
    /// Handed over once accepted, without waiting for its turn to end.
    pub prompt: Option<String>,
}

/// Starts the session and prints its id, or with `json` `{"sessionId", "cwd"}`.
/// Starts the daemon when none runs, as `uniji run` does. Run inside a session
/// the daemon lists, that session is the new one's parent and its first prompt's sender.
///
/// # Errors
///
/// When no daemon answers, the agent is unavailable, an option names nothing
/// the agent offers, or the server refuses a step.
pub async fn start(
    instance: &uniji_config::Instance,
    wanted: &Wanted,
    request: StartRequest,
    env: Env<'_>,
    json: bool,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    let mut connection = connect(instance, wanted).await?;
    let rows = super::rows(&mut connection).await?;
    let parent = caller::calling_if_any(&rows, env).map(|row| row.id.clone());
    let previewed = starting_values(
        request.asked(),
        &mut Previewing {
            connection: &mut connection,
            request: &request,
        },
    )
    .await?;
    let chosen = previewed.as_deref().unwrap_or_default();
    let new = new_session(&request, chosen, parent.as_deref());
    let created: NewSessionResponse = serde_json::from_value(
        call(&mut connection, "start", ClientRequest::NewSession(new)).await?,
    )
    .context("reading the new session")?;
    let session_id = created.session_id.to_string();

    let settled = match previewed {
        Some(chosen) => match chosen
            .iter()
            .find(|chosen| !chosen.taken_in(&created.config_options))
        {
            Some(refused) => Err(Failure::error(
                ExitKind::Failed,
                format!(
                    "--{}: the agent did not take {}",
                    refused.flag, refused.value
                ),
            )),
            None => Ok(()),
        },
        None => {
            settle_on_session(
                &mut connection,
                &session_id,
                created.config_options,
                &request,
            )
            .await
        }
    };
    let settled = match (settled, request.prompt.clone()) {
        (Ok(()), Some(prompt)) => match first_prompt(&session_id, prompt) {
            Ok(mut prompt) => {
                if let Some(parent) = parent {
                    name_sender(&mut prompt.meta, parent);
                }
                send_first(&mut connection, instance, wanted, prompt).await
            }
            Err(error) => Err(error),
        },
        (settled, _) => settled,
    };
    if let Err(error) = settled {
        let discarded = discard(&mut connection, &session_id, request.worktree).await;
        return Err(after_discard(error, &session_id, discarded));
    }

    let row = super::row(&mut connection, &session_id).await?;
    let text = if json {
        document::render(&document::Started {
            session_id,
            cwd: row.cwd,
        })?
    } else {
        format!("{session_id}\n")
    };
    write(out, &text).await
}

/// The instance's daemon, started when none runs; a running one declares its own agents.
async fn connect(instance: &uniji_config::Instance, wanted: &Wanted) -> Result<Connection> {
    LocalDaemon::reach(instance, wanted)
        .await
        .map(|(_, connection)| connection)
        .map_err(|error| classify(ExitKind::NoDaemon, error))
}

/// Deletes the session a failed start made, and the worktree it cut, saying what became of them.
async fn discard(connection: &mut Connection, session_id: &str, worktree: bool) -> Result<String> {
    let made = if worktree {
        super::row(connection, session_id)
            .await
            .map(|row| row.cwd)
            .map_err(|error| format!("{error:#}"))
    } else {
        Ok(None)
    };
    let delete = DeleteSessionRequest::new(session_id.to_string());
    call(connection, "start", ClientRequest::Delete(delete)).await?;
    let deleted = format!("session {session_id} was deleted");
    Ok(match made {
        Ok(Some(tree)) => match uniji_daemon::worktree::remove_unused(&tree).await {
            Ok(()) => format!("{deleted} with its worktree"),
            Err(left) => format!("{deleted}; its worktree was left: {left}"),
        },
        Ok(None) => deleted,
        Err(unread) => format!("{deleted}; its worktree, unread, may be left: {unread}"),
    })
}

/// The start's own failure, with what became of the session after it.
fn after_discard(
    error: anyhow::Error,
    session_id: &str,
    discarded: Result<String>,
) -> anyhow::Error {
    match discarded {
        Ok(note) => error.context(note),
        Err(cleanup) => error.context(format!(
            "session {session_id} was left: deleting it failed: {cleanup:#}"
        )),
    }
}

/// The `session/new` a start sends: scripted, under `parent` when it runs inside a session.
fn new_session(
    request: &StartRequest,
    chosen: &[Chosen],
    parent: Option<&str>,
) -> NewSessionRequest {
    let mut new = uniji_protocol::daemon::titled(
        uniji_protocol::daemon::scripted(
            NewSessionRequest {
                cwd: Some(request.cwd.clone()),
                config_options: initial(chosen),
                ..NewSessionRequest::default()
            }
            .with_adapter(request.agent.clone()),
        ),
        request.title.clone(),
    );
    if request.worktree {
        new = new.with_worktree(NewWorktree {});
    }
    if request.unattended {
        new = new.with_unattended(true);
    }
    if let Some(parent) = parent {
        meta::update(
            &mut new.meta,
            key::SESSION_NEW,
            |held: &mut SessionNewMeta| {
                held.parent = Some(parent.to_string());
            },
        );
    }
    new
}

/// A session's first prompt, under a key minted for it, so that sending it
/// again is the same submission.
///
/// # Errors
///
/// When the system has no random source.
pub fn first_prompt(session_id: &str, text: String) -> Result<PromptRequest> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|error| anyhow::anyhow!("no random source: {error}"))?;
    let key = format!("{:032x}", u128::from_le_bytes(bytes));
    let key = IdempotencyKey::new(key).context("minting the prompt's key")?;
    Ok(
        PromptRequest::new(session_id.to_string(), vec![ContentBlock::from(text)])
            .idempotency_key(key),
    )
}

/// Sends the first prompt, and once more on a new connection when the answer
/// is lost with the connection. A refusal is never resent.
/// <https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#retrying-a-prompt>
async fn send_first(
    connection: &mut Connection,
    instance: &uniji_config::Instance,
    wanted: &Wanted,
    prompt: PromptRequest,
) -> Result<()> {
    let attempt = async {
        let (id, _) = connection
            .writer
            .send(ClientRequest::Prompt(prompt.clone()))
            .await?;
        await_response(&mut connection.lines, &id).await
    };
    match attempt.await {
        Ok(payload) => answered(&connection.initialized, "start", payload).map(drop),
        Err(_lost) => {
            *connection = connect(instance, wanted).await?;
            call(connection, "start", ClientRequest::Prompt(prompt))
                .await
                .map(drop)
        }
    }
}

impl StartRequest {
    fn asked(&self) -> Asked<'_> {
        Asked {
            model: self.model.as_deref(),
            effort: self.effort.as_deref(),
            mode: self.mode.as_deref(),
        }
    }
}

/// The starting values a start asks for, each by a value or a name the agent offers.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Asked<'a> {
    pub(crate) model: Option<&'a str>,
    pub(crate) effort: Option<&'a str>,
    pub(crate) mode: Option<&'a str>,
}

impl<'a> Asked<'a> {
    pub(crate) fn is_empty(&self) -> bool {
        self.wanted().next().is_none()
    }

    fn wanted(self) -> impl Iterator<Item = (SessionConfigOptionCategory, &'static str, &'a str)> {
        [
            (SessionConfigOptionCategory::Model, "model", self.model),
            (
                SessionConfigOptionCategory::ThoughtLevel,
                "effort",
                self.effort,
            ),
            (SessionConfigOptionCategory::Mode, "mode", self.mode),
        ]
        .into_iter()
        .filter_map(|(category, flag, wanted)| Some((category, flag, wanted?)))
    }
}

/// A value `--model`, `--effort` or `--mode` resolved against the agent's preview.
pub(crate) struct Chosen {
    flag: &'static str,
    config_id: SessionConfigId,
    value: String,
}

impl Chosen {
    fn taken_in(&self, options: &[SessionConfigOption]) -> bool {
        options.iter().any(|option| {
            option.config_id == self.config_id
                && matches!(&option.kind, SessionConfigKind::Select(select)
                    if *select.current_value.0 == *self.value)
        })
    }
}

pub(crate) fn initial(chosen: &[Chosen]) -> Vec<InitialSessionConfigOption> {
    chosen
        .iter()
        .map(|chosen| {
            InitialSessionConfigOption::new(
                chosen.config_id.clone(),
                SessionConfigOptionValue::id(chosen.value.clone()),
            )
        })
        .collect()
}

/// Resolves `--model`, then `--effort` and `--mode` against the preview at the
/// values already chosen, since a model can change the levels, before any session
/// exists. `None` when the preview offers nothing: an empty one promises nothing
/// about the session.
pub(crate) async fn starting_values(
    asked: Asked<'_>,
    preview: &mut impl Preview,
) -> Result<Option<Vec<Chosen>>> {
    let mut chosen = Vec::new();
    for (category, flag, wanted) in asked.wanted() {
        let options = preview.options(initial(&chosen)).await?;
        if options.is_empty() {
            return Ok(None);
        }
        match choose(&options, &category, flag, wanted) {
            Ok(choice) => chosen.push(choice),
            // A preview answered from a record can list the levels of another model.
            Err(_) if !chosen.is_empty() => return Ok(None),
            Err(refusal) => return Err(refusal),
        }
    }
    Ok(Some(chosen))
}

/// The agent's options before any session exists, at the starting values given.
pub(crate) trait Preview {
    fn options(
        &mut self,
        starting: Vec<InitialSessionConfigOption>,
    ) -> impl Future<Output = Result<Vec<SessionConfigOption>>> + Send;
}

struct Previewing<'a> {
    connection: &'a mut Connection,
    request: &'a StartRequest,
}

impl Preview for Previewing<'_> {
    async fn options(
        &mut self,
        starting: Vec<InitialSessionConfigOption>,
    ) -> Result<Vec<SessionConfigOption>> {
        let preview = SessionOptionsRequest {
            cwd: Some(self.request.cwd.clone()),
            ..SessionOptionsRequest::default()
        }
        .with_adapter(self.request.agent.clone())
        .with_starting_values(starting);
        let previewed: SessionOptionsResponse = serde_json::from_value(
            call(
                self.connection,
                "start",
                ClientRequest::SessionOptions(preview),
            )
            .await?,
        )
        .context("reading the agent's options")?;
        Ok(previewed.config_options)
    }
}

/// With no preview to check against, sets each value on the created session
/// before any prompt, so the turn runs on what was asked for.
async fn settle_on_session(
    connection: &mut Connection,
    session_id: &str,
    mut options: Vec<SessionConfigOption>,
    request: &StartRequest,
) -> Result<()> {
    for (category, flag, wanted) in request.asked().wanted() {
        let chosen = choose(&options, &category, flag, wanted)?;
        let set = SetSessionConfigOptionRequest::new(
            session_id.to_string(),
            chosen.config_id,
            SessionConfigOptionValue::id(chosen.value),
        );
        let set = call(connection, "start", ClientRequest::SetConfigOption(set)).await?;
        options = serde_json::from_value::<SetSessionConfigOptionResponse>(set)
            .context("reading the session's options")?
            .config_options;
    }
    Ok(())
}

/// Picks the choice of the option in `category` whose value or name is `wanted`.
fn choose(
    options: &[SessionConfigOption],
    category: &SessionConfigOptionCategory,
    flag: &'static str,
    wanted: &str,
) -> Result<Chosen> {
    let Some((option, choices)) = options.iter().find_map(|option| {
        let SessionConfigKind::Select(select) = &option.kind else {
            return None;
        };
        (option.category.as_ref() == Some(category)).then(|| (option, choices_of(&select.options)))
    }) else {
        return Err(Failure::error(
            ExitKind::Usage,
            format!("--{flag}: the agent offers no {flag} option"),
        ));
    };
    let all = || choices.iter().flat_map(|group| &group.choices);
    let Some(choice) = all()
        .find(|choice| choice.value == wanted)
        .or_else(|| all().find(|choice| choice.name.eq_ignore_ascii_case(wanted)))
    else {
        return Err(Failure::error(
            ExitKind::Usage,
            format!(
                "--{flag}: the agent offers no {wanted}, only {}",
                offered(&choices)
            ),
        ));
    };
    Ok(Chosen {
        flag,
        config_id: option.config_id.clone(),
        value: choice.value.clone(),
    })
}

struct Choice {
    value: String,
    name: String,
}

/// The choices under a group's name; `None` for an ungrouped list.
struct Group {
    name: Option<String>,
    choices: Vec<Choice>,
}

fn choices_of(options: &SessionConfigSelectOptions) -> Vec<Group> {
    let choices = |list: &[SessionConfigSelectOption]| {
        list.iter()
            .map(|choice| Choice {
                value: choice.value.0.to_string(),
                name: choice.name.clone(),
            })
            .collect()
    };
    match options {
        SessionConfigSelectOptions::Ungrouped(list) => vec![Group {
            name: None,
            choices: choices(list),
        }],
        SessionConfigSelectOptions::Grouped(groups) => groups
            .iter()
            .map(|group| Group {
                name: Some(group.name.clone()),
                choices: choices(&group.options),
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn offered(groups: &[Group]) -> String {
    groups
        .iter()
        .filter(|group| !group.choices.is_empty())
        .map(|group| {
            let choices: Vec<String> = group
                .choices
                .iter()
                .map(|choice| {
                    if choice.name.eq_ignore_ascii_case(&choice.value) {
                        choice.value.clone()
                    } else {
                        format!("{} ({})", choice.value, choice.name)
                    }
                })
                .collect();
            match &group.name {
                Some(name) => format!("{name}: {}", choices.join(", ")),
                None => choices.join(", "),
            }
        })
        .collect::<Vec<_>>()
        .join("; ")
}

#[cfg(test)]
mod tests {
    use uniji_protocol::session_options::SessionConfigSelectGroup;

    use super::*;

    #[test]
    fn a_failed_cleanup_keeps_the_start_failure_and_its_kind() {
        let failure = Failure::error(ExitKind::Refused, "the model is not offered");
        let error = after_discard(failure, "s1", Err(anyhow::anyhow!("the daemon went away")));
        let printed = format!("{error:#}");
        assert!(printed.contains("the model is not offered"), "{printed}");
        assert!(printed.contains("the daemon went away"), "{printed}");
        assert!(printed.contains("session s1 was left"), "{printed}");
        assert_eq!(crate::exit::exit_kind(&error), ExitKind::Refused);
    }

    fn models() -> Vec<SessionConfigOption> {
        let group = |id: &str, name: &str, choices: &[(&str, &str)]| {
            SessionConfigSelectGroup::new(
                id.to_string(),
                name.to_string(),
                choices
                    .iter()
                    .map(|(value, name)| SessionConfigSelectOption::new(*value, *name))
                    .collect(),
            )
        };
        vec![
            SessionConfigOption::select(
                "model",
                "Model",
                "opus",
                SessionConfigSelectOptions::Grouped(vec![
                    group(
                        "current",
                        "Current",
                        &[("fable", "Fable 5.2"), ("opus", "Opus 5.5")],
                    ),
                    group("older", "Older", &[("claude-fable-5-1", "Fable 5.1")]),
                ]),
            )
            .category(SessionConfigOptionCategory::Model),
        ]
    }

    fn model(wanted: &str) -> Result<String> {
        choose(
            &models(),
            &SessionConfigOptionCategory::Model,
            "model",
            wanted,
        )
        .map(|chosen| chosen.value)
    }

    #[test]
    fn a_choice_is_taken_by_its_value_or_by_the_name_a_person_reads() {
        assert_eq!(model("fable").expect("by value"), "fable");
        assert_eq!(model("Fable 5.2").expect("by name"), "fable");
    }

    #[test]
    fn a_value_wins_over_an_earlier_choice_carrying_it_as_a_name() {
        let options = vec![
            SessionConfigOption::select(
                "mode",
                "Mode",
                "fast",
                SessionConfigSelectOptions::Ungrouped(vec![
                    SessionConfigSelectOption::new("fast", "Balanced"),
                    SessionConfigSelectOption::new("balanced", "Careful"),
                ]),
            )
            .category(SessionConfigOptionCategory::Mode),
        ];
        let chosen = choose(
            &options,
            &SessionConfigOptionCategory::Mode,
            "mode",
            "balanced",
        )
        .expect("offered");
        assert_eq!(chosen.value, "balanced");
    }

    #[test]
    fn a_refusal_names_each_choice_under_its_group() {
        let refusal = model("claude-fable-5-2").expect_err("not offered");
        assert_eq!(
            format!("{refusal:#}"),
            "--model: the agent offers no claude-fable-5-2, only Current: fable (Fable 5.2), \
             opus (Opus 5.5); Older: claude-fable-5-1 (Fable 5.1)"
        );
    }

    #[test]
    fn an_ungrouped_refusal_drops_a_name_that_only_repeats_the_value() {
        let options = vec![
            SessionConfigOption::select(
                "effort",
                "Effort",
                "high",
                SessionConfigSelectOptions::Ungrouped(vec![
                    SessionConfigSelectOption::new("high", "High"),
                    SessionConfigSelectOption::new("xhigh", "Extra high"),
                ]),
            )
            .category(SessionConfigOptionCategory::ThoughtLevel),
        ];
        let refusal = choose(
            &options,
            &SessionConfigOptionCategory::ThoughtLevel,
            "effort",
            "max",
        )
        .map(|chosen| chosen.value)
        .expect_err("not offered");
        assert_eq!(
            format!("{refusal:#}"),
            "--effort: the agent offers no max, only high, xhigh (Extra high)"
        );
    }
}
