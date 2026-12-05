//! `uniji session start`: a session a program asks for, its first prompt
//! handed over without waiting for the turn.

use std::path::PathBuf;

use anyhow::{Context, Result};
use tokio::io::AsyncWrite;

use uniji_client::daemon::{Connection, Wanted};
use uniji_protocol::initialize::{AgentCapabilitiesExt as _, SessionCapabilitiesExt as _};
use uniji_protocol::prompt::{ContentBlock, PromptRequest};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    DeleteSessionRequest, NewSessionRequest, NewSessionResponse, NewWorktree,
};
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionConfigId, SessionConfigKind, SessionConfigOption,
    SessionConfigOptionCategory, SessionConfigOptionValue, SessionConfigSelectOptions,
    SessionOptionsRequest, SessionOptionsResponse, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse,
};

use super::{call, write};
use crate::document;
use crate::exit::{ExitKind, Failure};
use crate::print::connect;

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
/// Starts the daemon when none runs, as `uniji run` does.
///
/// # Errors
///
/// When no daemon answers, the agent is unavailable, an option names nothing
/// the agent offers, or the server refuses a step.
pub async fn start(
    instance: &uniji_config::Instance,
    wanted: &Wanted,
    request: StartRequest,
    json: bool,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    let mut connection = connect(instance, wanted).await?;
    let previewed = starting_values(
        request.asked(),
        &mut Previewing {
            connection: &mut connection,
            request: &request,
        },
    )
    .await?;
    let chosen = previewed.as_deref().unwrap_or_default();
    let mut new = uniji_daemon::wire::titled(
        uniji_daemon::wire::scripted(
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
    let mut prompt = request
        .prompt
        .clone()
        .map(|prompt| vec![ContentBlock::from(prompt)]);
    let first_prompt = connection
        .initialized
        .capabilities
        .session_capabilities()
        .first_prompt();
    if previewed.is_some()
        && first_prompt
        && let Some(prompt) = prompt.take()
    {
        new = new.with_prompt(prompt);
    }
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
    let settled = match (settled, prompt) {
        (Ok(()), Some(prompt)) => {
            let prompt = PromptRequest::new(session_id.clone(), prompt);
            call(&mut connection, "start", ClientRequest::Prompt(prompt))
                .await
                .map(drop)
        }
        (settled, _) => settled,
    };
    if let Err(error) = settled {
        let delete = DeleteSessionRequest::new(session_id.clone());
        call(&mut connection, "start", ClientRequest::Delete(delete)).await?;
        return Err(error.context(format!("session {session_id} was deleted")));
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
    let Some((value, _)) = choices
        .iter()
        .find(|(value, name)| value == wanted || name.eq_ignore_ascii_case(wanted))
    else {
        let offered: Vec<&str> = choices.iter().map(|(value, _)| value.as_str()).collect();
        return Err(Failure::error(
            ExitKind::Usage,
            format!(
                "--{flag}: the agent offers no {wanted}, only {}",
                offered.join(", ")
            ),
        ));
    };
    Ok(Chosen {
        flag,
        config_id: option.config_id.clone(),
        value: value.clone(),
    })
}

/// Each choice as `(value, name)`.
fn choices_of(options: &SessionConfigSelectOptions) -> Vec<(String, String)> {
    let choices: Vec<_> = match options {
        SessionConfigSelectOptions::Ungrouped(choices) => choices.iter().collect(),
        SessionConfigSelectOptions::Grouped(groups) => {
            groups.iter().flat_map(|group| &group.options).collect()
        }
        _ => Vec::new(),
    };
    choices
        .into_iter()
        .map(|choice| (choice.value.0.to_string(), choice.name.clone()))
        .collect()
}
