//! Paseo's agent snapshot, read as Uniji's session row, config and permissions.

use std::borrow::Cow;
use std::path::{Path, PathBuf};
use uniji_protocol::IndexMap;

use serde_json::{Map, Value, json};
use uniji_protocol::directory::{DirectoryEntry, DirectoryListing};
use uniji_protocol::elicitation::{
    CreateElicitationResponse, ElicitationAcceptAction, ElicitationAction, ElicitationContentValue,
    ElicitationPropertySchema, ElicitationSchema, EnumOption, MultiSelectItems,
    MultiSelectPropertySchema, StringPropertySchema, free_text_for, mark_free_text_for, mark_order,
};
use uniji_protocol::entry::v2;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::initialize::AdvertisedAgent;
use uniji_protocol::permission::PermissionRequestedNotification;
use uniji_protocol::prompt::{
    ContentBlock, PromptCapabilities, PromptImageCapabilities, upload_id,
};
use uniji_protocol::session::{
    Checkout, ForkCapability, ForkHistory, SessionInfo, SessionInfoMeta, SessionState,
    SessionUsage, Tracking, WorktreeKind,
};
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionConfigOption, SessionConfigOptionCategory,
    SessionConfigOptionValue, SessionConfigSelectOption, SessionConfigSelectOptions,
    marked_default,
};
use uniji_server::diff::{text_diff, unified_diff};
use uniji_server::levels::name_levels;
use uniji_server::models::{family_and_version, tiered};
use uniji_server::recommended::mark_recommended;
use uniji_server::state::{bound_status, needs_user};
use uniji_server::upload::check_image_type;

use crate::fold::{absolute, millis};
use crate::upstream::Features;
use crate::wire::{
    AgentCommand, AgentFeature, AgentMode, AgentProfile, AgentSnapshot, CheckoutStatus,
    ExplorerDirectory, ModelDefinition, PermissionRequest, ProfileLaunch, Project, ProviderEntry,
    SelectOption, TimelineEntry, TimelineItem,
};

pub(crate) const MODE: &str = "mode";
pub(crate) const MODEL: &str = "model";
pub(crate) const THINKING: &str = "thinking";
const FEATURE_PREFIX: &str = "feature:";

/// Paseo loads an archived agent to serve its history (`purpose: "history"`)
/// and reports it loaded, but a closed session stays `asleep`.
pub(crate) fn status(agent: &AgentSnapshot) -> SessionState {
    match agent.status.as_str() {
        _ if agent.archived_at.is_some() => SessionState::Asleep,
        "error" => SessionState::Lost,
        _ if agent.provider_unavailable == Some(true) => SessionState::Lost,
        "closed" => SessionState::Asleep,
        "idle" => bound_status(asks(agent), turn_running(agent)),
        _ if turn_running(agent) => bound_status(asks(agent), true),
        unknown => SessionState::Other(format!("_{unknown}")),
    }
}

fn turn_running(agent: &AgentSnapshot) -> bool {
    matches!(agent.status.as_str(), "running" | "initializing") || agent.active_turn.is_some()
}

fn asks(agent: &AgentSnapshot) -> bool {
    !agent.pending_permissions.is_empty()
}

/// Paseo raises no new attention over a set one, so an unread `error` would
/// hide every later `finished`; `clear_agent_attention` clears either.
pub(crate) fn unread_since(agent: &AgentSnapshot) -> Option<u64> {
    if agent.requires_attention != Some(true)
        || !matches!(
            agent.attention_reason.as_deref(),
            Some("finished" | "error")
        )
    {
        return None;
    }
    let stamp = agent
        .attention_timestamp
        .as_deref()?
        .parse::<jiff::Timestamp>()
        .ok()?;
    u64::try_from(stamp.as_millisecond()).ok()
}

/// `(contextUsed, contextSize)` off `lastUsage`.
pub(crate) fn context_reading(agent: &AgentSnapshot) -> Option<(u64, u64)> {
    let usage = agent.last_usage.as_ref()?;
    let tokens = |key: &str| usage.get(key).and_then(Value::as_u64);
    let size = tokens("contextWindowMaxTokens").filter(|size| *size > 0)?;
    Some((tokens("contextWindowUsedTokens")?, size))
}

/// The modes `supportsRewind*` grant, in Paseo's order; `None` when none is.
pub(crate) fn rewind_capability(
    capabilities: &crate::wire::AgentCapabilities,
) -> Option<uniji_protocol::session::RewindCapability> {
    let modes: Vec<uniji_protocol::session::RewindMode> = [
        (
            capabilities.supports_rewind_conversation,
            uniji_protocol::session::RewindMode::Conversation,
        ),
        (
            capabilities.supports_rewind_files,
            uniji_protocol::session::RewindMode::Files,
        ),
        (
            capabilities.supports_rewind_both,
            uniji_protocol::session::RewindMode::Both,
        ),
    ]
    .into_iter()
    .filter_map(|(supported, mode)| supported.then_some(mode))
    .collect();
    (!modes.is_empty()).then_some(uniji_protocol::session::RewindCapability {
        modes,
        during_turn: uniji_protocol::session::RewindDuringTurn::Stop,
    })
}

pub(crate) fn fork_capability(features: Features) -> Option<ForkCapability> {
    features.fork_context.then(|| ForkCapability {
        history: vec![ForkHistory::Context],
    })
}

/// The `agent.fork_context.request` members cutting the history at the row
/// before prompt `message_id`; `None` when no row precedes it. Paseo matches
/// a message id only against an `assistant_message` (`activity-curator.ts`
/// `selectForkContextRows`). An id the fold minted names no row, so the
/// prompt is then found by `ordinal`, its place among the fold's prompts.
pub(crate) fn fork_boundary(
    entries: &[TimelineEntry],
    epoch: Option<&str>,
    session_id: &str,
    message_id: &str,
    ordinal: Option<usize>,
    cursor: bool,
) -> Result<Option<Value>, RpcError> {
    let prompt = entries
        .iter()
        .position(|entry| match &entry.item {
            TimelineItem::UserMessage {
                message_id: named,
                client_message_id,
                ..
            } => named.as_deref().or(client_message_id.as_deref()) == Some(message_id),
            _ => false,
        })
        .or_else(|| {
            let ordinal = ordinal?;
            entries
                .iter()
                .enumerate()
                .filter(|(_, entry)| crate::fold::is_prompt(&entry.item))
                .nth(ordinal)
                .map(|(index, _)| index)
        })
        .ok_or_else(|| {
            RpcError::no_fork_point(format!("no prompt {message_id} in the session"), None)
        })?;
    let Some(before) = prompt.checked_sub(1).map(|index| &entries[index]) else {
        return Ok(None);
    };
    if cursor && let Some(epoch) = epoch {
        return Ok(Some(
            json!({ "boundaryCursor": { "epoch": epoch, "seq": before.seq_end } }),
        ));
    }
    entries[..prompt]
        .iter()
        .rev()
        .find_map(|entry| match &entry.item {
            TimelineItem::AssistantMessage {
                message_id: Some(id),
                ..
            } => Some(json!({ "boundaryMessageId": id })),
            _ => None,
        })
        .map(Some)
        .ok_or_else(|| {
            RpcError::fork_unsupported(
                session_id,
                "this Paseo cuts a history only after an agent message",
            )
        })
}

/// What Paseo's app carries over from a source agent into its fork's draft
/// (`packages/app/src/hooks/use-fork-agent.ts` `buildForkDraftSetup`).
pub(crate) fn fork_launch(source: &AgentSnapshot) -> ProfileLaunch {
    let runtime = source.runtime_info.as_ref();
    let feature_values: Map<String, Value> = source
        .features
        .iter()
        .filter_map(|feature| match feature {
            AgentFeature::Toggle { id, value, .. } => Some((id.clone(), Value::Bool(*value))),
            AgentFeature::Select {
                id,
                value: Some(value),
                ..
            } => Some((id.clone(), Value::from(value.as_str()))),
            _ => None,
        })
        .collect();
    ProfileLaunch {
        mode_id: source.current_mode_id.clone(),
        model: source
            .model
            .clone()
            .or_else(|| runtime.and_then(|runtime| runtime.model.clone())),
        thinking_option_id: source
            .thinking_option_id
            .clone()
            .or_else(|| runtime.and_then(|runtime| runtime.thinking_option_id.clone())),
        feature_values: (!feature_values.is_empty()).then_some(feature_values),
    }
}

/// A `cwd` other than the source's leaves its workspace to Paseo.
pub(crate) fn create_fork(
    source: &AgentSnapshot,
    launch: &ProfileLaunch,
    cwd: Option<&Path>,
    prompt: &PaseoPrompt,
    history: Option<Value>,
    message_id: &str,
) -> Value {
    let cwd = cwd.unwrap_or_else(|| Path::new(&source.cwd));
    let mut create = create_agent(&source.provider, cwd, launch);
    if cwd == Path::new(&source.cwd)
        && let Some(workspace) = &source.workspace_id
    {
        create["workspaceId"] = Value::from(workspace.as_str());
    }
    create["initialPrompt"] = Value::from(prompt.text.as_str());
    create["clientMessageId"] = Value::from(message_id);
    if !prompt.images.is_empty() {
        create["images"] = Value::from(prompt.images.clone());
    }
    let attachments: Vec<Value> = history
        .into_iter()
        .chain(prompt.attachments.iter().cloned())
        .collect();
    if !attachments.is_empty() {
        create["attachments"] = Value::from(attachments);
    }
    create
}

pub(crate) fn summary(
    agent: &AgentSnapshot,
    checkout_status: Option<&CheckoutStatus>,
    headline: Option<String>,
    usage: Option<SessionUsage>,
    config: &[SessionConfigOption],
) -> SessionInfo {
    uniji_server::grants::bound_only(SessionInfo {
        id: agent.id.clone(),
        title: agent.title.clone().unwrap_or_default(),
        cwd: Some(PathBuf::from(&agent.cwd)),
        updated_at: Some(uniji_server::rfc3339_from_millis(millis(&agent.updated_at))),
        additional_directories: Vec::new(),
        archived: Some(agent.archived_at.is_some()),
        uniji: SessionInfoMeta {
            adapter: agent.provider.clone(),
            created_at: millis(&agent.created_at),
            state: Some(status(agent)),
            last_error: agent.last_error.clone(),
            headline,
            capabilities: uniji_protocol::session::SessionInfoCapabilities {
                rewind: rewind_capability(&agent.capabilities),
                ..uniji_protocol::session::SessionInfoCapabilities::bound(true)
            },
            prompt_capabilities: Box::new(prompt_capabilities()),
            archived_at: agent.archived_at.as_deref().map(millis),
            usage,
            account: None,
            settings: Some(uniji_protocol::session_options::readings(config)),
            checkout: checkout_status.and_then(checkout).map(Box::new),
            last_prompt_at: agent.last_user_message_at.as_deref().map(millis),
            turn_started_at: agent
                .active_turn
                .as_ref()
                .and_then(|turn| turn.get("startedAt"))
                .and_then(Value::as_str)
                .map(millis),
            agent_session_id: agent
                .persistence
                .as_ref()
                .map(|persistence| persistence.session_id.clone()),
            background: None,
            background_paused: None,
            unread_since: unread_since(agent),
            mark: uniji_protocol::session::SessionMark::Unmarked,
            needs_user: needs_user(None, asks(agent) && !turn_running(agent)),
            unattended: false,
            parent: None,
            subagent: false,
        },
        extensions: serde_json::Map::new(),
    })
}

fn choice(option: &SelectOption) -> SessionConfigSelectOption {
    SessionConfigSelectOption::new(option.id.clone(), option.label.clone())
        .description(option.description.clone())
}

fn select(
    id: &str,
    name: &str,
    category: Option<SessionConfigOptionCategory>,
    current: String,
    options: impl Into<SessionConfigSelectOptions>,
) -> SessionConfigOption {
    SessionConfigOption::select(id, name, current, options).category(category)
}

/// is the newest model of that family, as Claude Code resolves it.
fn resolve_alias<'a>(model: &'a str, catalog: &[&'a ModelDefinition]) -> &'a str {
    if catalog.iter().any(|known| known.id == model) {
        return model;
    }
    catalog
        .iter()
        .filter_map(|known| {
            let (family, version) = family_and_version(&known.id)?;
            let (_, name) = family.split_once('-')?;
            name.eq_ignore_ascii_case(model)
                .then(|| (version, !known.id.contains('['), known.id.as_str()))
        })
        .max()
        .map_or(model, |(_, _, id)| id)
}

/// What an option set is derived from: a running agent, or a draft.
struct Settings<'a> {
    mode: Option<&'a str>,
    modes: &'a [AgentMode],
    model: Option<&'a str>,
    thinking: Option<&'a str>,
    features: &'a [AgentFeature],
}

pub(crate) fn available_commands(commands: &[AgentCommand]) -> Vec<v2::AvailableCommand> {
    commands
        .iter()
        .map(|command| {
            let input = (!command.argument_hint.is_empty()).then(|| {
                v2::AvailableCommandInput::Text(v2::TextCommandInput::new(&command.argument_hint))
            });
            v2::AvailableCommand::Command(
                v2::Command::new(&command.name, &command.description).input(input),
            )
        })
        .collect()
}

/// what Paseo recorded, since Paseo records a set the provider ignored.
pub(crate) fn config_options(
    agent: &AgentSnapshot,
    models: &[ModelDefinition],
) -> Vec<SessionConfigOption> {
    let runtime = agent.runtime_info.as_ref();
    options_for(
        &Settings {
            mode: agent.current_mode_id.as_deref(),
            modes: &agent.available_modes,
            model: runtime
                .and_then(|info| info.model.as_deref())
                .or(agent.model.as_deref()),
            thinking: runtime
                .and_then(|info| info.thinking_option_id.as_deref())
                .or(agent.thinking_option_id.as_deref())
                .or(agent.effective_thinking_option_id.as_deref()),
            features: &agent.features,
        },
        models,
    )
}

/// Whether every thought this agent sends is a progress update rather than
/// reasoning.
pub(crate) fn progress_updates(agent: &AgentSnapshot) -> bool {
    let runtime = agent.runtime_info.as_ref();
    reads_progress_updates(
        &agent.provider,
        runtime
            .and_then(|info| info.model.as_deref())
            .or(agent.model.as_deref()),
        runtime
            .and_then(|info| info.thinking_option_id.as_deref())
            .or(agent.thinking_option_id.as_deref()),
    )
}

/// Paseo asks Claude for `display: "summarized"` under any other option, which
/// returns reasoning and progress updates alike.
pub(crate) fn reads_progress_updates(
    provider: &str,
    model: Option<&str>,
    thinking_option: Option<&str>,
) -> bool {
    let writes_updates = model
        .map(|model| model.trim_end_matches("[1m]"))
        .is_some_and(|model| {
            matches!(
                model,
                "claude-opus-5-5" | "claude-sonnet-5-5" | "claude-fable-5" | "claude-fable-5-1"
            )
        });
    provider == "claude"
        && writes_updates
        && matches!(thinking_option, None | Some("default" | "off"))
}

/// What Paseo offers a provider before an agent exists.
#[derive(Debug, Clone, Default)]
pub(crate) struct Catalog {
    pub models: Vec<ModelDefinition>,
    pub modes: Vec<AgentMode>,
    pub default_mode: Option<String>,
    pub features: Vec<AgentFeature>,
}

impl Catalog {
    fn selectable(&self) -> impl Iterator<Item = &ModelDefinition> {
        self.models
            .iter()
            .filter(|model| model.is_selectable != Some(false))
    }

    fn model(&self, launch: &ProfileLaunch) -> Option<&ModelDefinition> {
        match launch.model.as_deref() {
            Some(id) => self.selectable().find(|model| model.id == id),
            None => self
                .selectable()
                .find(|model| model.is_default == Some(true))
                .or_else(|| self.selectable().next()),
        }
    }
}

/// `launch`, with each value the preview would list applied in order;
/// features last, as Paseo's own `agent.config.apply` orders them.
#[must_use]
pub(crate) fn launch_with(
    mut launch: ProfileLaunch,
    values: &[InitialSessionConfigOption],
    catalog: &Catalog,
) -> ProfileLaunch {
    for value in values {
        let id = value.value.as_id().map(|id| id.0.to_string());
        match &*value.config_id.0 {
            MODE => {
                if let Some(id) = id.filter(|id| catalog.modes.iter().any(|m| &m.id == id)) {
                    launch.mode_id = Some(id);
                }
            }
            MODEL => {
                if let Some(id) = id.filter(|id| catalog.selectable().any(|m| &m.id == id)) {
                    launch.model = Some(id);
                    let listed = catalog.model(&launch).is_some_and(|model| {
                        model
                            .thinking_options
                            .iter()
                            .any(|option| Some(&option.id) == launch.thinking_option_id.as_ref())
                    });
                    if !listed {
                        launch.thinking_option_id = None;
                    }
                }
            }
            THINKING => {
                let listed = |id: &String| {
                    catalog.model(&launch).is_some_and(|model| {
                        model.thinking_options.iter().any(|option| &option.id == id)
                    })
                };
                if let Some(id) = id.filter(listed) {
                    launch.thinking_option_id = Some(id);
                }
            }
            _ => {}
        }
    }
    for value in values {
        let Some(feature) = value.config_id.0.strip_prefix(FEATURE_PREFIX) else {
            continue;
        };
        let taken = catalog
            .features
            .iter()
            .find_map(|listed| match (listed, &value.value) {
                (AgentFeature::Toggle { id, .. }, SessionConfigOptionValue::Boolean { value })
                    if id == feature =>
                {
                    Some(json!(value))
                }
                (
                    AgentFeature::Select { id, options, .. },
                    SessionConfigOptionValue::Id { value },
                ) if id == feature && options.iter().any(|option| *option.id == *value.0) => {
                    Some(json!(value))
                }
                _ => None,
            });
        if let Some(taken) = taken {
            launch
                .feature_values
                .get_or_insert_with(Map::new)
                .insert(feature.to_string(), taken);
        }
    }
    launch
}

/// The set an agent created with `launch` would start with.
#[must_use]
pub(crate) fn preview(launch: &ProfileLaunch, catalog: &Catalog) -> Vec<SessionConfigOption> {
    let model = catalog.model(launch);
    let features: Vec<AgentFeature> = catalog
        .features
        .iter()
        .map(|feature| {
            let chosen = |id: &str| {
                launch
                    .feature_values
                    .as_ref()
                    .and_then(|values| values.get(id))
            };
            match feature {
                AgentFeature::Toggle {
                    id,
                    label,
                    description,
                    value,
                } => AgentFeature::Toggle {
                    id: id.clone(),
                    label: label.clone(),
                    description: description.clone(),
                    value: chosen(id).and_then(Value::as_bool).unwrap_or(*value),
                },
                AgentFeature::Select {
                    id,
                    label,
                    value,
                    options,
                } => AgentFeature::Select {
                    id: id.clone(),
                    label: label.clone(),
                    value: chosen(id)
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .or_else(|| value.clone()),
                    options: options.clone(),
                },
                AgentFeature::Unknown => AgentFeature::Unknown,
            }
        })
        .collect();
    options_for(
        &Settings {
            mode: launch
                .mode_id
                .as_deref()
                .or(catalog.default_mode.as_deref())
                .or_else(|| catalog.modes.first().map(|mode| mode.id.as_str())),
            modes: &catalog.modes,
            model: model
                .map(|model| model.id.as_str())
                .or(launch.model.as_deref()),
            thinking: launch.thinking_option_id.as_deref(),
            features: &features,
        },
        &catalog.models,
    )
}

fn options_for(settings: &Settings, models: &[ModelDefinition]) -> Vec<SessionConfigOption> {
    let mut out = Vec::new();
    if let Some(mode) = settings.mode {
        let options: Vec<_> = settings
            .modes
            .iter()
            .map(|mode| {
                SessionConfigSelectOption::new(mode.id.clone(), mode.label.clone())
                    .description(mode.description.clone())
            })
            .collect();
        out.push(select(
            MODE,
            "Mode",
            Some(SessionConfigOptionCategory::Mode),
            mode.to_string(),
            options,
        ));
    }
    let selectable: Vec<&ModelDefinition> = models
        .iter()
        .filter(|model| model.is_selectable != Some(false))
        .collect();
    let current_model = settings
        .model
        .map(|model| resolve_alias(model, &selectable))
        .unwrap_or_default()
        .to_string();
    let mut model_choices: Vec<SessionConfigSelectOption> =
        selectable.iter().map(|model| model_row(model)).collect();
    if !current_model.is_empty() && !model_choices.iter().any(|c| *c.value.0 == *current_model) {
        model_choices.insert(
            0,
            SessionConfigSelectOption::new(current_model.clone(), current_model.clone()),
        );
    }
    if !model_choices.is_empty() {
        out.push(select(
            MODEL,
            "Model",
            Some(SessionConfigOptionCategory::Model),
            current_model.clone(),
            tiered(model_choices),
        ));
    }
    if let Some(model) = selectable.iter().find(|model| model.id == current_model)
        && !model.thinking_options.is_empty()
    {
        let thinking = settings
            .thinking
            .map(str::to_string)
            .or_else(|| model.default_thinking_option_id.clone());
        out.push(select(
            THINKING,
            "Thinking",
            Some(SessionConfigOptionCategory::ThoughtLevel),
            thinking.unwrap_or_default(),
            thinking_choices(model),
        ));
        mark_recommended(&mut out, &model.id);
        name_levels(&mut out);
    }
    for feature in settings.features {
        match feature {
            AgentFeature::Toggle {
                id,
                label,
                description,
                value,
            } => out.push(
                SessionConfigOption::boolean(
                    format!("{FEATURE_PREFIX}{id}"),
                    label.clone(),
                    *value,
                )
                .description(description.clone()),
            ),
            AgentFeature::Select {
                id,
                label,
                value,
                options,
                ..
            } => out.push(select(
                &format!("{FEATURE_PREFIX}{id}"),
                label,
                None,
                value.clone().unwrap_or_default(),
                options.iter().map(choice).collect::<Vec<_>>(),
            )),
            AgentFeature::Unknown => {}
        }
    }
    uniji_server::model_config::present(&out)
}

fn model_row(model: &ModelDefinition) -> SessionConfigSelectOption {
    let mut choice = SessionConfigSelectOption::new(model.id.clone(), model.label.clone())
        .description(model.description.clone());
    if let Some(word) = default_level_name(model) {
        uniji_protocol::meta::update(
            &mut choice.meta,
            uniji_protocol::meta::key::CHOICE,
            |held: &mut uniji_protocol::session_options::ChoiceMeta| {
                held.effort = Some(word);
            },
        );
    }
    choice
}

/// Paseo names each model's default level, so every row carries its own rather than the
/// vendor's.
fn default_level_name(model: &ModelDefinition) -> Option<String> {
    let id = model.default_thinking_option_id.as_ref()?;
    model
        .thinking_options
        .iter()
        .find(|option| &option.id == id)
        .map(|option| option.label.clone())
}

fn thinking_choices(model: &ModelDefinition) -> Vec<SessionConfigSelectOption> {
    model
        .thinking_options
        .iter()
        .map(|option| {
            let level = choice(option);
            if model.default_thinking_option_id.as_ref() == Some(&option.id) {
                marked_default(level)
            } else {
                level
            }
        })
        .collect()
}

/// Every set goes to Paseo, which judges it: an id this translator did not
/// derive can only be a feature.
pub(crate) fn config_request(
    config_id: &str,
    value: &SessionConfigOptionValue,
) -> (&'static str, Value) {
    let value = match value {
        SessionConfigOptionValue::Id { value } => json!(value),
        SessionConfigOptionValue::Boolean { value } => json!(value),
        SessionConfigOptionValue::Other(other) => other.value.clone(),
        _ => Value::Null,
    };
    match config_id {
        MODE => ("set_agent_mode_request", json!({ "modeId": value })),
        MODEL => ("set_agent_model_request", json!({ "modelId": value })),
        THINKING => (
            "set_agent_thinking_request",
            json!({ "thinkingOptionId": value }),
        ),
        other => (
            "set_agent_feature_request",
            json!({
                "featureId": other.strip_prefix(FEATURE_PREFIX).unwrap_or(other),
                "value": value,
            }),
        ),
    }
}

const COMMAND_PREFIX: &str = "paseo:";

/// Paseo's `ProviderStatus` (`packages/protocol/src/agent-types.ts`). Paseo
/// sends no remedy, so the translator writes one per status it knows.
fn availability(entry: &ProviderEntry) -> (bool, Option<String>) {
    let provider = &entry.provider;
    match entry.status.as_str() {
        "ready" | "loading" => (true, None),
        "unavailable" => (false, Some(format!("Install {provider} on the Paseo host"))),
        "error" => (
            false,
            Some(format!(
                "Paseo could not load {provider}; check it in Paseo's settings"
            )),
        ),
        _ => (false, None),
    }
}

pub(crate) fn adapters(entries: &[ProviderEntry]) -> Vec<AdvertisedAgent> {
    entries
        .iter()
        .filter(|entry| entry.enabled)
        .map(|entry| {
            let command = format!("{COMMAND_PREFIX}{}", entry.provider);
            let adapter = match availability(entry) {
                (true, _) => AdvertisedAgent::new(entry.provider.clone(), command),
                (false, remedy) => {
                    AdvertisedAgent::unavailable(entry.provider.clone(), command, remedy)
                }
            };
            AdvertisedAgent {
                label: entry.label.clone(),
                ..adapter
            }
        })
        .collect()
}

pub(crate) fn provider_for(
    requested: Option<&str>,
    adapters: &[AdvertisedAgent],
) -> Result<String, RpcError> {
    let runnable = || adapters.iter().filter(|adapter| adapter.available);
    match requested {
        Some(name) => match adapters.iter().find(|adapter| adapter.name == name) {
            Some(adapter) if adapter.available => Ok(name.to_string()),
            Some(adapter) => Err(RpcError::cannot_run(
                name,
                match &adapter.remedy {
                    Some(remedy) => format!("agent {name} cannot run: {remedy}"),
                    None => format!("agent {name} cannot run"),
                },
                adapter.remedy.as_deref(),
            )),
            None => {
                let available: Vec<String> =
                    runnable().map(|adapter| adapter.name.clone()).collect();
                Err(RpcError::unknown_agent(
                    name,
                    format!("unknown agent {name}; available: {}", available.join(", ")),
                    Some(&available),
                ))
            }
        },
        None => runnable()
            .next()
            .map(|adapter| adapter.name.clone())
            .ok_or_else(|| RpcError::no_provider("Paseo has no provider that can run")),
    }
}

/// why: without a `modeId` Paseo opens the provider's hardcoded default mode;
/// its own app sends the chosen profile's values instead.
pub(crate) fn create_agent(provider: &str, cwd: &Path, launch: &ProfileLaunch) -> Value {
    json!({ "config": draft_config(provider, cwd, launch), "labels": {} })
}

/// Paseo 0.13 refuses the `git` placement that let it mint the name
/// (`session.ts` `validatePublicAgentWorkspaceIntent`); `branch-off` needs one.
pub(crate) fn in_new_worktree(mut create: Value, branch: &str) -> Value {
    create["worktree"] = json!({ "mode": "branch-off", "newBranch": branch });
    create
}

#[must_use]
pub(crate) fn profile_launch(provider: &str, profiles: &[AgentProfile]) -> ProfileLaunch {
    profiles
        .iter()
        .find(|profile| profile.provider == provider)
        .map(|profile| profile.launch.clone())
        .unwrap_or_default()
}

pub(crate) fn draft_config(provider: &str, cwd: &Path, launch: &ProfileLaunch) -> Value {
    let mut config = json!({ "provider": provider, "cwd": cwd.to_string_lossy() });
    if let (Some(config), Ok(Value::Object(launch))) =
        (config.as_object_mut(), serde_json::to_value(launch))
    {
        config.extend(launch);
    }
    config
}

/// why: Paseo titles an untitled agent from its first message only when the
/// message carries a `messageId` (`session.ts` `prepareAgentMessage`).
#[derive(Debug, Default, PartialEq)]
pub(crate) struct PaseoPrompt {
    pub text: String,
    pub images: Vec<Value>,
    pub attachments: Vec<Value>,
}

#[must_use]
pub(crate) fn prompt_capabilities() -> PromptCapabilities {
    PromptCapabilities::new().image(PromptImageCapabilities::new())
}

pub(crate) fn paseo_prompt(
    prompt: &[ContentBlock],
    uploaded_file: impl Fn(&str) -> Option<Value>,
) -> Result<PaseoPrompt, RpcError> {
    let mut texts = Vec::new();
    let mut mapped = PaseoPrompt::default();
    for block in prompt {
        match block {
            ContentBlock::Text(text) => texts.push(text.text.clone()),
            ContentBlock::Image(image) => {
                check_image_type("an image", image.mime_type.as_ref())?;
                mapped
                    .images
                    .push(json!({ "data": image.data, "mimeType": image.mime_type }));
            }
            ContentBlock::ResourceLink(link) => match upload_id(&link.uri) {
                Some(id) => mapped
                    .attachments
                    .push(uploaded_file(id).ok_or_else(|| RpcError::upload_gone(&link.name))?),
                None => texts.push(format!("{}: {}", link.name, link.uri)),
            },
            _ => {
                return Err(RpcError::unsupported_content(
                    "this session's agent accepts text, images and files",
                    None,
                    None,
                    None,
                ));
            }
        }
    }
    mapped.text = texts.join("\n\n");
    Ok(mapped)
}

pub(crate) fn message_id(booted_at: u64, sent: u64) -> String {
    format!("uniji-{booted_at}-{sent}")
}

pub(crate) fn send_message(
    agent_id: &str,
    prompt: &PaseoPrompt,
    behavior: Option<&str>,
    message_id: &str,
) -> Value {
    let mut fields = json!({ "agentId": agent_id, "text": prompt.text, "messageId": message_id });
    if !prompt.images.is_empty() {
        fields["images"] = Value::from(prompt.images.clone());
    }
    if !prompt.attachments.is_empty() {
        fields["attachments"] = Value::from(prompt.attachments.clone());
    }
    if let Some(behavior) = behavior {
        fields["activeTurnBehavior"] = Value::from(behavior);
    }
    fields
}

/// `None` from a Paseo that does not say whether `cwd` is in a repository.
pub(crate) fn checkout(status: &CheckoutStatus) -> Option<Checkout> {
    if !status.is_git? {
        return Some(Checkout {
            is_git: false,
            repo: None,
            branch: None,
            dirty: None,
            worktree: None,
            main_checkout: None,
            base: None,
            upstream: None,
            kept: None,
        });
    }
    let linked = status
        .main_repo_root
        .as_ref()
        .is_some_and(|main| Some(main) != status.repo_root.as_ref());
    let worktree = if status.is_paseo_owned_worktree {
        Some(WorktreeKind::Managed)
    } else if linked {
        Some(WorktreeKind::Linked)
    } else {
        None
    };
    Some(Checkout {
        is_git: true,
        repo: repo(status),
        branch: status.current_branch.clone(),
        dirty: status.is_dirty,
        main_checkout: worktree.as_ref().and(status.main_repo_root.clone()),
        worktree,
        base: status.base_ref.as_ref().map(|reference| Tracking {
            reference: reference.clone(),
            ahead: status.ahead_behind.as_ref().map(|counts| counts.ahead),
            behind: status.ahead_behind.as_ref().map(|counts| counts.behind),
        }),
        upstream: status.upstream_ref.as_deref().map(|reference| Tracking {
            reference: short_ref(reference).to_string(),
            ahead: status.ahead_of_origin,
            behind: status.behind_of_origin,
        }),
        kept: None,
    })
}

fn short_ref(reference: &str) -> &str {
    reference
        .strip_prefix("refs/remotes/")
        .or_else(|| reference.strip_prefix("refs/heads/"))
        .unwrap_or(reference)
}

pub(crate) fn repo(status: &CheckoutStatus) -> Option<String> {
    let root = status
        .main_repo_root
        .as_deref()
        .or(status.repo_root.as_deref())?;
    Path::new(root).file_name()?.to_str().map(str::to_owned)
}

/// The innermost project holding `path`. Lexical on purpose: Paseo re-checks
/// containment after resolving symlinks, so this only picks the explorer's `cwd`.
pub(crate) fn project_root<'a>(projects: &'a [Project], path: &Path) -> Option<&'a Path> {
    projects
        .iter()
        .map(|project| Path::new(&project.project_root_path))
        .filter(|root| path.starts_with(root))
        .max_by_key(|root| root.components().count())
}

pub(crate) fn root_set(projects: &[Project]) -> DirectoryListing {
    let mut entries: Vec<DirectoryEntry> = projects
        .iter()
        .map(|project| DirectoryEntry {
            name: project.project_root_path.clone(),
            path: PathBuf::from(&project.project_root_path),
            browsable: true,
            is_repo_root: None,
        })
        .collect();
    sort_entries(&mut entries);
    entries.dedup_by(|a, b| a.path == b.path);
    DirectoryListing {
        path: None,
        parent: None,
        entries,
        is_git: None,
        truncated: None,
    }
}

pub(crate) fn listing(root: &Path, directory: &ExplorerDirectory) -> DirectoryListing {
    let here = under(root, &directory.path);
    let mut entries: Vec<DirectoryEntry> = directory
        .entries
        .iter()
        .map(|entry| DirectoryEntry {
            name: entry.name.clone(),
            path: under(root, &entry.path),
            browsable: entry.kind == "directory",
            is_repo_root: None,
        })
        .collect();
    sort_entries(&mut entries);
    let parent = if here == root {
        None
    } else {
        here.parent().map(Path::to_path_buf)
    };
    DirectoryListing {
        path: Some(here),
        parent,
        entries,
        is_git: None,
        truncated: None,
    }
}

fn under(root: &Path, relative: &str) -> PathBuf {
    if relative == "." {
        root.to_path_buf()
    } else {
        root.join(relative)
    }
}

fn sort_entries(entries: &mut [DirectoryEntry]) {
    entries.sort_by(|a, b| {
        b.browsable
            .cmp(&a.browsable)
            .then_with(|| a.name.cmp(&b.name))
    });
}

const ALLOW: &str = "allow";
pub(crate) const DENY: &str = "deny";

fn options(request: &PermissionRequest) -> Vec<v2::PermissionOption> {
    if request.actions.is_empty() {
        return vec![
            v2::PermissionOption::new(ALLOW, "Allow", v2::PermissionOptionKind::AllowOnce),
            v2::PermissionOption::new(DENY, "Deny", v2::PermissionOptionKind::RejectOnce),
        ];
    }
    request
        .actions
        .iter()
        .map(|action| {
            let kind = if action.behavior == ALLOW {
                v2::PermissionOptionKind::AllowOnce
            } else {
                v2::PermissionOptionKind::RejectOnce
            };
            v2::PermissionOption::new(action.id.as_str(), action.label.clone(), kind)
        })
        .collect()
}

pub(crate) fn permission(
    agent_id: &str,
    request: &PermissionRequest,
    cwd: Option<&Path>,
) -> PermissionRequestedNotification {
    let permission_id = uniji_server::question_id::of(agent_id, &request.id);
    let detail = request.detail.clone().unwrap_or(Value::Null);
    let field = |key: &str| detail.get(key).and_then(Value::as_str).map(str::to_string);
    let on_path = |verb: &str| field("filePath").map(|path| format!("{verb} {path}"));
    let command = field("command").map(|command| unwrapped(request, command));
    let (shaped, kind) = match detail.get("type").and_then(Value::as_str) {
        Some("shell") => (command.clone(), Some(v2::ToolKind::Execute)),
        Some("read") => (on_path("Read"), Some(v2::ToolKind::Read)),
        Some("edit") => (on_path("Edit"), Some(v2::ToolKind::Edit)),
        Some("write") => (on_path("Write"), Some(v2::ToolKind::Edit)),
        _ => (None, None),
    };
    let title = shaped
        .clone()
        .or_else(|| request.title.clone())
        .unwrap_or_else(|| request.name.clone());
    let command_cwd = field("cwd")
        .map(PathBuf::from)
        .or_else(|| cwd.map(Path::to_path_buf));
    let subject = match (kind, command, command_cwd) {
        (Some(v2::ToolKind::Execute), Some(command), Some(cwd)) => Some(
            v2::RequestPermissionSubject::Command(v2::CommandPermissionSubject::new(command, cwd)),
        ),
        (Some(kind), _, _) => {
            let id = operation_call(request).unwrap_or_else(|| permission_id.clone());
            let mut call = v2::ToolCallUpdate::new(id).kind(kind);
            if let Some(shaped) = shaped {
                call = call.title(shaped);
            }
            if let Some(path) = field("filePath").and_then(|path| absolute(cwd, &path)) {
                if let Some(diff) = detail_diff(&detail, &path) {
                    call = call.content(vec![v2::ToolCallContent::from(diff)]);
                }
                call = call.locations(vec![v2::ToolCallLocation::new(path)]);
            }
            Some(v2::RequestPermissionSubject::from(call))
        }
        (None, _, _) => None,
    };
    PermissionRequestedNotification {
        session_id: agent_id.to_string(),
        permission_id,
        title,
        description: request.description.clone(),
        subject,
        options: options(request),
        meta: None,
    }
}

/// Paseo unwraps a `/bin/zsh -lc "…"` command by dropping its edge quotes only, so the
/// script's own escapes stay in `detail.command`; `input.command` keeps the wrapper whole.
fn unwrapped(request: &PermissionRequest, command: String) -> String {
    let raw = request
        .input
        .as_ref()
        .and_then(|input| input.get("command"))
        .and_then(Value::as_str);
    let Some(raw) = raw.filter(|raw| *raw != command) else {
        return command;
    };
    match shell_words::split(raw).as_deref() {
        Ok([shell, flag, script])
            if matches!(flag.as_str(), "-c" | "-lc")
                && matches!(shell.rsplit('/').next(), Some("zsh" | "bash" | "sh")) =>
        {
            script.clone()
        }
        _ => command,
    }
}

pub(crate) fn detail_diff(detail: &Value, path: &Path) -> Option<v2::Diff> {
    let text = |key: &str| detail.get(key).and_then(Value::as_str);
    match text("type")? {
        "edit" => match (text("oldString"), text("newString")) {
            (None, None) => text("unifiedDiff").map(|unified| unified_diff(path, unified)),
            (old, new) => {
                let (old, new) = whole_lines(old.unwrap_or_default(), new.unwrap_or_default());
                Some(unplaced(text_diff(path, Some(&old), &new)))
            }
        },
        "write" => text("content").map(|content| text_diff(path, None, content)),
        _ => None,
    }
}

fn unplaced(mut diff: v2::Diff) -> v2::Diff {
    for change in &mut diff.changes {
        change.meta = json!({"sh.uniji/diffChange": {"unplaced": true}})
            .as_object()
            .cloned();
    }
    diff
}

/// An edit's snippets stop mid-file, so a final newline neither has is not the file's end.
/// One that only one side has is the edit itself, and is kept.
fn whole_lines<'a>(old: &'a str, new: &'a str) -> (Cow<'a, str>, Cow<'a, str>) {
    let ended = |snippet: &str| snippet.ends_with('\n');
    let ended_line = |snippet: &'a str| match snippet {
        "" => Cow::Borrowed(snippet),
        _ => Cow::Owned(format!("{snippet}\n")),
    };
    if ended(old) || ended(new) {
        (Cow::Borrowed(old), Cow::Borrowed(new))
    } else {
        (ended_line(old), ended_line(new))
    }
}

pub(crate) fn permission_response(request: &PermissionRequest, option_id: &str) -> Option<Value> {
    if request.actions.is_empty() {
        return match option_id {
            ALLOW => Some(json!({ "behavior": ALLOW })),
            DENY => Some(json!({ "behavior": DENY })),
            _ => None,
        };
    }
    let action = request
        .actions
        .iter()
        .find(|action| action.id == option_id)?;
    Some(json!({ "behavior": action.behavior, "selectedActionId": action.id }))
}

const QUESTION: &str = "question";
const ASK_USER_QUESTION: &str = "AskUserQuestion";
/// What Paseo's own question card sends on dismiss
/// (`packages/app/src/components/question-form-card.tsx` `handleDeny`).
const DISMISSED: &str = "Dismissed by user";
const CANCELLED_BY_USER: &str = "Cancelled by user";
const PICK_SEPARATOR: &str = ", ";
const OTHER_SUFFIX: &str = "_other";

fn paseo_questions(request: &PermissionRequest) -> Option<&Vec<Value>> {
    request.input.as_ref()?.get("questions")?.as_array()
}

fn text<'a>(item: &'a Value, key: &str) -> Option<&'a str> {
    item.get(key)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
}

fn flag(item: &Value, key: &str) -> bool {
    item.get(key).and_then(Value::as_bool).unwrap_or(false)
}

/// Paseo's question `n` as the form property `q<n>`, plus a companion
/// `q<n>_other` when typed text is accepted beside its options.
fn add_question(
    schema: ElicitationSchema,
    index: usize,
    item: &Value,
) -> Option<ElicitationSchema> {
    let asked = text(item, "question")?.to_string();
    let options = match item.get("options") {
        None | Some(Value::Null) => Vec::new(),
        Some(options) => options
            .as_array()?
            .iter()
            .map(|option| {
                let label = option.get("label")?.as_str()?;
                Some(
                    EnumOption::new(label, label)
                        .description(text(option, "description").map(str::to_string)),
                )
            })
            .collect::<Option<Vec<_>>>()?,
    };
    let key = format!("q{}", index + 1);
    let header = text(item, "header").map(str::to_string);
    let typed = !options.is_empty() && (flag(item, "allowOther") || flag(item, "isOther"));
    let property: ElicitationPropertySchema = if options.is_empty() {
        StringPropertySchema::new()
            .title(header)
            .description(asked)
            .into()
    } else if flag(item, "multiSelect") {
        MultiSelectPropertySchema::titled(options)
            .title(header)
            .description(asked)
            .into()
    } else {
        StringPropertySchema::new()
            .title(header)
            .description(asked)
            .one_of(options)
            .into()
    };
    let schema = schema.property(key.clone(), property, !flag(item, "allowEmpty"));
    if !typed {
        return Some(schema);
    }
    let mut other = StringPropertySchema::new();
    mark_free_text_for(&mut other, &key);
    Some(schema.property(format!("{key}{OTHER_SUFFIX}"), other, false))
}

/// The form for a Paseo question, and the tool call it belongs to. `None` for
/// anything but a question whose every item reads, which then stays a permission.
pub(crate) fn question(request: &PermissionRequest) -> Option<(ElicitationSchema, Option<String>)> {
    if request.kind != QUESTION {
        return None;
    }
    let items = paseo_questions(request)?;
    if items.is_empty() {
        return None;
    }
    let mut schema = items
        .iter()
        .enumerate()
        .try_fold(ElicitationSchema::new(), |schema, (index, item)| {
            add_question(schema, index, item)
        })?;
    mark_order(&mut schema, []);
    Some((schema, operation_call(request)))
}

/// Claude's `toolUseId`, or Codex's `itemId`: the `callId` of the timeline row the request
/// asks about.
fn operation_call(request: &PermissionRequest) -> Option<String> {
    let metadata = request.metadata.as_ref()?;
    text(metadata, "toolUseId")
        .or_else(|| text(metadata, "itemId"))
        .map(str::to_string)
}

/// One Paseo question, read back off the form [`question`] built.
struct Asked<'a> {
    key: &'a str,
    header: Option<&'a str>,
    text: Option<&'a str>,
    labels: Vec<&'a str>,
    multi: bool,
    companion: Option<&'a str>,
    required: bool,
}

/// In Paseo's order, which `q10` sorting before `q2` would not keep.
fn asked_of(schema: &ElicitationSchema) -> Vec<Asked<'_>> {
    let required = schema.required.as_deref().unwrap_or_default();
    let mut asked: Vec<Asked<'_>> = schema
        .properties
        .iter()
        .filter(|(_, property)| free_text_for(property).is_none())
        .filter_map(|(key, property)| {
            let (header, text, labels, multi) = match property {
                ElicitationPropertySchema::String(string) => (
                    string.title.as_deref(),
                    string.description.as_deref(),
                    string
                        .one_of
                        .iter()
                        .flatten()
                        .map(|option| option.value.as_str())
                        .collect(),
                    false,
                ),
                ElicitationPropertySchema::Array(multi) => {
                    let MultiSelectItems::Titled(titled) = &multi.items else {
                        return None;
                    };
                    (
                        multi.title.as_deref(),
                        multi.description.as_deref(),
                        titled
                            .options
                            .iter()
                            .map(|option| option.value.as_str())
                            .collect(),
                        true,
                    )
                }
                _ => return None,
            };
            let companion = schema
                .properties
                .iter()
                .find(|(_, other)| free_text_for(other) == Some(key.as_str()))
                .map(|(other, _)| other.as_str());
            Some(Asked {
                key,
                header,
                text,
                labels,
                multi,
                companion,
                required: required.contains(key),
            })
        })
        .collect();
    asked.sort_by_key(|asked| {
        asked
            .key
            .strip_prefix('q')
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or(u64::MAX)
    });
    asked
}

/// The first required question a response leaves empty. Paseo's card will not
/// submit one (`areQuestionsAnswered`), and Codex's async questions reject it.
pub(crate) fn unanswered_required<'a>(
    schema: &'a ElicitationSchema,
    content: &IndexMap<String, ElicitationContentValue>,
) -> Option<&'a str> {
    asked_of(schema)
        .into_iter()
        .filter(|asked| asked.required)
        .find(|asked| answer_value(asked, content).is_empty())
        .map(|asked| asked.key)
}

/// The key Paseo's question card answers under: the header, which Claude's
/// provider also accepts in place of the question text.
fn answer_key<'a>(asked: &Asked<'a>) -> Option<&'a str> {
    asked.header.or(asked.text)
}

fn typed_under<'a>(
    content: &'a IndexMap<String, ElicitationContentValue>,
    key: &str,
) -> Option<&'a str> {
    match content.get(key) {
        Some(ElicitationContentValue::String(typed)) => {
            Some(typed.trim()).filter(|typed| !typed.is_empty())
        }
        _ => None,
    }
}

/// As `buildQuestionFormAnswers` in Paseo's `question-form-card-core.ts` builds one answer.
fn answer_value(asked: &Asked<'_>, content: &IndexMap<String, ElicitationContentValue>) -> String {
    if asked.labels.is_empty() {
        return typed_under(content, asked.key)
            .unwrap_or_default()
            .to_string();
    }
    let mut picks: Vec<&str> = match content.get(asked.key) {
        Some(ElicitationContentValue::String(pick)) => vec![pick.as_str()],
        Some(ElicitationContentValue::StringArray(picks)) => {
            picks.iter().map(String::as_str).collect()
        }
        _ => Vec::new(),
    };
    match asked
        .companion
        .and_then(|companion| typed_under(content, companion))
    {
        Some(typed) if asked.multi => picks.push(typed),
        Some(typed) => picks = vec![typed],
        None => {}
    }
    picks.join(PICK_SEPARATOR)
}

/// As the card builds the whole record: an optional free-text question with no
/// options is answered `""` rather than left out.
fn answer_record(
    asked: &[Asked<'_>],
    content: &IndexMap<String, ElicitationContentValue>,
) -> Map<String, Value> {
    let mut record = Map::new();
    for question in asked {
        let value = answer_value(question, content);
        let empty_allowed = !question.required && question.labels.is_empty();
        if let Some(key) = answer_key(question).filter(|_| !value.is_empty() || empty_allowed) {
            record.insert(key.to_string(), Value::from(value));
        }
    }
    record
}

/// `shouldSubmitEmptyOnDismiss` in Paseo's `question-form-card-core.ts`.
fn submits_empty_on_dismiss(asked: &[Asked<'_>]) -> bool {
    asked
        .iter()
        .all(|question| !question.required && question.labels.is_empty())
}

fn allow(request: &PermissionRequest, answers: Map<String, Value>) -> Value {
    let mut input = request
        .input
        .as_ref()
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    input.insert("answers".into(), Value::Object(answers));
    json!({ "behavior": ALLOW, "updatedInput": input })
}

/// The reply Paseo's question card would send for this response. An action ACP
/// does not define is a `cancel`, as ACP has the agent read it.
pub(crate) fn question_response(
    request: &PermissionRequest,
    schema: &ElicitationSchema,
    response: &CreateElicitationResponse,
) -> Value {
    let asked = asked_of(schema);
    let nothing = IndexMap::new();
    match &response.action {
        ElicitationAction::Accept(accepted) => allow(
            request,
            answer_record(&asked, accepted.content.as_ref().unwrap_or(&nothing)),
        ),
        // Paseo 0.13 refuses an `allow` to Claude with no non-empty answer
        // (`assertClaudeQuestionAnswerDeliverable`); Codex fills empty answers with each first option.
        ElicitationAction::Decline
            if request.name != ASK_USER_QUESTION && submits_empty_on_dismiss(&asked) =>
        {
            allow(request, answer_record(&asked, &nothing))
        }
        ElicitationAction::Decline => json!({ "behavior": DENY, "message": DISMISSED }),
        _ => json!({ "behavior": DENY, "message": CANCELLED_BY_USER }),
    }
}

/// Splits a joined answer back into option labels, longest first so a label
/// holding the separator is not cut; what is left over was typed.
fn split_picks(raw: &str, labels: &[&str]) -> (Vec<String>, Option<String>) {
    let mut picks = Vec::new();
    let mut rest = raw;
    while !rest.is_empty() {
        let next = labels
            .iter()
            .filter(|label| {
                rest == **label
                    || rest
                        .strip_prefix(**label)
                        .is_some_and(|after| after.starts_with(PICK_SEPARATOR))
            })
            .max_by_key(|label| label.len());
        let Some(label) = next else {
            break;
        };
        picks.push((*label).to_string());
        let after = rest.get(label.len()..).unwrap_or_default();
        rest = after.strip_prefix(PICK_SEPARATOR).unwrap_or(after);
    }
    let typed = (!rest.is_empty()).then(|| rest.to_string());
    (picks, typed)
}

/// Text that is no option is kept only where the form has a field for it.
fn read_answer(
    asked: &Asked<'_>,
    raw: &str,
    content: &mut IndexMap<String, ElicitationContentValue>,
) {
    if asked.labels.is_empty() {
        content.insert(asked.key.to_string(), raw.into());
        return;
    }
    let (picks, typed) = if asked.multi {
        split_picks(raw, &asked.labels)
    } else if asked.labels.contains(&raw) {
        (vec![raw.to_string()], None)
    } else {
        (Vec::new(), Some(raw.to_string()))
    };
    if let Some(first) = picks.first() {
        let value = if asked.multi {
            ElicitationContentValue::StringArray(picks.clone())
        } else {
            first.as_str().into()
        };
        content.insert(asked.key.to_string(), value);
    }
    if let (Some(typed), Some(companion)) = (typed, asked.companion) {
        content.insert(companion.to_string(), typed.into());
    }
}

/// How a question answered outside Uniji ended, read off Paseo's resolution. A
/// deny is `cancel`: Paseo does not tell a dismissal from an abort.
pub(crate) fn question_outcome(
    schema: &ElicitationSchema,
    resolution: &Value,
) -> CreateElicitationResponse {
    if resolution.get("behavior").and_then(Value::as_str) != Some(ALLOW) {
        return CreateElicitationResponse::new(ElicitationAction::Cancel);
    }
    let Some(record) = resolution.pointer("/updatedInput/answers") else {
        return CreateElicitationResponse::new(ElicitationAction::Decline);
    };
    let mut content = IndexMap::new();
    for asked in asked_of(schema) {
        let raw = [asked.header, asked.text]
            .into_iter()
            .flatten()
            .find_map(|key| record.get(key).and_then(Value::as_str))
            .map(str::trim)
            .filter(|raw| !raw.is_empty());
        if let Some(raw) = raw {
            read_answer(&asked, raw, &mut content);
        }
    }
    if content.is_empty() {
        CreateElicitationResponse::new(ElicitationAction::Decline)
    } else {
        CreateElicitationResponse::new(ElicitationAcceptAction::new().content(content))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot;
    use insta::assert_json_snapshot;
    use uniji_protocol::prompt::ResourceLink;
    use uniji_protocol::prompt::{ImageContent, upload_uri};
    use uniji_protocol::session_options::{SessionConfigKind, SessionConfigSelectOptions};

    #[test]
    fn a_proposed_change_is_an_acp_v2_diff() {
        let proposed_diff = |detail: &Value| {
            let path = detail["filePath"].as_str().expect("a path");
            detail_diff(detail, Path::new(path))
        };
        let patch = |detail: Value| {
            let diff = proposed_diff(&detail).expect("a diff");
            serde_json::to_value(diff).expect("serialises")["patch"]["text"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        };
        assert_eq!(
            patch(
                json!({"type": "edit", "filePath": "/w/a", "oldString": "x\n", "newString": "y\n"})
            ),
            "diff --git /w/a /w/a\n--- /w/a\n+++ /w/a\n@@ -1 +1 @@\n-x\n+y\n"
        );
        assert_eq!(
            patch(
                json!({"type": "edit", "filePath": "/w/a", "unifiedDiff": "--- a/a\n+++ b/a\n@@ -1 +1 @@\n-x\n+y\n"})
            ),
            "diff --git /w/a /w/a\n--- /w/a\n+++ /w/a\n@@ -1 +1 @@\n-x\n+y\n"
        );
        assert_eq!(
            patch(json!({"type": "write", "filePath": "/w/b", "content": "z\n"})),
            "diff --git /w/b /w/b\nnew file mode 100644\n--- /dev/null\n+++ /w/b\n@@ -0,0 +1 @@\n+z\n"
        );
        assert_eq!(
            proposed_diff(&json!({"type": "read", "filePath": "/w/a"})),
            None
        );
    }

    #[test]
    fn only_a_snippet_edit_is_marked_unplaced() {
        let unplaced = |detail: Value| {
            let diff = detail_diff(&detail, Path::new("/w/a")).expect("a diff");
            serde_json::to_value(diff).expect("serialises")["changes"][0]
                .pointer("/_meta/sh.uniji~1diffChange/unplaced")
                .cloned()
        };
        assert_eq!(
            unplaced(
                json!({"type": "edit", "filePath": "/w/a", "oldString": "x\n", "newString": "y\n"})
            ),
            Some(Value::Bool(true))
        );
        assert_eq!(
            unplaced(
                json!({"type": "edit", "filePath": "/w/a", "unifiedDiff": "--- a/a\n+++ b/a\n@@ -4 +4 @@\n-x\n+y\n"})
            ),
            None
        );
        assert_eq!(
            unplaced(json!({"type": "write", "filePath": "/w/a", "content": "z\n"})),
            None
        );
    }

    #[test]
    fn a_long_snippet_edit_splits_into_hunks_numbered_from_its_own_first_line() {
        let body = "    step1();\n    step2();\n    step3();\n    step4();\n    \
                    step5();\n    step6();\n    step7();\n    step8();\n";
        let detail = json!({"type": "edit", "filePath": "/w/a",
            "oldString": format!("fn run() {{\n{body}}}\n"),
            "newString": format!("fn run() -> Result {{\n{body}    Ok(())\n}}\n")});
        let diff = detail_diff(&detail, Path::new("/w/a")).expect("a diff");
        assert_eq!(
            serde_json::to_value(diff).expect("serialises")["patch"]["text"],
            "diff --git /w/a /w/a\n--- /w/a\n+++ /w/a\n\
             @@ -1,4 +1,4 @@\n-fn run() {\n+fn run() -> Result {\n     step1();\n     step2();\n     step3();\n\
             @@ -7,4 +7,5 @@\n     step6();\n     step7();\n     step8();\n+    Ok(())\n }\n"
        );
    }

    #[test]
    fn an_edit_that_only_adds_a_final_newline_still_shows_a_change() {
        let detail =
            json!({"type": "edit", "filePath": "/w/a", "oldString": "x", "newString": "x\n"});
        let diff = detail_diff(&detail, Path::new("/w/a")).expect("a diff");
        let patch = serde_json::to_value(diff).expect("serialises")["patch"]["text"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        assert!(patch.contains("@@"), "{patch}");
    }

    fn agent(value: Value) -> AgentSnapshot {
        let mut base = json!({
            "id": "a1", "provider": "claude", "cwd": "/w", "createdAt": "2026-09-28T14:00:00Z",
            "updatedAt": "2026-09-28T14:01:00Z", "status": "idle",
        });
        if let (Some(base), Value::Object(extra)) = (base.as_object_mut(), value) {
            base.extend(extra);
        }
        serde_json::from_value(base).expect("agent")
    }

    fn attention(reason: &str) -> Value {
        json!({
            "requiresAttention": true,
            "attentionReason": reason,
            "attentionTimestamp": "2026-10-11T12:00:00.000Z",
        })
    }

    #[test]
    fn a_finished_attention_is_an_unread_turn_end() {
        assert_eq!(
            unread_since(&agent(attention("finished"))),
            Some(1_791_720_000_000)
        );
    }

    #[test]
    fn a_permission_attention_is_not_unread() {
        assert_eq!(unread_since(&agent(attention("permission"))), None);
    }

    /// Paseo raises no `finished` over a set attention, so an `error` left
    /// unread would hide every later turn end.
    #[test]
    fn an_error_attention_is_an_unread_turn_end() {
        assert_eq!(
            unread_since(&agent(attention("error"))),
            Some(1_791_720_000_000)
        );
    }

    #[test]
    fn attention_cleared_is_read() {
        let mut cleared = attention("finished");
        cleared["requiresAttention"] = json!(false);
        assert_eq!(unread_since(&agent(cleared)), None);
        assert_eq!(unread_since(&agent(json!({}))), None);
    }

    #[test]
    fn an_unparseable_attention_timestamp_is_not_unread() {
        let mut odd = attention("finished");
        odd["attentionTimestamp"] = json!("yesterday");
        assert_eq!(unread_since(&agent(odd)), None);
    }

    #[test]
    fn the_row_carries_the_unread_turn_end() {
        let row = summary(&agent(attention("finished")), None, None, None, &[]);
        assert_eq!(row.uniji.unread_since, Some(1_791_720_000_000));
    }

    #[test]
    fn claudes_default_display_alone_separates_progress_updates() {
        let opus = Some("claude-opus-5-5");
        assert!(reads_progress_updates("claude", opus, None));
        assert!(reads_progress_updates("claude", opus, Some("default")));
        assert!(reads_progress_updates("claude", opus, Some("off")));
        assert!(!reads_progress_updates("claude", opus, Some("medium")));
        assert!(!reads_progress_updates("claude", opus, Some("ultracode")));
        assert!(!reads_progress_updates("codex", opus, None));
    }

    #[test]
    fn only_models_that_write_progress_updates_are_read_for_them() {
        for model in [
            "claude-opus-5-5",
            "claude-opus-5-5[1m]",
            "claude-sonnet-5-5",
            "claude-fable-5",
            "claude-fable-5-1",
        ] {
            assert!(
                reads_progress_updates("claude", Some(model), None),
                "{model}"
            );
        }
        for model in [
            Some("claude-opus-5"),
            Some("claude-opus-4-8"),
            Some("claude-haiku-5-5"),
            None,
        ] {
            assert!(!reads_progress_updates("claude", model, None), "{model:?}");
        }
    }

    #[test]
    fn a_model_default_effort_is_not_what_paseo_requests() {
        assert!(progress_updates(&agent(
            json!({"model": "claude-opus-5-5", "effectiveThinkingOptionId": "medium"})
        )));
        assert!(!progress_updates(&agent(
            json!({"model": "claude-opus-5-5", "thinkingOptionId": "high"})
        )));
        assert!(!progress_updates(&agent(json!({
            "model": "claude-opus-5-5",
            "thinkingOptionId": null,
            "runtimeInfo": {"provider": "claude", "thinkingOptionId": "low"},
        }))));
    }

    /// `checkout_status_response` payloads, shaped per Paseo 0.11.2
    /// `packages/protocol/src/messages.ts:5203-5272`.
    fn paseo_worktree() -> Value {
        json!({
            "cwd": "/Users/someone/.paseo/worktrees/uniji/fix-parser", "error": null,
            "requestId": "uniji-1", "isGit": true, "isPaseoOwnedWorktree": true,
            "repoRoot": "/Users/someone/.paseo/worktrees/uniji/fix-parser",
            "mainRepoRoot": "/Users/someone/Code/uniji", "currentBranch": "fix-parser",
            "isDirty": true, "baseRef": "main", "aheadBehind": {"ahead": 3, "behind": 0},
            "aheadOfOrigin": 2, "behindOfOrigin": 1,
            "upstreamRef": "refs/remotes/origin/fix-parser",
            "hasRemote": true, "remoteUrl": "git@github.com:someone/uniji.git",
        })
    }

    fn plain_checkout() -> Value {
        json!({
            "cwd": "/Users/someone/Code/uniji", "error": null, "requestId": "uniji-2",
            "isGit": true, "isPaseoOwnedWorktree": false,
            "repoRoot": "/Users/someone/Code/uniji", "mainRepoRoot": null,
            "currentBranch": "main", "isDirty": false, "baseRef": null, "aheadBehind": null,
            "aheadOfOrigin": 0, "behindOfOrigin": 0, "upstreamRef": "refs/remotes/origin/main",
            "hasRemote": true, "remoteUrl": "git@github.com:someone/uniji.git",
        })
    }

    fn not_git() -> Value {
        json!({
            "cwd": "/Users/someone/scratch", "error": null, "requestId": "uniji-3",
            "isGit": false, "isPaseoOwnedWorktree": false, "repoRoot": null,
            "currentBranch": null, "isDirty": null, "baseRef": null, "aheadBehind": null,
            "aheadOfOrigin": null, "behindOfOrigin": null, "upstreamRef": null,
            "hasRemote": false, "remoteUrl": null,
        })
    }

    fn checkout_of(payload: Value) -> Option<uniji_protocol::session::Checkout> {
        checkout(&serde_json::from_value(payload).expect("checkout status"))
    }

    fn tracking(
        reference: &str,
        ahead: Option<u64>,
        behind: Option<u64>,
    ) -> uniji_protocol::session::Tracking {
        uniji_protocol::session::Tracking {
            reference: reference.to_string(),
            ahead,
            behind,
        }
    }

    #[test]
    fn a_paseo_worktree_reads_as_managed_off_its_base() {
        assert_eq!(
            checkout_of(paseo_worktree()),
            Some(uniji_protocol::session::Checkout {
                is_git: true,
                repo: Some("uniji".to_string()),
                branch: Some("fix-parser".to_string()),
                dirty: Some(true),
                worktree: Some(uniji_protocol::session::WorktreeKind::Managed),
                main_checkout: Some("/Users/someone/Code/uniji".to_string()),
                base: Some(tracking("main", Some(3), Some(0))),
                upstream: Some(tracking("origin/fix-parser", Some(2), Some(1))),
                kept: None,
            })
        );
    }

    #[test]
    fn a_plain_checkout_has_no_worktree() {
        let checkout = checkout_of(plain_checkout()).expect("a checkout");
        assert_eq!(checkout.worktree, None);
        assert_eq!(checkout.main_checkout, None);
        assert_eq!(checkout.base, None);
        assert_eq!(checkout.dirty, Some(false));
    }

    #[test]
    fn a_linked_worktree_reads_as_linked() {
        let mut payload = plain_checkout();
        payload["repoRoot"] = json!("/Users/someone/Code/uniji/.claude/worktrees/x");
        payload["mainRepoRoot"] = json!("/Users/someone/Code/uniji");
        let checkout = checkout_of(payload).expect("a checkout");
        assert_eq!(
            checkout.worktree,
            Some(uniji_protocol::session::WorktreeKind::Linked)
        );
        assert_eq!(
            checkout.main_checkout.as_deref(),
            Some("/Users/someone/Code/uniji")
        );
    }

    #[test]
    fn a_non_git_directory_is_one_fact() {
        assert_eq!(
            checkout_of(not_git()),
            Some(uniji_protocol::session::Checkout {
                is_git: false,
                repo: None,
                branch: None,
                dirty: None,
                worktree: None,
                main_checkout: None,
                base: None,
                upstream: None,
                kept: None,
            })
        );
    }

    #[test]
    fn an_upstream_is_named_as_git_names_it() {
        let upstream = checkout_of(plain_checkout()).and_then(|checkout| checkout.upstream);
        assert_eq!(upstream, Some(tracking("origin/main", Some(0), Some(0))));
    }

    #[test]
    fn no_upstream_ref_is_no_upstream() {
        let mut payload = plain_checkout();
        payload["upstreamRef"] = Value::Null;
        payload["aheadOfOrigin"] = Value::Null;
        payload["behindOfOrigin"] = Value::Null;
        assert_eq!(checkout_of(payload).and_then(|c| c.upstream), None);
    }

    #[test]
    fn an_upstream_git_cannot_count_keeps_its_ref() {
        let mut payload = plain_checkout();
        payload["aheadOfOrigin"] = Value::Null;
        payload["behindOfOrigin"] = Value::Null;
        assert_eq!(
            checkout_of(payload).and_then(|c| c.upstream),
            Some(tracking("origin/main", None, None))
        );
    }

    #[test]
    fn a_status_from_a_paseo_predating_is_git_reports_no_checkout() {
        assert_eq!(checkout_of(json!({"repoRoot": "/w"})), None);
    }

    fn opus_catalog() -> Vec<ModelDefinition> {
        serde_json::from_value(json!([{
            "id": "claude-opus-5-5", "label": "Opus 5.5",
            "thinkingOptions": [{"id": "high", "label": "High"}],
        }]))
        .expect("catalog")
    }

    fn summary_of(agent: &AgentSnapshot, models: &[ModelDefinition]) -> SessionInfo {
        summary(agent, None, None, None, &config_options(agent, models))
    }

    fn label(value: &str) -> uniji_protocol::session::SettingValue {
        uniji_protocol::session::SettingValue::Label(value.to_string())
    }

    #[test]
    fn a_session_offers_the_rewind_modes_its_agent_supports() {
        let rewinding = agent(json!({"capabilities": {
            "supportsRewindConversation": true, "supportsRewindFiles": false,
            "supportsRewindBoth": true, "supportsSomethingElse": true,
        }}));
        assert_eq!(
            summary_of(&rewinding, &[]).uniji.capabilities.rewind,
            Some(uniji_protocol::session::RewindCapability {
                modes: vec![
                    uniji_protocol::session::RewindMode::Conversation,
                    uniji_protocol::session::RewindMode::Both
                ],
                during_turn: uniji_protocol::session::RewindDuringTurn::Stop,
            })
        );
        let plain = agent(json!({}));
        assert_eq!(summary_of(&plain, &[]).uniji.capabilities.rewind, None);
        let none = agent(json!({"capabilities": {"supportsRewindConversation": false}}));
        assert_eq!(summary_of(&none, &[]).uniji.capabilities.rewind, None);
    }

    #[test]
    fn a_summary_reads_the_agents_settings() {
        let agent = agent(json!({
            "model": "claude-opus-5-5",
            "runtimeInfo": {"provider": "claude", "model": "claude-opus-5-5", "thinkingOptionId": "high"},
            "currentModeId": "auto",
            "availableModes": [{"id": "auto", "label": "Auto"}],
            "features": [{"type": "toggle", "id": "fast", "label": "Fast mode", "value": true}],
        }));
        let readings: Vec<(String, uniji_protocol::session::SettingValue)> =
            summary_of(&agent, &opus_catalog())
                .uniji
                .settings
                .expect("settings are reported")
                .into_iter()
                .map(|reading| (reading.name, reading.value))
                .collect();
        assert_eq!(
            readings,
            [
                ("Mode".to_string(), label("Auto")),
                ("Model".to_string(), label("Opus 5.5")),
                ("Thinking".to_string(), label("High")),
                (
                    "Fast mode".to_string(),
                    uniji_protocol::session::SettingValue::Toggle(true)
                ),
            ]
        );
    }

    #[test]
    fn a_model_outside_the_catalog_reads_as_its_id() {
        let agent = agent(json!({"model": "mystery-9"}));
        let settings = summary_of(&agent, &opus_catalog())
            .uniji
            .settings
            .expect("settings");
        let model = settings
            .iter()
            .find(|reading| reading.name == "Model")
            .expect("a model reading");
        assert_eq!(model.value, label("mystery-9"));
    }

    #[test]
    fn a_summary_carries_turn_timing_and_the_agents_session_id() {
        let summary = summary_of(
            &agent(json!({
                "lastUserMessageAt": "2026-10-09T10:00:00Z",
                "activeTurn": {"turnId": "t", "startedAt": "2026-10-09T10:01:00Z"},
                "persistence": {"provider": "claude", "sessionId": "s-1"},
            })),
            &[],
        );
        assert_eq!(summary.uniji.last_prompt_at, Some(1_791_540_000_000));
        assert_eq!(summary.uniji.turn_started_at, Some(1_791_540_060_000));
        assert_eq!(summary.uniji.agent_session_id.as_deref(), Some("s-1"));
    }

    #[test]
    fn an_idle_agent_has_no_turn_start() {
        let summary = summary_of(
            &agent(json!({"activeTurn": null, "lastUserMessageAt": null, "persistence": null})),
            &[],
        );
        assert_eq!(summary.uniji.turn_started_at, None);
        assert_eq!(summary.uniji.last_prompt_at, None);
        assert_eq!(summary.uniji.agent_session_id, None);
    }

    fn entry(item: &Value, seq_end: u64) -> crate::wire::TimelineEntry {
        serde_json::from_value(json!({
            "item": item, "turnId": "t1", "timestamp": "2026-09-28T14:00:00Z", "seqEnd": seq_end,
        }))
        .expect("timeline entry")
    }

    #[test]
    fn a_summary_of_a_session_with_entries_carries_its_headline() {
        let history = [
            entry(&json!({"type":"user_message","text":"fix the build"}), 1),
            entry(
                &json!({"type":"assistant_message","text":"Reading Cargo.toml\nthen more"}),
                2,
            ),
        ];
        let row = summary(
            &agent(json!({})),
            None,
            crate::fold::headline(&history),
            None,
            &[],
        );
        assert_eq!(row.uniji.headline.as_deref(), Some("Reading Cargo.toml"));
    }

    #[test]
    fn a_summary_ending_on_an_mcp_call_names_its_server_and_tool() {
        let history = [
            entry(&json!({"type":"user_message","text":"close it"}), 1),
            entry(
                &json!({"type":"tool_call","callId":"c1","name":"mcp__paseo__archive_workspace",
                    "status":"completed","error":null,
                    "detail":{"type":"unknown","input":{"workspaceId":"wks_1"},"output":null}}),
                2,
            ),
        ];
        assert_eq!(
            crate::fold::headline(&history).as_deref(),
            Some("paseo · Archive workspace")
        );
    }

    #[test]
    fn a_summary_of_a_session_without_entries_has_no_headline() {
        let row = summary(
            &agent(json!({})),
            None,
            crate::fold::headline(&[]),
            None,
            &[],
        );
        assert_eq!(row.uniji.headline, None);
    }

    #[test]
    fn archived_at_maps_to_millis_and_archived() {
        let archived = summary(
            &agent(json!({"archivedAt": "2026-09-28T15:00:00Z"})),
            None,
            None,
            None,
            &[],
        );
        assert_eq!(archived.uniji.archived_at, Some(1_790_607_600_000));
        assert_eq!(archived.archived, Some(true));
        let active = summary(&agent(json!({})), None, None, None, &[]);
        assert_eq!(active.uniji.archived_at, None);
        assert_eq!(active.archived, Some(false));
    }

    #[test]
    fn an_asleep_or_lost_session_grants_no_prompt_capability() {
        for unbound in [json!({"status": "closed"}), json!({"status": "error"})] {
            let row = summary(&agent(unbound), None, None, None, &[]);
            assert_eq!(*row.uniji.prompt_capabilities, PromptCapabilities::new());
        }
        let bound = summary(&agent(json!({"status": "idle"})), None, None, None, &[]);
        assert_eq!(*bound.uniji.prompt_capabilities, prompt_capabilities());
    }

    #[test]
    fn statuses_rank_lost_asleep_requires_action_running_idle() {
        let permission =
            json!([{ "id": "p", "provider": "claude", "name": "Bash", "kind": "tool" }]);
        assert_eq!(
            status(&agent(json!({"status":"error"}))),
            SessionState::Lost
        );
        assert_eq!(
            status(&agent(json!({"status":"closed"}))),
            SessionState::Asleep
        );
        assert_eq!(
            status(&agent(
                json!({"status":"running","pendingPermissions":permission})
            )),
            SessionState::RequiresAction
        );
        assert_eq!(
            status(&agent(json!({"status":"running"}))),
            SessionState::Running
        );
        assert_eq!(status(&agent(json!({}))), SessionState::Idle);
    }

    #[test]
    fn a_permission_with_no_turn_running_leaves_idle_and_reads_needs_user() {
        let permission =
            json!([{ "id": "p", "provider": "claude", "name": "Bash", "kind": "tool" }]);
        let background = agent(json!({"status": "idle", "pendingPermissions": permission}));
        assert_eq!(status(&background), SessionState::Idle);
        let row = summary(&background, None, None, None, &[]);
        assert_eq!(
            row.uniji.needs_user.as_deref(),
            Some(uniji_server::state::BACKGROUND_ASK)
        );
    }

    #[test]
    fn an_unheard_of_paseo_status_is_sent_as_its_own_value() {
        assert_eq!(
            status(&agent(json!({"status":"paused"}))),
            SessionState::Other("_paused".to_string())
        );
        let permission =
            json!([{ "id": "p", "provider": "claude", "name": "Bash", "kind": "tool" }]);
        for (extra, expected) in [
            (
                json!({"archivedAt": "2026-09-28T15:00:00Z"}),
                SessionState::Asleep,
            ),
            (json!({"providerUnavailable": true}), SessionState::Lost),
            (
                json!({"pendingPermissions": permission, "activeTurn": {}}),
                SessionState::RequiresAction,
            ),
            (json!({"activeTurn": {}}), SessionState::Running),
        ] {
            let mut snapshot = json!({"status": "paused"});
            snapshot
                .as_object_mut()
                .expect("object")
                .extend(extra.as_object().expect("object").clone());
            assert_eq!(status(&agent(snapshot)), expected, "{extra}");
        }
    }

    #[test]
    fn an_archived_agent_is_asleep_whatever_paseo_loaded_it_for() {
        for loaded in ["idle", "running", "initializing", "error"] {
            let archived = agent(json!({
                "status": loaded, "archivedAt": "2026-09-28T15:00:00Z", "activeTurn": {},
            }));
            assert_eq!(status(&archived), SessionState::Asleep, "{loaded}");
        }
    }

    #[test]
    fn modes_models_thinking_and_features_become_options() {
        let snapshot = agent(json!({
            "model": "opus", "currentModeId": "plan", "thinkingOptionId": "high",
            "availableModes": [{"id":"plan","label":"Plan"},{"id":"default","label":"Default"}],
            "features": [{"type":"toggle","id":"fast_mode","label":"Fast","value":false}],
        }));
        let models: Vec<ModelDefinition> = serde_json::from_value(json!([
            {"id":"opus","label":"Opus","thinkingOptions":[{"id":"high","label":"High"}]},
            {"id":"hidden","label":"Hidden","isSelectable":false}
        ]))
        .expect("models");
        let options = config_options(&snapshot, &models);
        let ids: Vec<_> = options.iter().map(|option| &*option.config_id.0).collect();
        assert_eq!(ids, ["mode", "model", "thinking", "feature:fast_mode"]);
        let categories: Vec<_> = options
            .iter()
            .map(|option| option.category.clone())
            .collect();
        assert_eq!(
            categories,
            [
                Some(SessionConfigOptionCategory::Mode),
                Some(SessionConfigOptionCategory::Model),
                Some(SessionConfigOptionCategory::ThoughtLevel),
                None
            ]
        );
    }

    #[test]
    fn an_agent_command_keeps_its_name_and_description_and_a_hint_becomes_text_input() {
        let commands: Vec<AgentCommand> = serde_json::from_value(json!([
            {"name": "compact", "description": "Summarise", "argumentHint": "focus on", "kind": "command"},
            {"name": "clear", "description": "Start over", "argumentHint": "", "kind": "skill"},
        ]))
        .expect("commands");
        let mapped = available_commands(&commands);
        let expected = vec![
            v2::AvailableCommand::Command(v2::Command::new("compact", "Summarise").input(
                v2::AvailableCommandInput::Text(v2::TextCommandInput::new("focus on")),
            )),
            v2::AvailableCommand::Command(v2::Command::new("clear", "Start over")),
        ];
        assert_eq!(mapped, expected);
    }

    #[test]
    fn config_ids_route_to_paseo_setters() {
        let set = |id: &str, value: SessionConfigOptionValue| config_request(id, &value).0;
        assert_eq!(
            set("mode", SessionConfigOptionValue::id("plan")),
            "set_agent_mode_request"
        );
        assert_eq!(
            set("feature:fast_mode", SessionConfigOptionValue::boolean(true)),
            "set_agent_feature_request"
        );
    }

    #[test]
    fn an_underived_id_is_relayed_as_a_feature() {
        let (verb, body) = config_request("web_search", &SessionConfigOptionValue::boolean(true));
        assert_eq!(verb, "set_agent_feature_request");
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(body);
        assert_eq!(
            config_request("mode", &SessionConfigOptionValue::boolean(true)),
            ("set_agent_mode_request", json!({"modeId": true}))
        );
    }

    #[test]
    fn runtime_info_is_the_current_value() {
        let snapshot = agent(json!({
            "model": "opus", "thinkingOptionId": "high",
            "runtimeInfo": {"provider": "claude", "sessionId": "x",
                            "model": "sonnet", "thinkingOptionId": "low"},
        }));
        let options = config_options(&snapshot, &catalog().models);
        assert_eq!(current(&options, "model"), "sonnet");
        assert_eq!(current(&options, "thinking"), "low");
    }

    #[test]
    fn a_bare_family_is_its_newest_model() {
        let models: Vec<ModelDefinition> = serde_json::from_value(json!([
            {"id":"claude-sonnet-5[1m]","label":"Sonnet 5 1M"},
            {"id":"claude-sonnet-5-5","label":"Sonnet 5.5",
             "thinkingOptions":[{"id":"medium","label":"Medium"},{"id":"high","label":"High"}],
             "defaultThinkingOptionId":"medium"},
            {"id":"claude-sonnet-5","label":"Sonnet 5"},
            {"id":"claude-opus-5-5","label":"Opus 5.5"},
        ]))
        .expect("models");
        let snapshot = agent(json!({"model": "sonnet", "thinkingOptionId": "high"}));
        let options = config_options(&snapshot, &models);
        assert_eq!(current(&options, "model"), "claude-sonnet-5-5");
        assert_eq!(current(&options, "thinking"), "high");

        let unknown = agent(json!({"model": "mystery"}));
        assert_eq!(
            current(&config_options(&unknown, &models), "model"),
            "mystery"
        );
    }

    fn catalog() -> Catalog {
        Catalog {
            models: serde_json::from_value(json!([
                {"id":"sonnet","label":"Sonnet","thinkingOptions":[{"id":"low","label":"Low"}],
                 "defaultThinkingOptionId":"low"},
                {"id":"opus","label":"Opus","isDefault":true,
                 "thinkingOptions":[{"id":"medium","label":"Medium"},{"id":"high","label":"High"}],
                 "defaultThinkingOptionId":"medium"},
            ]))
            .expect("models"),
            modes: serde_json::from_value(json!([
                {"id":"default","label":"Default"},{"id":"plan","label":"Plan"},
            ]))
            .expect("modes"),
            default_mode: Some("plan".to_string()),
            features: Vec::new(),
        }
    }

    fn current<'a>(options: &'a [SessionConfigOption], id: &str) -> &'a str {
        let option = options
            .iter()
            .find(|option| &*option.config_id.0 == id)
            .unwrap_or_else(|| panic!("no {id} in {options:?}"));
        let SessionConfigKind::Select(select) = &option.kind else {
            panic!("{id} is not a select");
        };
        &select.current_value.0
    }

    fn default_choice(options: &[SessionConfigOption], id: &str) -> Vec<String> {
        let option = options
            .iter()
            .find(|option| &*option.config_id.0 == id)
            .unwrap_or_else(|| panic!("no {id} in {options:?}"));
        let SessionConfigKind::Select(select) = &option.kind else {
            panic!("{id} is not a select");
        };
        let SessionConfigSelectOptions::Ungrouped(choices) = &select.options else {
            panic!("{id} is grouped");
        };
        choices
            .iter()
            .filter(|choice| uniji_protocol::session_options::is_default(choice))
            .map(|choice| choice.value.0.to_string())
            .collect()
    }

    #[test]
    fn the_models_default_level_is_marked() {
        let launch = launch_with(ProfileLaunch::default(), &[], &catalog());
        assert_eq!(
            default_choice(&preview(&launch, &catalog()), "thinking"),
            ["medium"]
        );

        let chosen = agent(json!({"model": "opus", "thinkingOptionId": "high"}));
        let options = config_options(&chosen, &catalog().models);
        assert_eq!(current(&options, "thinking"), "high");
        assert_eq!(default_choice(&options, "thinking"), ["medium"]);

        let sonnet = agent(json!({"model": "sonnet"}));
        assert_eq!(
            default_choice(&config_options(&sonnet, &catalog().models), "thinking"),
            ["low"]
        );
    }

    #[test]
    fn each_model_row_carries_its_own_default_level() {
        let options = config_options(&agent(json!({"model": "opus"})), &catalog().models);
        let option = options
            .iter()
            .find(|option| &*option.config_id.0 == "model")
            .expect("a model option");
        let SessionConfigKind::Select(select) = &option.kind else {
            panic!("model is not a select");
        };
        let SessionConfigSelectOptions::Ungrouped(choices) = &select.options else {
            panic!("model is grouped");
        };
        let efforts: Vec<_> = choices
            .iter()
            .map(|choice| {
                (
                    &*choice.value.0,
                    uniji_protocol::session_options::default_effort(choice),
                )
            })
            .collect();
        assert_eq!(efforts, [("sonnet", Some("Low")), ("opus", Some("Medium"))]);
    }

    #[test]
    fn a_model_naming_no_default_level_marks_none() {
        let models: Vec<ModelDefinition> = serde_json::from_value(json!([
            {"id":"opus","label":"Opus",
             "thinkingOptions":[{"id":"medium","label":"Medium"},{"id":"high","label":"High"}]},
        ]))
        .expect("models");
        let snapshot = agent(json!({"model": "opus", "thinkingOptionId": "high"}));
        assert_eq!(
            default_choice(&config_options(&snapshot, &models), "thinking"),
            Vec::<String>::new()
        );
    }

    fn recommended_choice(options: &[SessionConfigOption]) -> Vec<String> {
        let option = options
            .iter()
            .find(|option| &*option.config_id.0 == "thinking")
            .expect("a thinking option");
        let SessionConfigKind::Select(select) = &option.kind else {
            panic!("thinking is not a select");
        };
        let SessionConfigSelectOptions::Ungrouped(choices) = &select.options else {
            panic!("thinking is grouped");
        };
        choices
            .iter()
            .filter(|choice| uniji_protocol::session_options::is_recommended(choice))
            .map(|choice| choice.value.0.to_string())
            .collect()
    }

    fn claude_levels(id: &str) -> Vec<ModelDefinition> {
        serde_json::from_value(json!([
            {"id": id, "label": id, "thinkingOptions": [
                {"id":"low","label":"Low"},{"id":"medium","label":"Medium"},
                {"id":"high","label":"High"},{"id":"xhigh","label":"Extra High"},
                {"id":"max","label":"Max"}]},
        ]))
        .expect("models")
    }

    #[test]
    fn a_listed_model_gets_the_recommended_mark_paseo_does_not_send() {
        let models = claude_levels("claude-fable-5-1");
        let snapshot = agent(json!({"model": "claude-fable-5-1", "thinkingOptionId": "medium"}));
        let options = config_options(&snapshot, &models);
        assert_eq!(recommended_choice(&options), ["high"]);
        assert_eq!(current(&options, "thinking"), "medium");

        let catalog = Catalog {
            models,
            ..Catalog::default()
        };
        let launch = launch_with(ProfileLaunch::default(), &[], &catalog);
        assert_eq!(recommended_choice(&preview(&launch, &catalog)), ["high"]);
    }

    #[test]
    fn a_model_the_table_does_not_list_gets_no_recommended_mark() {
        let models = claude_levels("claude-opus-5");
        let snapshot = agent(json!({"model": "claude-opus-5"}));
        assert_eq!(
            recommended_choice(&config_options(&snapshot, &models)),
            Vec::<String>::new()
        );
    }

    fn starting(id: &str, value: &str) -> InitialSessionConfigOption {
        InitialSessionConfigOption::new(id, SessionConfigOptionValue::id(value))
    }

    #[test]
    fn a_draft_starts_at_the_providers_defaults() {
        let launch = launch_with(ProfileLaunch::default(), &[], &catalog());
        let options = preview(&launch, &catalog());
        assert_eq!(current(&options, "mode"), "plan");
        assert_eq!(current(&options, "model"), "opus");
        assert_eq!(current(&options, "thinking"), "medium");
    }

    #[test]
    fn starting_values_apply_in_order_and_a_model_resets_its_thinking() {
        let values = [
            starting("thinking", "high"),
            starting("model", "sonnet"),
            starting("thinking", "low"),
        ];
        let launch = launch_with(ProfileLaunch::default(), &values, &catalog());
        assert_eq!(launch.model.as_deref(), Some("sonnet"));
        assert_eq!(launch.thinking_option_id.as_deref(), Some("low"));

        let stale = launch_with(
            ProfileLaunch::default(),
            &[starting("thinking", "high"), starting("model", "sonnet")],
            &catalog(),
        );
        assert_eq!(stale.thinking_option_id, None, "high is not sonnet's");
        assert_eq!(current(&preview(&stale, &catalog()), "thinking"), "low");
    }

    #[test]
    fn a_profile_model_the_catalog_does_not_list_is_still_current() {
        let launch = ProfileLaunch {
            model: Some("ghost".to_string()),
            ..ProfileLaunch::default()
        };
        assert_eq!(current(&preview(&launch, &catalog()), "model"), "ghost");
    }

    fn model_groups(ids: &[&str]) -> Vec<(String, Vec<String>)> {
        let models: Vec<ModelDefinition> = ids
            .iter()
            .map(|id| serde_json::from_value(json!({"id": id, "label": id})).expect("model"))
            .collect();
        let launch = ProfileLaunch {
            model: Some(ids[0].to_string()),
            ..ProfileLaunch::default()
        };
        let options = preview(
            &launch,
            &Catalog {
                models,
                ..Catalog::default()
            },
        );
        let option = options
            .iter()
            .find(|option| &*option.config_id.0 == MODEL)
            .expect("a model select");
        let SessionConfigKind::Select(select) = &option.kind else {
            panic!("model is not a select");
        };
        let ids = |choices: &[SessionConfigSelectOption]| {
            choices.iter().map(|c| c.value.0.to_string()).collect()
        };
        match &select.options {
            SessionConfigSelectOptions::Ungrouped(choices) => vec![(String::new(), ids(choices))],
            SessionConfigSelectOptions::Grouped(groups) => groups
                .iter()
                .map(|group| (group.name.clone(), ids(&group.options)))
                .collect(),
            _ => panic!("an unknown options shape"),
        }
    }

    #[test]
    fn the_newest_claude_of_each_family_is_a_stop() {
        let groups = model_groups(&[
            "claude-opus-5-5",
            "claude-opus-5",
            "claude-fable-5-1",
            "claude-fable-5",
            "claude-opus-4-8[1m]",
            "claude-opus-4-8",
            "claude-sonnet-5-5",
            "claude-sonnet-5",
            "claude-sonnet-5[1m]",
            "claude-opus-4-7[1m]",
            "claude-opus-4-7",
            "claude-opus-4-6[1m]",
            "claude-opus-4-6",
            "claude-sonnet-4-6[1m]",
            "claude-sonnet-4-6",
            "claude-haiku-4-5",
            "Opus",
        ]);
        assert_eq!(
            groups,
            [
                (
                    "Current".to_string(),
                    vec![
                        "claude-haiku-4-5".to_string(),
                        "claude-sonnet-5-5".to_string(),
                        "claude-opus-5-5".to_string(),
                        "claude-fable-5-1".to_string(),
                    ]
                ),
                (
                    "Older".to_string(),
                    [
                        "Opus",
                        "claude-opus-5",
                        "claude-fable-5",
                        "claude-opus-4-8[1m]",
                        "claude-opus-4-8",
                        "claude-sonnet-5",
                        "claude-sonnet-5[1m]",
                        "claude-opus-4-7[1m]",
                        "claude-opus-4-7",
                        "claude-opus-4-6[1m]",
                        "claude-opus-4-6",
                        "claude-sonnet-4-6[1m]",
                        "claude-sonnet-4-6",
                    ]
                    .map(String::from)
                    .to_vec()
                ),
            ]
        );
    }

    #[test]
    fn a_catalogue_of_two_ranked_families_is_a_ladder() {
        let models: Vec<ModelDefinition> = serde_json::from_value(json!([
            {"id":"claude-opus-5-5","label":"Opus 5.5"},
            {"id":"claude-sonnet-5-5","label":"Sonnet 5.5"},
            {"id":"claude-haiku-4-5","label":"Haiku 4.5"},
            {"id":"claude-opus-5","label":"Opus 5"},
        ]))
        .expect("models");
        let launch = ProfileLaunch {
            model: Some("claude-sonnet-5-5".to_string()),
            ..ProfileLaunch::default()
        };
        let options = preview(
            &launch,
            &Catalog {
                models,
                ..Catalog::default()
            },
        );
        let option = options
            .iter()
            .find(|option| &*option.config_id.0 == MODEL)
            .expect("a model select");
        let SessionConfigKind::Select(select) = &option.kind else {
            panic!("model is not a select");
        };
        let SessionConfigSelectOptions::Grouped(groups) = &select.options else {
            panic!(
                "a ladder with older models is grouped: {:?}",
                select.options
            );
        };
        let stops: Vec<_> = groups[0]
            .options
            .iter()
            .map(|c| (&*c.value.0, uniji_protocol::session_options::ladder_stop(c)))
            .collect();
        assert_eq!(
            stops,
            [
                ("claude-haiku-4-5", Some("Haiku")),
                ("claude-sonnet-5-5", Some("Sonnet")),
                ("claude-opus-5-5", Some("Opus")),
            ]
        );
        assert!(
            groups[0]
                .options
                .iter()
                .any(uniji_protocol::session_options::is_default)
        );
        assert_eq!(&*select.current_value.0, "claude-sonnet-5-5");
    }

    #[test]
    fn a_pi_model_list_reaches_clients_by_provider() {
        let models: Vec<ModelDefinition> =
            serde_json::from_str(uniji_server::testing::PI_MODELS_TIERED).expect("models");
        let launch = ProfileLaunch {
            model: Some("openai-codex/gpt-6.1-sol".to_string()),
            ..ProfileLaunch::default()
        };
        let options = preview(
            &launch,
            &Catalog {
                models,
                ..Catalog::default()
            },
        );
        let option = options
            .iter()
            .find(|option| &*option.config_id.0 == MODEL)
            .expect("a model select");
        let SessionConfigKind::Select(select) = &option.kind else {
            panic!("model is not a select");
        };
        let SessionConfigSelectOptions::Grouped(groups) = &select.options else {
            panic!("grouped by provider: {:?}", select.options);
        };
        let ids: Vec<_> = groups.iter().map(|group| &*group.group_id.0).collect();
        assert_eq!(
            ids,
            [
                "openai-codex",
                "claude-agent-sdk",
                "llama.cpp",
                "llama-local"
            ]
        );
        assert_eq!(&*select.current_value.0, "openai-codex/gpt-6.1-sol");
    }

    #[test]
    fn a_codex_family_climbs_by_rank() {
        let groups = model_groups(&[
            "gpt-6-astra",
            "gpt-6-sol",
            "gpt-6-luna",
            "gpt-5.6-sol",
            "gpt-5.6-terra",
            "gpt-5.6-luna",
            "gpt-5.5",
        ]);
        assert_eq!(
            groups,
            [
                (
                    "Current".to_string(),
                    ["gpt-6-luna", "gpt-5.6-terra", "gpt-6-sol", "gpt-6-astra"]
                        .map(String::from)
                        .to_vec()
                ),
                (
                    "Older".to_string(),
                    ["gpt-5.5", "gpt-5.6-sol", "gpt-5.6-luna"]
                        .map(String::from)
                        .to_vec()
                ),
            ]
        );
    }

    #[test]
    fn a_list_with_nothing_older_stays_flat() {
        assert_eq!(
            model_groups(&["opus", "sonnet", "Default"]),
            [(
                String::new(),
                vec![
                    "opus".to_string(),
                    "sonnet".to_string(),
                    "Default".to_string()
                ]
            )]
        );
    }

    #[test]
    fn a_starting_value_the_preview_does_not_list_is_dropped() {
        let launch = launch_with(
            ProfileLaunch::default(),
            &[starting("model", "gpt-9"), starting("nonsense", "x")],
            &catalog(),
        );
        assert_eq!(launch.model, None);
        assert_eq!(current(&preview(&launch, &catalog()), "model"), "opus");
    }

    #[test]
    fn a_feature_starts_at_a_listed_value_only() {
        let mut catalog = catalog();
        catalog.features = serde_json::from_value(json!([
            {"type":"toggle","id":"fast","label":"Fast","value":false},
        ]))
        .expect("features");
        let launch = launch_with(
            ProfileLaunch::default(),
            &[
                InitialSessionConfigOption::new(
                    "feature:fast",
                    SessionConfigOptionValue::boolean(true),
                ),
                starting("feature:fast", "yes"),
            ],
            &catalog,
        );
        assert_eq!(
            launch.feature_values,
            Some(serde_json::Map::from_iter([(
                "fast".to_string(),
                json!(true)
            )]))
        );
        let options = preview(&launch, &catalog);
        let fast = options
            .iter()
            .find(|option| &*option.config_id.0 == "feature:fast")
            .expect("fast");
        assert_eq!(
            fast.kind,
            SessionConfigKind::Boolean(uniji_protocol::session_options::SessionConfigBoolean::new(
                true
            ))
        );
    }

    fn providers() -> Vec<AdvertisedAgent> {
        let entries: Vec<ProviderEntry> = serde_json::from_value(json!([
            {"provider":"claude","status":"ready","enabled":true},
            {"provider":"codex","status":"loading"},
            {"provider":"gemini","status":"unavailable","enabled":false},
            {"provider":"pi","status":"ready","enabled":false},
            {"provider":"omp","status":"error"},
        ]))
        .expect("entries");
        adapters(&entries)
    }

    #[test]
    fn every_enabled_provider_is_advertised_in_paseo_order_with_its_availability() {
        let read: Vec<_> = providers()
            .into_iter()
            .map(|adapter| (adapter.name, adapter.available, adapter.remedy.is_some()))
            .collect();
        assert_eq!(
            read,
            [
                ("claude".to_string(), true, false),
                ("codex".to_string(), true, false),
                ("omp".to_string(), false, true),
            ]
        );
    }

    #[test]
    fn a_provider_label_is_advertised_and_an_unlabelled_provider_carries_none() {
        let entries: Vec<ProviderEntry> = serde_json::from_value(json!([
            {"provider":"claude","status":"ready","label":"Claude Code"},
            {"provider":"codex","status":"ready"},
        ]))
        .expect("entries");
        let read: Vec<_> = adapters(&entries)
            .into_iter()
            .map(|adapter| (adapter.name, adapter.label))
            .collect();
        assert_eq!(
            read,
            [
                ("claude".to_string(), Some("Claude Code".to_string())),
                ("codex".to_string(), None),
            ]
        );
    }

    #[test]
    fn each_known_unusable_status_carries_a_remedy_and_an_unknown_one_none() {
        let entries: Vec<ProviderEntry> = serde_json::from_value(json!([
            {"provider":"claude","status":"unavailable"},
            {"provider":"codex","status":"error"},
            {"provider":"pi","status":"migrating"},
        ]))
        .expect("entries");
        let read: Vec<_> = adapters(&entries)
            .into_iter()
            .map(|adapter| (adapter.available, adapter.remedy))
            .collect();
        assert_eq!(
            read,
            [
                (false, Some("Install claude on the Paseo host".to_string())),
                (
                    false,
                    Some("Paseo could not load codex; check it in Paseo's settings".to_string())
                ),
                (false, None),
            ]
        );
    }

    #[test]
    fn an_absent_adapter_is_the_first_runnable_provider() {
        let mut adapters = providers();
        adapters.rotate_right(1);
        assert_eq!(adapters[0].name, "omp");
        assert_eq!(provider_for(None, &adapters).expect("default"), "claude");
        assert_eq!(
            provider_for(None, &adapters[..1])
                .expect_err("none runs")
                .code,
            RpcError::agent_unavailable("").code
        );
    }

    #[test]
    fn no_adapter_to_run_and_an_unknown_one_name_their_reasons() {
        let none = provider_for(None, &[]).expect_err("none");
        assert_eq!(none.reason(), Some("noProvider"));

        let unknown = provider_for(Some("nope"), &providers()).expect_err("unknown");
        assert_eq!(unknown.reason(), Some("unknownAgent"));
        assert_eq!(unknown.data.expect("data")["name"], "nope");
    }

    #[test]
    fn a_named_unavailable_adapter_is_refused_with_its_remedy() {
        let refused = provider_for(Some("omp"), &providers()).expect_err("cannot run");
        assert_eq!(refused.code, RpcError::agent_unavailable("").code);
        assert_eq!(refused.reason(), Some("cannotRun"));
        assert!(
            refused.message.contains("Paseo could not load omp"),
            "{}",
            refused.message
        );
    }

    #[test]
    fn an_absent_adapter_is_the_first_provider_and_an_unknown_one_is_refused() {
        let adapters = providers();
        assert_eq!(provider_for(None, &adapters).expect("default"), "claude");
        assert_eq!(
            provider_for(Some("codex"), &adapters).expect("named"),
            "codex"
        );
        assert_eq!(
            provider_for(Some("pi"), &adapters)
                .expect_err("disabled")
                .code,
            RpcError::invalid_params("").code
        );
        assert_eq!(
            provider_for(None, &[]).expect_err("none").code,
            RpcError::agent_unavailable("").code
        );
    }

    fn profiles() -> Vec<AgentProfile> {
        serde_json::from_value(json!([
            {"id":"p0","name":"Codex","provider":"codex","modeId":"full"},
            {"id":"p1","name":"Opus","icon":"brain","provider":"claude",
             "model":"claude-opus-5-5","modeId":"bypassPermissions",
             "thinkingOptionId":"medium","featureValues":{"fast_mode":false}},
            {"id":"p2","name":"Plan","provider":"claude","modeId":"plan"},
        ]))
        .expect("profiles")
    }

    #[test]
    fn a_created_agent_without_a_profile_carries_only_its_provider_and_cwd() {
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!([
            create_agent(
                "pi",
                Path::new("/w/uniji"),
                &profile_launch("pi", &profiles())
            ),
            create_agent(
                "codex",
                Path::new("/w/uniji"),
                &profile_launch("codex", &[])
            ),
        ]);
    }

    #[test]
    fn a_created_agent_takes_the_first_profile_for_its_provider() {
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!([
            create_agent(
                "claude",
                Path::new("/w/uniji"),
                &profile_launch("claude", &profiles())
            ),
            create_agent(
                "codex",
                Path::new("/w/uniji"),
                &profile_launch("codex", &profiles())
            ),
        ]);
    }

    fn text(text: &str) -> PaseoPrompt {
        PaseoPrompt {
            text: text.to_string(),
            ..PaseoPrompt::default()
        }
    }

    fn uploaded() -> Value {
        json!({
            "type": "uploaded_file", "id": "u1", "fileName": "a.pdf",
            "mimeType": "application/pdf", "size": 3,
            "path": "/h/.paseo/uploads/upload_x/a.pdf",
        })
    }

    fn held(id: &str) -> Option<Value> {
        (id == "u1").then(uploaded)
    }

    #[test]
    fn a_sent_message_is_named_by_boot_and_count() {
        assert_eq!(message_id(7, 3), "uniji-7-3");
    }

    #[test]
    fn a_message_carries_the_id_paseo_titles_a_new_agent_from() {
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(send_message("a1", &text("hi"), None, "uniji-1-1"));
        assert_eq!(
            send_message("a1", &text("hi"), Some("steer"), "uniji-1-2")["activeTurnBehavior"],
            "steer"
        );
    }

    #[test]
    fn an_image_block_goes_to_images() {
        let prompt = paseo_prompt(
            &[
                ContentBlock::from("what is this?"),
                ContentBlock::Image(ImageContent::new("AAAA", "image/webp")),
            ],
            held,
        )
        .expect("maps");
        let message = send_message("a1", &prompt, None, "uniji-1-1");
        assert_eq!(message["text"], "what is this?");
        assert_eq!(
            message["images"],
            json!([{"data": "AAAA", "mimeType": "image/webp"}])
        );
        assert_eq!(message.get("attachments"), None);
    }

    #[test]
    fn an_uploaded_link_goes_to_attachments() {
        let prompt = paseo_prompt(
            &[ContentBlock::ResourceLink(ResourceLink::new(
                "a.pdf",
                upload_uri("u1"),
            ))],
            held,
        )
        .expect("maps");
        let message = send_message("a1", &prompt, None, "uniji-1-1");
        assert_eq!(message["attachments"], json!([uploaded()]));
        assert_eq!(message["text"], "");
    }

    #[test]
    fn an_unknown_upload_is_refused() {
        let refused = paseo_prompt(
            &[ContentBlock::ResourceLink(ResourceLink::new(
                "a.pdf",
                upload_uri("gone"),
            ))],
            held,
        );
        assert_eq!(refused.expect_err("not held").reason(), Some("uploadGone"));
    }

    #[test]
    fn a_foreign_link_is_appended_to_the_text() {
        let prompt = paseo_prompt(
            &[
                ContentBlock::from("read this"),
                ContentBlock::ResourceLink(ResourceLink::new("spec", "https://example.com/spec")),
            ],
            held,
        )
        .expect("maps");
        assert_eq!(prompt.text, "read this\n\nspec: https://example.com/spec");
    }

    #[test]
    fn an_image_paseo_would_drop_is_refused() {
        let refused = paseo_prompt(
            &[ContentBlock::Image(ImageContent::new("AAAA", "image/heic"))],
            held,
        );
        assert!(refused.is_err());
    }

    #[test]
    fn every_session_takes_images_and_nothing_else() {
        let capabilities = prompt_capabilities();
        assert!(capabilities.image.is_some());
        assert!(capabilities.audio.is_none());
        assert!(capabilities.embedded_context.is_none());
    }

    #[test]
    fn a_permission_without_actions_offers_allow_and_deny() {
        let request: PermissionRequest = serde_json::from_value(json!({
            "id": "p1", "provider": "claude", "name": "Bash", "kind": "tool",
            "detail": {"type":"shell","command":"ls"},
        }))
        .expect("request");
        let params = permission("a1", &request, None);
        assert_eq!(params.options.len(), 2);
        assert_eq!(
            permission_response(&request, "deny"),
            Some(json!({"behavior":"deny"}))
        );
    }

    fn subject(params: &PermissionRequestedNotification) -> Value {
        serde_json::to_value(&params.subject).expect("serialises")
    }

    #[test]
    fn a_shell_permission_is_a_command_subject() {
        let request: PermissionRequest = serde_json::from_value(json!({
            "id": "p1", "provider": "claude", "name": "Bash", "kind": "tool",
            "description": "Delete the demo directory",
            "detail": {"type":"shell","command":"rm -rf /tmp/demo"},
        }))
        .expect("request");
        let params = permission("a1", &request, Some(Path::new("/repo")));
        assert_eq!(params.title, "rm -rf /tmp/demo");
        assert_eq!(
            params.description.as_deref(),
            Some("Delete the demo directory")
        );
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(subject(&params));
    }

    /// The 2026-10-25 probe's shape: Codex quotes the script for `/bin/zsh -lc`, and Paseo
    /// drops only the edge quotes from `detail.command`.
    #[test]
    fn a_codex_command_reaches_the_card_unquoted() {
        let script =
            r#"uniji paseo --probe "a b"; echo "EXIT=$?"; rm -rf /tmp/uniji-probe; echo done"#;
        let paseo = r#"uniji paseo --probe \"a b\"; echo \"EXIT="'$?'"\"; rm -rf /tmp/uniji-probe; echo done"#;
        let raw = format!("/bin/zsh -lc \"{paseo}\"");
        let request: PermissionRequest = serde_json::from_value(json!({
            "id": "p1", "provider": "codex", "name": "CodexBash", "kind": "tool",
            "title": format!("Run command: {raw}"),
            "input": {"command": raw, "cwd": "/repo"},
            "detail": {"type":"shell","command":paseo,"cwd":"/repo"},
        }))
        .expect("request");
        let params = permission("a1", &request, None);
        assert_eq!(params.title, script);
        assert_eq!(subject(&params)["command"], script);
    }

    #[test]
    fn a_command_paseo_did_not_unwrap_is_left_as_sent() {
        let command = "bash -c 'echo hi'";
        let request: PermissionRequest = serde_json::from_value(json!({
            "id": "p1", "provider": "claude", "name": "Bash", "kind": "tool",
            "input": {"command": command},
            "detail": {"type":"shell","command":command},
        }))
        .expect("request");
        let params = permission("a1", &request, Some(Path::new("/repo")));
        assert_eq!(subject(&params)["command"], command);
    }

    #[test]
    fn a_shell_permission_takes_its_own_cwd_over_the_sessions() {
        let request: PermissionRequest = serde_json::from_value(json!({
            "id": "p1", "provider": "codex", "name": "CodexBash", "kind": "tool",
            "detail": {"type":"shell","command":"ls","cwd":"/elsewhere"},
        }))
        .expect("request");
        let params = permission("a1", &request, Some(Path::new("/repo")));
        assert_eq!(subject(&params)["cwd"], "/elsewhere");
    }

    #[test]
    fn a_shell_permission_with_no_cwd_is_an_execute_call() {
        let request: PermissionRequest = serde_json::from_value(json!({
            "id": "p1", "provider": "claude", "name": "Bash", "kind": "tool",
            "detail": {"type":"shell","command":"ls"},
        }))
        .expect("request");
        let params = permission("a1", &request, None);
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(subject(&params));
    }

    #[test]
    fn an_edit_permission_is_a_tool_call_subject_with_its_diff() {
        let request: PermissionRequest = serde_json::from_value(json!({
            "id": "p1", "provider": "claude", "name": "Edit", "kind": "edit",
            "detail": {"type":"edit","filePath":"src/lib.rs","oldString":"a\n","newString":"b\n"},
        }))
        .expect("request");
        let params = permission("a1", &request, Some(Path::new("/repo")));
        assert_eq!(params.title, "Edit src/lib.rs");
        let call = &subject(&params)["toolCall"];
        assert_eq!(call["kind"], "edit");
        assert_eq!(call["locations"], json!([{"path": "/repo/src/lib.rs"}]));
        assert_eq!(call["content"][0]["type"], "diff");
        assert_eq!(call["content"][0]["changes"][0]["path"], "/repo/src/lib.rs");
    }

    #[test]
    fn a_permission_naming_its_call_takes_that_calls_id_and_keeps_its_diff() {
        let request: PermissionRequest = serde_json::from_value(json!({
            "id": "p1", "provider": "claude", "name": "Edit", "kind": "edit",
            "detail": {"type":"edit","filePath":"src/lib.rs","oldString":"a\n","newString":"b\n"},
            "metadata": {"toolUseId": "toolu_01"},
        }))
        .expect("request");
        let params = permission("a1", &request, Some(Path::new("/repo")));
        let call = &subject(&params)["toolCall"];
        assert_eq!(call["toolCallId"], "toolu_01");
        assert_eq!(call["locations"], json!([{"path": "/repo/src/lib.rs"}]));
        assert_eq!(call["content"][0]["type"], "diff");
    }

    #[test]
    fn a_write_permission_is_an_edit_call() {
        let request: PermissionRequest = serde_json::from_value(json!({
            "id": "p1", "provider": "claude", "name": "Write", "kind": "edit",
            "detail": {"type":"write","filePath":"/repo/a.txt","content":"a\n"},
        }))
        .expect("request");
        let params = permission("a1", &request, None);
        assert_eq!(params.title, "Write /repo/a.txt");
        assert_eq!(subject(&params)["toolCall"]["kind"], "edit");
    }

    #[test]
    fn a_permission_of_no_known_shape_keeps_its_name_and_carries_no_subject() {
        let request: PermissionRequest = serde_json::from_value(json!({
            "id": "p1", "provider": "claude", "name": "WebFetch", "kind": "tool",
        }))
        .expect("request");
        let params = permission("a1", &request, None);
        assert_eq!(params.title, "WebFetch");
        assert_eq!(params.subject, None);
    }

    #[test]
    fn actions_map_to_options_by_behavior() {
        let request: PermissionRequest = serde_json::from_value(json!({
            "id": "p1", "provider": "codex", "name": "CodexBash", "kind": "tool",
            "actions": [
                {"id": "yes", "label": "Yes", "behavior": "allow"},
                {"id": "no", "label": "No", "behavior": "deny"},
            ],
        }))
        .expect("request");
        let kinds: Vec<_> = permission("a1", &request, None)
            .options
            .into_iter()
            .map(|option| (option.option_id.to_string(), option.kind))
            .collect();
        assert_eq!(
            kinds,
            [
                ("yes".to_string(), v2::PermissionOptionKind::AllowOnce),
                ("no".to_string(), v2::PermissionOptionKind::RejectOnce),
            ]
        );
    }

    fn claude_input() -> Value {
        json!({"questions": [
            {"question": "Which store should back the cache?", "header": "Store",
             "options": [{"label": "Postgres", "description": "Shared"}, {"label": "SQLite"}],
             "multiSelect": false, "allowOther": true},
            {"question": "Which targets ship first?", "header": "Targets",
             "options": [{"label": "iOS"}, {"label": "macOS, iPadOS"}, {"label": "watchOS"}],
             "multiSelect": true, "allowOther": true},
            {"question": "Anything else?", "header": "Note",
             "options": [{"label": "No"}], "multiSelect": false, "allowOther": true},
        ]})
    }

    fn claude_question() -> PermissionRequest {
        serde_json::from_value(json!({
            "id": "permission-q", "provider": "claude", "name": "AskUserQuestion", "kind": "question",
            "title": "Which store should back the cache?", "description": "Postgres / SQLite",
            "input": claude_input(), "metadata": {"toolUseId": "toolu_01"},
        }))
        .expect("request")
    }

    fn form(request: &PermissionRequest) -> ElicitationSchema {
        question(request).expect("a question").0
    }

    fn claude_reply(response: &CreateElicitationResponse) -> Value {
        let request = claude_question();
        question_response(&request, &form(&request), response)
    }

    fn accept(content: Value) -> CreateElicitationResponse {
        let mut response = json!({"action": "accept"});
        response["content"] = content;
        serde_json::from_value(response).expect("an ACP response")
    }

    fn decline() -> CreateElicitationResponse {
        CreateElicitationResponse::new(ElicitationAction::Decline)
    }

    fn cancel() -> CreateElicitationResponse {
        CreateElicitationResponse::new(ElicitationAction::Cancel)
    }

    fn content(value: Value) -> IndexMap<String, ElicitationContentValue> {
        serde_json::from_value(value).expect("content")
    }

    #[test]
    fn a_paseo_question_becomes_an_acp_form() {
        let (schema, tool_call) = question(&claude_question()).expect("a question");
        assert_eq!(tool_call.as_deref(), Some("toolu_01"));
        assert_eq!(
            schema
                .properties
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["q1", "q1_other", "q2", "q2_other", "q3", "q3_other"]
        );
        let properties: IndexMap<_, _> = ["q1", "q2", "q1_other"]
            .into_iter()
            .map(|key| (key, &schema.properties[key]))
            .collect();
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(properties);
        assert_eq!(
            free_text_for(&schema.properties["q2_other"]),
            Some("q2"),
            "a companion names the question it answers"
        );
        assert_eq!(
            schema.required,
            Some(vec!["q1".to_string(), "q2".to_string(), "q3".to_string()]),
            "every question is required, and no companion is"
        );
    }

    #[test]
    fn a_question_with_no_options_is_a_plain_string_with_no_companion() {
        let schema = form(&free_text_prompt());
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(schema);
    }

    #[test]
    fn only_a_question_kind_with_readable_questions_is_a_question() {
        let tool: PermissionRequest = serde_json::from_value(json!({
            "id": "p", "name": "Bash", "kind": "tool", "input": claude_input(),
        }))
        .expect("tool");
        let unreadable: PermissionRequest = serde_json::from_value(json!({
            "id": "p", "name": "AskUserQuestion", "kind": "question",
            "input": {"questions": [{"header": "No text"}]},
        }))
        .expect("question");
        assert_eq!(question(&tool), None);
        assert_eq!(question(&unreadable), None);
    }

    #[test]
    fn answers_go_back_as_the_paseo_question_card_sends_them() {
        let response = accept(json!({
            "q1_other": " DuckDB ",
            "q2": ["iOS", "macOS, iPadOS"],
            "q3": "No",
        }));
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(claude_reply(&response));
    }

    #[test]
    fn typed_text_joins_multi_select_picks_and_replaces_a_single_pick() {
        let response = accept(json!({
            "q1": "SQLite", "q1_other": "DuckDB",
            "q2": ["watchOS"], "q2_other": "visionOS",
        }));
        assert_eq!(
            claude_reply(&response)["updatedInput"]["answers"],
            json!({"Store": "DuckDB", "Targets": "watchOS, visionOS"})
        );
    }

    #[test]
    fn declining_claude_dismisses_and_cancelling_denies() {
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!([claude_reply(&decline()), claude_reply(&cancel())]);
    }

    #[test]
    fn declining_another_provider_dismisses_as_the_paseo_card_does() {
        let mut request = claude_question();
        request.name = "request_user_input".into();
        let schema = form(&request);
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(question_response(&request, &schema, &decline()));
    }

    /// Captured from a gpt-6-luna Codex agent on Paseo 0.13.0-beta.1, 2026-10-25.
    fn codex_async_question() -> PermissionRequest {
        serde_json::from_value(json!({
            "id": "permission-call_292c76f73e0b43308025725e1253d673", "provider": "codex",
            "name": "request_user_input_async", "kind": "question", "title": "Question",
            "input": {"questions": [
                {"id": "0", "header": "Question 1", "question": "Probe color",
                 "options": [{"label": "red"}, {"label": "blue"}], "isOther": true},
            ]},
        }))
        .expect("request")
    }

    /// Captured from the same agent with Paseo's `plan_mode` on, 2026-10-25.
    fn codex_question() -> PermissionRequest {
        let questions = json!([
            {"id": "size", "header": "Size", "question": "Which size should the probe report?",
             "options": [{"label": "small", "description": "Report small."},
                         {"label": "large", "description": "Report large."}],
             "isOther": true},
        ]);
        serde_json::from_value(json!({
            "id": "permission-call_33d970643a964c08943f8f5fae8b8c6a", "provider": "codex",
            "name": "request_user_input", "kind": "question", "title": "Question",
            "detail": {"type": "plain_text", "icon": "brain",
                       "text": "Size: Which size should the probe report?\nOptions: small, large"},
            "input": {"questions": questions},
            "metadata": {"itemId": "call_33d970643a964c08943f8f5fae8b8c6a",
                         "threadId": "01a174d8-ff42-7200-b41d-5550c0311618",
                         "turnId": "01a174da-0e45-7101-af20-3ee186aca2b9",
                         "questions": questions},
        }))
        .expect("request")
    }

    #[test]
    fn a_codex_async_question_is_a_form_with_no_tool_call() {
        let request = codex_async_question();
        let (schema, tool_call) = question(&request).expect("a question");
        assert_eq!(tool_call, None, "Paseo sends the async question no itemId");
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(schema);
        assert_eq!(
            question_response(&request, &schema, &accept(json!({"q1": "blue"})))["updatedInput"]["answers"],
            json!({"Question 1": "blue"}),
            "Paseo reads an async answer under `Question <n>`"
        );
    }

    #[test]
    fn a_codex_question_names_its_call_and_answers_under_its_header() {
        let request = codex_question();
        let (schema, tool_call) = question(&request).expect("a question");
        assert_eq!(
            tool_call.as_deref(),
            Some("call_33d970643a964c08943f8f5fae8b8c6a")
        );
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(schema.properties["q1"]);
        assert_eq!(
            question_response(&request, &schema, &accept(json!({"q1": "large"})))["updatedInput"]["answers"],
            json!({"Size": "large"})
        );
    }

    fn free_text_prompt() -> PermissionRequest {
        serde_json::from_value(json!({
            "id": "p", "provider": "pi", "name": "input", "kind": "question",
            "input": {"questions": [
                {"question": "Commit message?", "header": "Message", "options": [],
                 "allowEmpty": true},
            ]},
        }))
        .expect("request")
    }

    #[test]
    fn an_allow_empty_question_is_optional_and_declines_as_an_empty_answer() {
        let request = free_text_prompt();
        let schema = form(&request);
        assert_eq!(schema.required, None);
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(question_response(&request, &schema, &decline()));
        assert_eq!(
            question_response(&request, &schema, &accept(json!({})))["updatedInput"]["answers"],
            json!({"Message": ""})
        );
    }

    #[test]
    fn a_required_question_left_empty_is_named() {
        let schema = form(&claude_question());
        let partial = content(json!({"q1": "SQLite", "q2_other": "  "}));
        assert_eq!(unanswered_required(&schema, &partial), Some("q2"));
        let whole = content(json!({"q1": "SQLite", "q2_other": "visionOS", "q3": "No"}));
        assert_eq!(unanswered_required(&schema, &whole), None);
        assert_eq!(
            unanswered_required(&form(&free_text_prompt()), &IndexMap::new()),
            None
        );
    }

    #[test]
    fn an_outside_answer_reads_back_as_accept() {
        let schema = form(&claude_question());
        let from_the_card = json!({"behavior": "allow", "updatedInput": {
            "questions": [],
            "answers": {"Store": "Postgres"},
        }});
        assert_eq!(
            question_outcome(&schema, &from_the_card),
            accept(json!({"q1": "Postgres"}))
        );
        let picked_and_typed = json!({"behavior": "allow", "updatedInput": {
            "answers": {"Store": "SQLite", "Targets": "macOS, iPadOS, iOS, Android"},
        }});
        assert_eq!(
            question_outcome(&schema, &picked_and_typed),
            accept(json!({
                "q1": "SQLite",
                "q2": ["macOS, iPadOS", "iOS"],
                "q2_other": "Android",
            }))
        );
        let by_question_text = json!({"behavior": "allow", "updatedInput": {
            "answers": {"Which store should back the cache?": "Redis"},
        }});
        assert_eq!(
            question_outcome(&schema, &by_question_text),
            accept(json!({"q1_other": "Redis"}))
        );
    }

    #[test]
    fn an_outside_resolution_with_no_answer_reads_back_as_decline_or_cancel() {
        let schema = form(&claude_question());
        assert_eq!(
            question_outcome(
                &schema,
                &json!({"behavior": "allow", "updatedInput": {"answers": {}}})
            ),
            decline()
        );
        assert_eq!(
            question_outcome(
                &schema,
                &json!({"behavior": "deny", "message": "Dismissed by user"})
            ),
            cancel()
        );
        assert_eq!(question_outcome(&schema, &Value::Null), cancel());
    }

    #[test]
    fn a_plain_string_question_reads_back_under_its_own_property() {
        let schema = form(&free_text_prompt());
        let resolution = json!({"behavior": "allow", "updatedInput": {
            "answers": {"Message": "fix the fold"},
        }});
        assert_eq!(
            question_outcome(&schema, &resolution),
            accept(json!({"q1": "fix the fold"}))
        );
    }

    fn projects(roots: &[&str]) -> Vec<Project> {
        roots
            .iter()
            .map(|root| {
                serde_json::from_value(json!({ "projectRootPath": root })).expect("project")
            })
            .collect()
    }

    fn explored(value: Value) -> ExplorerDirectory {
        serde_json::from_value(value).expect("directory")
    }

    #[test]
    fn a_worktree_is_named_by_its_main_repository() {
        let status =
            |value: Value| -> CheckoutStatus { serde_json::from_value(value).expect("status") };
        let worktree = status(json!({
            "isGit": true, "repoRoot": "/w/.worktrees/fix-build", "mainRepoRoot": "/w/uniji",
        }));
        assert_eq!(repo(&worktree).as_deref(), Some("uniji"));
        let unlinked = status(json!({"isGit": true, "repoRoot": "/w/uniji", "mainRepoRoot": null}));
        assert_eq!(repo(&unlinked).as_deref(), Some("uniji"));
        let plain = status(json!({"isGit": false, "repoRoot": null}));
        assert_eq!(repo(&plain), None);
    }

    #[test]
    fn a_path_is_listed_under_its_innermost_project() {
        let known = projects(&["/w", "/w/uniji", "/elsewhere"]);
        assert_eq!(
            project_root(&known, Path::new("/w/uniji/crates")),
            Some(Path::new("/w/uniji"))
        );
        assert_eq!(
            project_root(&known, Path::new("/w/other")),
            Some(Path::new("/w"))
        );
        assert_eq!(project_root(&known, Path::new("/wide")), None);
        assert_eq!(project_root(&known, Path::new("uniji")), None);
    }

    #[test]
    fn the_root_set_is_paseos_projects_sorted_once_each() {
        let listing = root_set(&projects(&["/w/uniji", "/a/notes", "/w/uniji"]));
        assert_eq!(listing.path, None);
        assert_eq!(listing.parent, None);
        let paths: Vec<_> = listing
            .entries
            .iter()
            .map(|entry| entry.path.clone())
            .collect();
        assert_eq!(
            paths,
            [PathBuf::from("/a/notes"), PathBuf::from("/w/uniji")]
        );
        assert!(listing.entries.iter().all(|entry| entry.browsable));
    }

    #[test]
    fn a_listing_carries_absolute_paths_directories_first() {
        let root = Path::new("/w/uniji");
        let top = listing(
            root,
            &explored(json!({"path": ".", "entries": [
                {"name": "README.md", "path": "README.md", "kind": "file"},
                {"name": "crates", "path": "crates", "kind": "directory"},
                {"name": "apple", "path": "apple", "kind": "directory"},
            ]})),
        );
        assert_eq!(top.path.as_deref(), Some(root));
        assert_eq!(
            top.parent, None,
            "up from a project's top leaves the project"
        );
        let rows: Vec<_> = top
            .entries
            .iter()
            .map(|entry| (entry.name.as_str(), entry.path.clone(), entry.browsable))
            .collect();
        assert_eq!(
            rows,
            [
                ("apple", root.join("apple"), true),
                ("crates", root.join("crates"), true),
                ("README.md", root.join("README.md"), false),
            ]
        );

        let nested = listing(
            root,
            &explored(json!({"path": "crates/uniji-paseo", "entries": []})),
        );
        assert_eq!(nested.path, Some(root.join("crates/uniji-paseo")));
        assert_eq!(nested.parent, Some(root.join("crates")));
    }

    #[test]
    fn a_fork_launches_with_the_sources_mode_model_thinking_and_features() {
        let source = agent(json!({
            "currentModeId": "plan",
            "runtimeInfo": {"model": "claude-opus-4-7", "thinkingOptionId": "high"},
            "features": [
                {"type": "toggle", "id": "fast", "label": "Fast", "value": true},
                {"type": "select", "id": "tier", "label": "Tier", "value": "max", "options": []},
            ],
        }));

        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(fork_launch(&source));
    }
}
