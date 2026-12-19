//! Reading an agent's declared configuration off ACP, and speaking back to it.
//!
//! Uniji relays this vocabulary rather than owning it — see [`uniji_protocol::session_options`]
//! for what reaches clients. This module is the translation, and the two
//! awkward facts it exists to absorb.
//!
//! ## The SDK drops `config_options`, so the daemon sends `session/new` itself
//!
//! `NewSessionResponse` carries both `modes` and `config_options`, but the
//! SDK's `ActiveSession` — everything `start_session` and `run_until` hand
//! back — keeps only the session id, the modes and `_meta`. There is no
//! accessor for the options and no builder that yields the raw response, so a
//! session created the SDK's way has already lost them by the time the daemon can
//! look.
//!
//! `NewSessionAsDeclared` is the way through: it flattens ACP's own
//! [`NewSessionRequest`], so the bytes on the wire are exactly the request the
//! SDK would have sent, and pairs it with a response type of its own. The
//! request shape stays ACP's; only the decoding of the reply becomes the daemon's.
//!
//! The declaration itself is read by [`uniji_server::config`], which a
//! translator shares; `DeclaredSession` holds it raw for that reading.

use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::v1::schema::{
    ForkSessionRequest, LoadSessionRequest, NewSessionRequest, ResumeSessionRequest,
    SessionModeState, SessionOptionsRequest,
};
use agent_client_protocol::{JsonRpcRequest, JsonRpcResponse};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, Weak};
use uniji_protocol::session_options::InitialSessionConfigOption;
use uniji_protocol::session_options::{
    SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory, SessionConfigOptionValue,
};
pub use uniji_server::config::MODE_CONFIG_ID;
pub(crate) use uniji_server::config::options_from_json;
use uniji_server::config::{Declaration, merge_keeping_unknown_shapes};

/// Each option as the agent sent it, or `None` when one does not read.
pub(crate) fn decode_as_sent(values: &[Value]) -> Option<Vec<SessionConfigOption>> {
    values
        .iter()
        .map(|value| serde_json::from_value(uniji_server::config::v1_to_v2(value)).ok())
        .collect()
}

use crate::client_setup::Handed;
use crate::pre_acp;
use crate::stored::{Acp, StoredConfig};

/// The daemon's `session/new`.
///
/// Flattens ACP's [`NewSessionRequest`] so the request is byte-identical to the
/// one the SDK sends — the daemon is not redefining `session/new`, only declining to
/// let the SDK decode the reply. The `InitializeProxyRequest` in ACP's own
/// proxy protocol is built the same way, for the same reason.
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "session/new", response = DeclaredSession)]
pub(crate) struct NewSessionAsDeclared {
    #[serde(flatten)]
    pub(crate) inner: NewSessionRequest,
}

impl NewSessionAsDeclared {
    #[must_use]
    pub(crate) fn new(cwd: &std::path::Path, handed: Handed) -> Self {
        Self {
            inner: NewSessionRequest::new(cwd)
                .mcp_servers(handed.servers)
                .additional_directories(handed.roots),
        }
    }

    #[must_use]
    pub(crate) fn starting_with(mut self, initial: Vec<v1::InitialSessionConfigOption>) -> Self {
        self.inner = self.inner.config_options(initial);
        self
    }

    #[must_use]
    pub(crate) fn instructed(mut self, system_prompt: Option<v1::SystemPrompt>) -> Self {
        self.inner.system_prompt = system_prompt;
        self
    }
}

/// The daemon's `session/options`, for [`NewSessionAsDeclared`]'s reason: the reply
/// is read per option, so a shape ACP's v1 decoder cannot model survives.
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "session/options", response = DeclaredOptions)]
pub(crate) struct SessionOptionsAsDeclared {
    #[serde(flatten)]
    pub(crate) inner: SessionOptionsRequest,
}

impl SessionOptionsAsDeclared {
    #[must_use]
    pub(crate) fn new(cwd: &std::path::Path, roots: Vec<std::path::PathBuf>) -> Self {
        Self {
            inner: SessionOptionsRequest::new(cwd).additional_directories(roots),
        }
    }
}

/// `session/options`' reply: what a session in that directory would start with.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonRpcResponse)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeclaredOptions {
    #[serde(default)]
    pub(crate) config_options: Option<Vec<Value>>,
}

impl DeclaredOptions {
    #[must_use]
    pub(crate) fn options(&self) -> Vec<SessionConfigOption> {
        options_from_json(self.config_options.as_deref().unwrap_or_default())
    }
}

/// A client's starting values as `session/new`'s `config_options`.
///
/// Mapped from the client's presentation to the agent's declaration against
/// `declared`, each value on top of the ones before it, as sequential
/// `session/set_config_option` calls would have seen them. A value of a type
/// ACP's initial options cannot carry is left out: an agent refuses it on
/// `session/set_config_option` too.
#[must_use]
pub(crate) fn initial_options(
    declared: &[SessionConfigOption],
    starting: &[InitialSessionConfigOption],
) -> Vec<v1::InitialSessionConfigOption> {
    let mut working = declared.to_vec();
    let mut initial = Vec::new();
    for value in starting {
        let upstream =
            uniji_server::model_config::upstream_value(&working, &value.config_id.0, &value.value);
        let sent = match &upstream {
            SessionConfigOptionValue::Id { value } => {
                agent_client_protocol::v1::schema::SessionConfigOptionValue::value_id(
                    value.0.to_string(),
                )
            }
            SessionConfigOptionValue::Boolean { value } => {
                agent_client_protocol::v1::schema::SessionConfigOptionValue::boolean(*value)
            }
            _ => continue,
        };
        initial.push(v1::InitialSessionConfigOption::new(
            value.config_id.0.to_string(),
            sent,
        ));
        if let Some(option) = working
            .iter_mut()
            .find(|option| option.config_id == value.config_id)
        {
            crate::preview::start_at(option, &upstream);
        }
    }
    initial
}

/// The daemon's `session/fork`, for [`NewSessionAsDeclared`]'s reason: the fork's
/// reply declares its options as `session/new`'s does.
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "session/fork", response = DeclaredSession)]
pub(crate) struct ForkSessionAsDeclared {
    #[serde(flatten)]
    pub(crate) inner: ForkSessionRequest,
}

impl ForkSessionAsDeclared {
    #[must_use]
    pub(crate) fn new(acp_session_id: String, cwd: &std::path::Path, handed: Handed) -> Self {
        Self {
            inner: ForkSessionRequest::new(acp_session_id, cwd)
                .mcp_servers(handed.servers)
                .additional_directories(handed.roots),
        }
    }

    #[must_use]
    pub(crate) fn instructed(mut self, system_prompt: Option<v1::SystemPrompt>) -> Self {
        self.inner.system_prompt = system_prompt;
        self
    }
}

/// `session/new`'s reply, decoded into Uniji's vocabulary.
///
/// Every field but the id is optional and lenient: an adapter that declares
/// nothing is an ordinary session, and one whose declaration the daemon cannot parse
/// is a session without a picker rather than a session that failed to start.
/// Losing a session over an option nobody asked for would be the worse trade.
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcResponse)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeclaredSession {
    pub(crate) session_id: String,
    #[serde(default)]
    pub(crate) modes: Option<SessionModeState>,
    /// Raw, and read per option by [`options_from_json`].
    #[serde(default)]
    pub(crate) config_options: Option<Vec<Value>>,
}

/// The daemon's `session/load`, for [`NewSessionAsDeclared`]'s reason: the reply
/// carries the loaded session's declaration, and the SDK's typed reply would
/// drop the option shapes ACP v1 cannot model.
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "session/load", response = DeclaredLoad)]
pub(crate) struct LoadSessionAsDeclared {
    #[serde(flatten)]
    pub(crate) inner: LoadSessionRequest,
}

impl LoadSessionAsDeclared {
    #[must_use]
    pub(crate) fn new(acp_session_id: String, cwd: std::path::PathBuf, handed: Handed) -> Self {
        Self {
            inner: LoadSessionRequest::new(acp_session_id, cwd)
                .mcp_servers(handed.servers)
                .additional_directories(handed.roots),
        }
    }

    #[must_use]
    pub(crate) fn instructed(mut self, system_prompt: Option<v1::SystemPrompt>) -> Self {
        self.inner.system_prompt = system_prompt;
        self
    }
}

/// The daemon's `session/resume`: `session/load` without the replay, so its reply is
/// the same [`DeclaredLoad`].
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "session/resume", response = DeclaredLoad)]
pub(crate) struct ResumeSessionAsDeclared {
    #[serde(flatten)]
    pub(crate) inner: ResumeSessionRequest,
}

impl ResumeSessionAsDeclared {
    #[must_use]
    pub(crate) fn new(acp_session_id: String, cwd: std::path::PathBuf, handed: Handed) -> Self {
        Self {
            inner: ResumeSessionRequest::new(acp_session_id, cwd)
                .mcp_servers(handed.servers)
                .additional_directories(handed.roots),
        }
    }

    #[must_use]
    pub(crate) fn instructed(mut self, system_prompt: Option<v1::SystemPrompt>) -> Self {
        self.inner.system_prompt = system_prompt;
        self
    }
}

/// `session/load`'s reply, and `session/resume`'s.
///
/// `modes` is raw where `DeclaredSession`'s is typed, because ACP decodes this
/// field default-on-error: a malformed `modes` there costs the modes, and a
/// typed field here would instead cost the load, and with it the agent's
/// context for the session.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonRpcResponse)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeclaredLoad {
    #[serde(default)]
    pub(crate) modes: Option<Value>,
    #[serde(default)]
    pub(crate) config_options: Option<Vec<Value>>,
}

/// What a session's agent can be configured with, and how to say so back to it.
///
/// Stored whole in the session's transcript as `Record::Configured`, as the
/// agent declared it, and presented again on the way out.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionConfig {
    /// The options as the agent declared them; [`Self::presented`] is what a
    /// client sees. Shared between restored sessions that declared the same set.
    options: Arc<Vec<SessionConfigOption>>,
    /// Whether [`MODE_CONFIG_ID`] here was synthesised from ACP's `modes`.
    ///
    /// The one bit the daemon has to remember: an adapter speaking the older
    /// mechanism must be set through `session/set_mode`, and one that declared
    /// a `mode` option of its own through `session/set_config_option`. Sending
    /// the wrong call is not a graceful failure — the agent answers "method not
    /// found" for a mode change that looked, from the client, exactly like
    /// every other one.
    mode_is_legacy: bool,
    /// Models from `cursor/list_available_models`. Kept in memory: the session
    /// file stores the declared options without it.
    catalogue: Vec<uniji_server::model_config::ListedModel>,
    /// The declaration as sent, until [`Self::remember_catalogue`] reads it.
    sent: Option<Vec<Value>>,
}

impl SessionConfig {
    /// # Errors
    ///
    /// When an option does not serialize.
    pub(crate) fn to_stored(&self) -> serde_json::Result<StoredConfig> {
        Ok(StoredConfig {
            options: self
                .options
                .iter()
                .map(Acp::of)
                .collect::<serde_json::Result<_>>()?,
            mode_is_legacy: self.mode_is_legacy,
        })
    }

    /// Reads each stored option in today's spelling, else in the one the daemon
    /// wrote before the wire took ACP v2's.
    ///
    /// # Errors
    ///
    /// When an option reads in neither spelling.
    pub(crate) fn from_stored(stored: &StoredConfig) -> serde_json::Result<Self> {
        let options = stored
            .options
            .iter()
            .map(|option| {
                option
                    .read()
                    .or_else(|_| option.respelled(pre_acp::lift_config_option).read())
            })
            .collect::<serde_json::Result<_>>()?;
        Ok(Self {
            options: shared(options),
            mode_is_legacy: stored.mode_is_legacy,
            catalogue: Vec::new(),
            sent: None,
        })
    }
}

impl SessionConfig {
    /// Reads what an adapter declared at `session/new`.
    #[must_use]
    pub(crate) fn declared(declared: &DeclaredSession) -> Self {
        let config: Self =
            Declaration::read(declared.modes.as_ref(), declared.config_options.as_deref()).into();
        config.sent_as(declared.config_options.as_deref())
    }

    /// Reads what an adapter declared in a `session/load` or `session/resume`
    /// reply; `None` when the reply declares nothing.
    #[must_use]
    pub(crate) fn loaded(declared: &DeclaredLoad) -> Option<Self> {
        Declaration::loaded(declared.modes.as_ref(), declared.config_options.as_deref())
            .map(|config| Self::from(config).sent_as(declared.config_options.as_deref()))
    }

    fn sent_as(mut self, values: Option<&[Value]>) -> Self {
        self.sent = values.map(<[Value]>::to_vec);
        self
    }

    #[must_use]
    pub(crate) fn options(&self) -> &[SessionConfigOption] {
        &self.options
    }

    /// The options as a client is sent them; the agent's own set stays here.
    #[must_use]
    pub(crate) fn presented(&self) -> Vec<SessionConfigOption> {
        uniji_server::model_config::present_with(&self.options, &self.catalogue)
    }

    /// Remembers the models `cursor/list_available_models` returned. A held
    /// catalogue keeps the declaration as sent, in the agent's order and names.
    pub(crate) fn remember_catalogue(
        &mut self,
        catalogue: Vec<uniji_server::model_config::ListedModel>,
    ) {
        self.catalogue = catalogue;
        if let Some(sent) = self.sent.take()
            && !sent.is_empty()
            && !self.catalogue.is_empty()
        {
            let restated = self.restated(&sent);
            self.replace(restated);
        }
    }

    /// A client's pick of a [`Self::presented`] value, as the agent declares it.
    #[must_use]
    pub(crate) fn upstream_value(
        &self,
        config_id: &str,
        value: &SessionConfigOptionValue,
    ) -> SessionConfigOptionValue {
        uniji_server::model_config::upstream_value(&self.options, config_id, value)
    }

    /// Whether `config_id` is the synthesised mode option, and so has to go out
    /// as `session/set_mode` rather than `session/set_config_option`.
    #[must_use]
    pub(crate) fn is_legacy_mode(&self, config_id: &str) -> bool {
        self.mode_is_legacy && config_id == MODE_CONFIG_ID
    }

    /// The agent's restated options. A held catalogue keeps them as sent, so a
    /// later set does not tier or rename the model list.
    pub(crate) fn restated(&self, values: &[Value]) -> Vec<SessionConfigOption> {
        if self.catalogue.is_empty() {
            return options_from_json(values);
        }
        values
            .iter()
            .flat_map(|value| {
                serde_json::from_value(uniji_server::config::v1_to_v2(value)).map_or_else(
                    |_| {
                        tracing::info!("an option did not read as sent");
                        options_from_json(std::slice::from_ref(value))
                    },
                    |option| vec![option],
                )
            })
            .collect()
    }

    /// Replaces the whole set with what the agent last said it is.
    ///
    /// Whole rather than per-option because that is what ACP sends — both
    /// `ConfigOptionUpdate` and `set_config_option`'s reply carry the full
    /// list, since setting one option can move another.
    pub(crate) fn replace(&mut self, options: Vec<SessionConfigOption>) {
        self.options = shared(options);
    }

    /// [`Self::replace`] for a list ACP's v1 decoder already stripped of unknown
    /// shapes: the unknown options held here stay unless the agent named them.
    pub(crate) fn replace_from_acp(&mut self, options: Vec<SessionConfigOption>) {
        self.change(|held| merge_keeping_unknown_shapes(held, options));
    }

    pub(crate) fn set_current_mode(&mut self, mode_id: &str) {
        self.change(|held| uniji_server::config::set_current_mode(held, mode_id));
    }

    fn change(&mut self, edit: impl FnOnce(&mut Vec<SessionConfigOption>)) {
        let mut options = Arc::unwrap_or_clone(std::mem::take(&mut self.options));
        edit(&mut options);
        self.options = shared(options);
    }

    /// Each value `kept` had chosen that this set offers but stands elsewhere
    /// on, the model first: setting a model can reset the levels it offers.
    #[must_use]
    pub(crate) fn kept_choices(&self, kept: &Self) -> Vec<(String, SessionConfigOptionValue)> {
        let mut choices: Vec<_> = kept
            .options
            .iter()
            .filter_map(|was| {
                let value = current_value(was)?;
                let now = self
                    .options
                    .iter()
                    .find(|now| now.config_id == was.config_id)?;
                let mut moved = now.clone();
                crate::preview::start_at(&mut moved, &value);
                (moved != *now).then_some((was, value))
            })
            .collect();
        choices.sort_by_key(|(was, _)| was.category != Some(SessionConfigOptionCategory::Model));
        choices
            .into_iter()
            .map(|(was, value)| (was.config_id.0.to_string(), value))
            .collect()
    }
}

/// The one copy of `options` every session holding the same set shares.
fn shared(options: Vec<SessionConfigOption>) -> Arc<Vec<SessionConfigOption>> {
    static SETS: LazyLock<Mutex<SharedSets>> = LazyLock::new(Mutex::default);
    let Ok(key) = serde_json::to_string(&options) else {
        return Arc::new(options);
    };
    SETS.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .share(key, options)
}

#[derive(Default)]
struct SharedSets {
    by_json: HashMap<String, Weak<Vec<SessionConfigOption>>>,
    prune_at: usize,
}

impl SharedSets {
    fn share(
        &mut self,
        key: String,
        options: Vec<SessionConfigOption>,
    ) -> Arc<Vec<SessionConfigOption>> {
        if let Some(held) = self.by_json.get(&key).and_then(Weak::upgrade) {
            return held;
        }
        if self.by_json.len() >= self.prune_at {
            self.by_json.retain(|_, set| set.strong_count() > 0);
            self.prune_at = (self.by_json.len() * 2).max(64);
        }
        let options = Arc::new(options);
        self.by_json.insert(key, Arc::downgrade(&options));
        options
    }
}

#[cfg(test)]
impl SessionConfig {
    pub(crate) fn shares_options_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.options, &other.options)
    }
}

fn current_value(option: &SessionConfigOption) -> Option<SessionConfigOptionValue> {
    match &option.kind {
        SessionConfigKind::Select(select) => {
            Some(SessionConfigOptionValue::id(select.current_value.clone()))
        }
        SessionConfigKind::Boolean(boolean) => {
            Some(SessionConfigOptionValue::boolean(boolean.current_value))
        }
        _ => None,
    }
}

impl From<Declaration> for SessionConfig {
    fn from(declaration: Declaration) -> Self {
        Self {
            options: shared(declaration.options),
            mode_is_legacy: declaration.mode_is_legacy,
            catalogue: Vec::new(),
            sent: None,
        }
    }
}

/// The ACP v1 value a set goes out as: v1 tags a boolean and leaves a selected
/// value untagged. Any other type goes out as the client sent it, for the agent
/// to take or refuse.
#[must_use]
pub(crate) fn acp_value(value: &SessionConfigOptionValue) -> Value {
    match value {
        SessionConfigOptionValue::Id { value } => serde_json::json!({ "value": value }),
        SessionConfigOptionValue::Boolean { value } => {
            serde_json::json!({ "type": "boolean", "value": value })
        }
        other => serde_json::to_value(other).unwrap_or(Value::Null),
    }
}

/// The mode id a set names, when it is a mode being set.
///
/// `None` for any other value type, which the older mechanism has no way to
/// express: a mode is picked from a list by construction.
#[must_use]
pub(crate) fn mode_id(value: &SessionConfigOptionValue) -> Option<&str> {
    value.as_id().map(|id| &*id.0)
}

/// `session/set_config_option`, and its reply.
///
/// The daemon's own for the reason `DeclaredSession` is: the full option set comes
/// back on the reply, and reading it through ACP's types would drop the same
/// shapes.
///
/// `camelCase` on the request as well as the reply — this one goes *out*, and
/// an agent given `session_id` where it expects `sessionId` refuses a set that
/// looked perfectly well-formed from the client.
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "session/set_config_option", response = ConfigOptionsResult)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SetConfigOption {
    pub(crate) session_id: String,
    pub(crate) config_id: String,
    #[serde(flatten)]
    pub(crate) value: Value,
}

/// `session/set_config_option`'s reply: the agent's whole option set after the
/// change.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonRpcResponse)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ConfigOptionsResult {
    /// Raw, so a session holding a catalogue keeps the set as sent.
    #[serde(default)]
    pub(crate) config_options: Vec<Value>,
}

/// Extra fields carried on an unrecognised payload.
#[cfg(test)]
#[must_use]
fn unknown_fields(
    option: &SessionConfigOption,
) -> Option<&uniji_protocol::IndexMap<String, Value>> {
    match &option.kind {
        SessionConfigKind::Other(other) => Some(&other.fields),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_client_protocol::v1::schema::{SessionMode, SessionModeState};
    use uniji_protocol::session_options::{SessionConfigSelect, SessionConfigSelectOptions};

    fn select(option: &SessionConfigOption) -> &SessionConfigSelect {
        let SessionConfigKind::Select(select) = &option.kind else {
            panic!("expected a select, got {:?}", option.kind);
        };
        select
    }

    fn live(fast: bool) -> SessionConfig {
        let mut config = SessionConfig::default();
        config.replace(vec![SessionConfigOption::boolean(
            "live-share",
            "Live share",
            fast,
        )]);
        config
    }

    #[test]
    fn live_sessions_with_the_same_options_share_one_copy() {
        assert!(live(false).shares_options_with(&live(false)));
        assert!(!live(false).shares_options_with(&live(true)));
    }

    #[test]
    fn changing_a_shared_set_leaves_the_other_sessions_alone() {
        let kept = live(false);
        let mut changed = live(false);

        changed.replace_from_acp(vec![SessionConfigOption::boolean(
            "live-share",
            "Live share",
            true,
        )]);

        assert_eq!(kept, live(false));
        assert!(changed.shares_options_with(&live(true)));
    }

    fn ids(config: &SessionConfig) -> Vec<&str> {
        config
            .options()
            .iter()
            .map(|option| &*option.config_id.0)
            .collect()
    }

    fn listed() -> Vec<uniji_server::model_config::ListedModel> {
        vec![uniji_server::model_config::ListedModel {
            id: "claude-opus-5-5".into(),
            parameters: Vec::new(),
        }]
    }

    #[test]
    fn a_catalogue_keeps_a_legacy_mode_picker_when_no_option_was_sent() {
        let declared = DeclaredSession {
            session_id: "acp-1".into(),
            modes: Some(SessionModeState::new(
                "plan",
                vec![
                    SessionMode::new("normal", "Normal"),
                    SessionMode::new("plan", "Plan"),
                ],
            )),
            config_options: Some(Vec::new()),
        };
        let mut config = SessionConfig::declared(&declared);
        config.remember_catalogue(listed());
        assert_eq!(ids(&config), [MODE_CONFIG_ID]);
        assert!(config.is_legacy_mode(MODE_CONFIG_ID));
    }

    #[test]
    fn a_malformed_option_keeps_its_siblings_as_sent() {
        let mut config = SessionConfig::default();
        config.remember_catalogue(listed());
        let values = vec![
            serde_json::json!({
                "id": "model", "name": "Model", "category": "model", "type": "select",
                "currentValue": "claude-opus-5-5",
                "options": [
                    {"value": "claude-opus-5-5", "name": "Claude Opus 5.5"},
                    {"value": "claude-opus-5", "name": "Claude Opus 5"},
                ],
            }),
            serde_json::json!({
                "id": "broken", "name": "Broken", "type": "select", "currentValue": 3,
            }),
        ];
        let restated = config.restated(&values);
        let model = restated
            .iter()
            .find(|option| &*option.config_id.0 == "model")
            .expect("the model select stays");
        assert!(matches!(
            select(model).options,
            SessionConfigSelectOptions::Ungrouped(_)
        ));
    }

    #[test]
    fn legacy_modes_become_one_select_option_under_the_mode_category() {
        let declared = DeclaredSession {
            session_id: "acp-1".into(),
            modes: Some(SessionModeState::new(
                "plan",
                vec![
                    SessionMode::new("normal", "Normal"),
                    SessionMode::new("plan", "Plan"),
                ],
            )),
            config_options: None,
        };

        let config = SessionConfig::declared(&declared);
        let [option] = config.options() else {
            panic!("expected exactly one option, got {:?}", config.options());
        };
        assert_eq!(&*option.config_id.0, MODE_CONFIG_ID);
        assert_eq!(option.category, Some(SessionConfigOptionCategory::Mode));
        assert!(config.is_legacy_mode(MODE_CONFIG_ID));

        let select = select(option);
        assert_eq!(&*select.current_value.0, "plan");
        let SessionConfigSelectOptions::Ungrouped(options) = &select.options else {
            panic!("expected an ungrouped select, got {:?}", select.options);
        };
        assert_eq!(options.len(), 2);
    }

    #[test]
    fn a_declared_select_decodes_from_acps_own_casing() {
        let json = serde_json::json!({
            "sessionId": "acp-1",
            "configOptions": [{
                "id": "model",
                "name": "Model",
                "category": "model",
                "type": "select",
                "currentValue": "opus",
                "options": [{"value": "opus", "name": "Opus"}],
            }],
        });

        let declared: DeclaredSession = serde_json::from_value(json).expect("decodes");
        let config = SessionConfig::declared(&declared);
        let [option] = config.options() else {
            panic!("expected one option, got {:?}", config.options());
        };
        let select = select(option);
        assert_eq!(&*select.current_value.0, "opus");
        let SessionConfigSelectOptions::Ungrouped(options) = &select.options else {
            panic!("expected an ungrouped select, got {:?}", select.options);
        };
        assert_eq!(options.len(), 1);
    }

    #[test]
    fn a_grouped_select_decodes_from_acps_own_casing() {
        let json = serde_json::json!({
            "sessionId": "acp-1",
            "configOptions": [{
                "id": "model",
                "name": "Model",
                "type": "select",
                "currentValue": "opus",
                "options": [{
                    "group": "anthropic",
                    "name": "Anthropic",
                    "options": [{"value": "opus", "name": "Opus"}],
                }],
            }],
        });

        let declared: DeclaredSession = serde_json::from_value(json).expect("decodes");
        let config = SessionConfig::declared(&declared);
        let SessionConfigSelectOptions::Grouped(groups) = &select(&config.options()[0]).options
        else {
            panic!("expected a grouped select, got {:?}", config.options()[0]);
        };
        assert_eq!(&*groups[0].group_id.0, "anthropic");
        assert_eq!(groups[0].options.len(), 1);
    }

    #[test]
    fn a_malformed_option_does_not_take_the_others_with_it() {
        let json = serde_json::json!({
            "sessionId": "acp-1",
            "configOptions": [
                {"id": "broken"},
                {"id": "model", "name": "Model", "type": "boolean", "currentValue": true},
            ],
        });

        let declared: DeclaredSession = serde_json::from_value(json).expect("the reply decodes");
        let config = SessionConfig::declared(&declared);
        assert_eq!(ids(&config), ["model"]);
    }

    #[test]
    fn an_acp_typed_update_keeps_the_unknown_options_it_cannot_carry() {
        let json = serde_json::json!({
            "sessionId": "acp-1",
            "configOptions": [
                {"id": "budget", "name": "Budget", "type": "_vendor_slider", "max": 100},
                {"id": "model", "name": "Model", "type": "boolean", "currentValue": false},
            ],
        });
        let declared: DeclaredSession = serde_json::from_value(json).expect("decodes");
        let mut config = SessionConfig::declared(&declared);
        assert_eq!(config.options().len(), 2);

        config.replace_from_acp(vec![SessionConfigOption::boolean("model", "Model", true)]);

        assert_eq!(ids(&config), ["model", "budget"]);
    }

    #[test]
    fn declared_config_options_supersede_modes() {
        let declared = DeclaredSession {
            session_id: "acp-1".into(),
            modes: Some(SessionModeState::new(
                "plan",
                vec![SessionMode::new("plan", "Plan")],
            )),
            config_options: Some(vec![serde_json::json!({
                "id": "model",
                "name": "Model",
                "category": "model",
                "type": "boolean",
                "currentValue": false,
            })]),
        };

        let config = SessionConfig::declared(&declared);
        assert_eq!(ids(&config), ["model"]);
        assert!(!config.is_legacy_mode(MODE_CONFIG_ID));
    }

    #[test]
    fn an_adapter_that_declares_nothing_is_an_ordinary_session() {
        let declared = DeclaredSession {
            session_id: "acp-1".into(),
            modes: None,
            config_options: None,
        };

        assert_eq!(SessionConfig::declared(&declared).options(), []);
    }

    #[test]
    fn an_unknown_option_shape_survives_the_declaration() {
        let json = serde_json::json!({
            "sessionId": "acp-1",
            "configOptions": [{
                "id": "budget",
                "name": "Token budget",
                "type": "_vendor_slider",
                "max": 100,
            }],
        });

        let declared: DeclaredSession = serde_json::from_value(json).expect("decodes");
        let config = SessionConfig::declared(&declared);
        let [option] = config.options() else {
            panic!("the unknown shape must survive");
        };
        assert_eq!(&*option.config_id.0, "budget");
        assert_eq!(unknown_fields(option).expect("unrecognised")["max"], 100);
    }

    #[test]
    fn a_persisted_configuration_keeps_its_legacy_mode_routing() {
        let declared = DeclaredSession {
            session_id: "acp-1".into(),
            modes: Some(SessionModeState::new(
                "plan",
                vec![SessionMode::new("plan", "Plan")],
            )),
            config_options: None,
        };
        let config = SessionConfig::declared(&declared);

        let line = serde_json::to_string(&config.to_stored().expect("stores")).expect("serializes");
        let stored: StoredConfig = serde_json::from_str(&line).expect("deserializes");
        let replayed = SessionConfig::from_stored(&stored).expect("restores");

        assert_eq!(replayed, config);
        assert!(replayed.is_legacy_mode(MODE_CONFIG_ID));
    }

    #[test]
    fn a_pre_acp_persisted_configuration_still_restores() {
        let line = serde_json::json!({
            "options": [
                {
                    "id": "mode",
                    "name": "Mode",
                    "category": "mode",
                    "type": "select",
                    "current_value": "plan",
                    "options": [{"value": "plan", "name": "Plan"}],
                },
                {
                    "id": "model",
                    "name": "Model",
                    "type": "select",
                    "current_value": "opus",
                    "groups": [{
                        "group_id": "anthropic",
                        "name": "Anthropic",
                        "options": [{"value": "opus", "name": "Opus",
                            "_meta": {"sh.uniji/choice": {"recommended": true}}}],
                    }],
                },
                {"id": "web", "name": "Web", "type": "boolean", "current_value": true},
                {"id": "budget", "name": "Budget", "type": "_vendor_slider", "current_value": 42},
            ],
            "modeIsLegacy": true,
        });

        let stored: StoredConfig = serde_json::from_value(line).expect("decodes");
        let replayed = SessionConfig::from_stored(&stored).expect("restores");

        assert_eq!(ids(&replayed), ["mode", "model", "web", "budget"]);
        assert_eq!(&*select(&replayed.options()[0]).current_value.0, "plan");
        let SessionConfigSelectOptions::Grouped(groups) = &select(&replayed.options()[1]).options
        else {
            panic!("the groups survive the lift");
        };
        assert_eq!(&*groups[0].group_id.0, "anthropic");
        assert!(uniji_protocol::session_options::is_recommended(
            &groups[0].options[0]
        ));
        assert!(replayed.is_legacy_mode(MODE_CONFIG_ID));
        assert_eq!(
            unknown_fields(&replayed.options()[3]).expect("unrecognised")["currentValue"],
            42
        );
    }

    #[test]
    fn a_load_reply_declaring_nothing_is_not_an_empty_declaration() {
        assert_eq!(SessionConfig::loaded(&DeclaredLoad::default()), None);

        let declared: DeclaredLoad = serde_json::from_value(serde_json::json!({
            "modes": {
                "currentModeId": "plan",
                "availableModes": [{"id": "plan", "name": "Plan"}],
            },
        }))
        .expect("decodes");
        let config = SessionConfig::loaded(&declared).expect("modes were declared");
        assert!(config.is_legacy_mode(MODE_CONFIG_ID));
    }

    #[test]
    fn a_malformed_load_mode_state_is_dropped_rather_than_failing_the_reply() {
        let declared: DeclaredLoad =
            serde_json::from_value(serde_json::json!({ "modes": { "nonsense": true } }))
                .expect("the reply still decodes");
        assert_eq!(SessionConfig::loaded(&declared), None);
    }

    #[test]
    fn a_current_mode_update_moves_the_synthesised_option() {
        let declared = DeclaredSession {
            session_id: "acp-1".into(),
            modes: Some(SessionModeState::new(
                "normal",
                vec![
                    SessionMode::new("normal", "Normal"),
                    SessionMode::new("plan", "Plan"),
                ],
            )),
            config_options: None,
        };

        let mut config = SessionConfig::declared(&declared);
        config.set_current_mode("plan");

        assert_eq!(&*select(&config.options()[0]).current_value.0, "plan");
    }

    #[test]
    fn a_boolean_goes_out_tagged_and_a_selection_does_not() {
        assert_eq!(
            acp_value(&SessionConfigOptionValue::boolean(true)),
            serde_json::json!({ "type": "boolean", "value": true })
        );
        assert_eq!(
            acp_value(&SessionConfigOptionValue::id("opus")),
            serde_json::json!({ "value": "opus" })
        );
    }

    #[test]
    fn a_value_type_v1_cannot_spell_is_relayed_as_received() {
        let sent = serde_json::json!({"type": "_vendor_number", "value": 3});
        let value: SessionConfigOptionValue =
            serde_json::from_value(sent.clone()).expect("decodes");
        assert_eq!(acp_value(&value), sent);
    }

    fn select_of(id: &str, current: &str, choices: &[&str]) -> SessionConfigOption {
        let choices: Vec<_> = choices
            .iter()
            .map(|choice| {
                uniji_protocol::session_options::SessionConfigSelectOption::new(*choice, *choice)
            })
            .collect();
        SessionConfigOption::select(id, id, current, choices)
    }

    fn config_of(options: Vec<SessionConfigOption>) -> SessionConfig {
        let mut config = SessionConfig::default();
        config.replace(options);
        config
    }

    #[test]
    fn kept_choices_put_the_model_first_and_skip_what_is_unchanged_or_unoffered() {
        let kept = config_of(vec![
            select_of("effort", "high", &["low", "high"]),
            select_of("model", "opus", &["opus", "sonnet"])
                .category(SessionConfigOptionCategory::Model),
            select_of("mode", "plan", &["plan", "normal"]),
            select_of("gone", "x", &["x"]),
            select_of("voice", "loud", &["loud", "quiet"]),
        ]);
        let declared = config_of(vec![
            select_of("effort", "low", &["low", "high"]),
            select_of("model", "sonnet", &["opus", "sonnet"])
                .category(SessionConfigOptionCategory::Model),
            select_of("mode", "plan", &["plan", "normal"]),
            select_of("voice", "quiet", &["quiet"]),
        ]);

        let ids: Vec<_> = declared
            .kept_choices(&kept)
            .into_iter()
            .map(|(id, _)| id)
            .collect();

        assert_eq!(ids, ["model", "effort"]);
    }
}
