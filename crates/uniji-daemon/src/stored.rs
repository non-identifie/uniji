//! What a session file holds, in types of the daemon's own: converted from the
//! wire's on write, and back on read.

use std::marker::PhantomData;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uniji_protocol::elicitation::{RaisedMode, asks_no_form, mark_order, unmark_order};
use uniji_protocol::entry::{
    BodyPatch, ElicitationBody, EntryBody, ErrorBody, MutationRefused, PermissionBody,
    SessionFailure, TranscriptEntry, TurnEndBody, UnknownBody, v2,
};
use uniji_protocol::session::SessionMark;
use uniji_protocol::session_options::SessionConfigOption;

mod names;
mod sent;
mod shapes;
mod v0;

use shapes::{CHUNK, Shape, Shaped};

/// The format version a new session file's header carries.
pub const FORMAT_VERSION: u32 = 2;

const TAG: &str = "sessionUpdate";

/// An ACP value as ACP spells it, Uniji's `_meta` keys in their stored spelling.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent, bound = "")]
pub struct Acp<T> {
    value: Value,
    #[serde(skip)]
    reads_as: PhantomData<T>,
}

impl<T: Serialize + DeserializeOwned + Shaped> Acp<T> {
    /// # Errors
    ///
    /// When `item` does not serialize.
    pub(crate) fn of(item: &T) -> serde_json::Result<Self> {
        let mut value = serde_json::to_value(item)?;
        T::SHAPE.each_meta(&mut value, &mut |meta| names::meta_to_stored(meta));
        Ok(Self {
            value,
            reads_as: PhantomData,
        })
    }

    fn of_some(item: Option<&T>) -> serde_json::Result<Option<Self>> {
        item.map(Self::of).transpose()
    }

    pub(crate) fn respelled(&self, respell: impl FnOnce(&Value) -> Value) -> Self {
        Self {
            value: respell(&self.value),
            reads_as: PhantomData,
        }
    }

    /// # Errors
    ///
    /// When the value does not decode as a `T`.
    pub(crate) fn read(&self) -> serde_json::Result<T> {
        let mut value = self.value.clone();
        metas_to_wire(T::SHAPE, &mut value);
        serde_json::from_value(value)
    }

    fn read_some(item: Option<&Self>) -> serde_json::Result<Option<T>> {
        item.map(Self::read).transpose()
    }
}

fn metas_to_wire(shape: &Shape, value: &mut Value) {
    shape.each_meta(value, &mut |meta| names::meta_to_wire(meta));
}

/// An agent's own `_meta`, Uniji's keys in their stored spelling.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct StoredMeta(Map<String, Value>);

impl StoredMeta {
    fn of(meta: &Map<String, Value>) -> Self {
        let mut meta = meta.clone();
        names::meta_to_stored(&mut meta);
        Self(meta)
    }

    fn read(&self) -> Map<String, Value> {
        let mut meta = self.0.clone();
        names::meta_to_wire(&mut meta);
        meta
    }
}

/// One entry of a transcript, as it was first recorded.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StoredEntry {
    #[serde(deserialize_with = "positive")]
    #[cfg_attr(test, schemars(range(min = 1)))]
    pub(crate) id: u64,
    #[serde(default)]
    pub(crate) turn: u64,
    #[serde(default)]
    pub(crate) recorded_at: u64,
    #[serde(default)]
    pub(crate) updated_at: u64,
    /// The `idempotencyKey` of the prompt the entry records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) idempotency_key: Option<String>,
    pub(crate) body: StoredBody,
}

fn positive<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    std::num::NonZeroU64::deserialize(deserializer).map(std::num::NonZeroU64::get)
}

impl StoredEntry {
    /// # Errors
    ///
    /// When the entry's body does not serialize.
    pub(crate) fn of(entry: &TranscriptEntry) -> serde_json::Result<Self> {
        let TranscriptEntry {
            id,
            turn,
            recorded_at,
            updated_at,
            body,
        } = entry;
        Ok(Self {
            id: *id,
            turn: *turn,
            recorded_at: *recorded_at,
            updated_at: *updated_at,
            idempotency_key: None,
            body: StoredBody::of(body)?,
        })
    }

    pub(crate) fn read(self, version: u32) -> TranscriptEntry {
        TranscriptEntry {
            id: self.id,
            turn: self.turn,
            recorded_at: self.recorded_at,
            updated_at: self.updated_at,
            body: self.body.read(version),
        }
    }
}

/// What an entry is: an ACP v2 session item, or one of Uniji's own kinds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(remote = "Self", tag = "sessionUpdate", rename_all = "snake_case")]
pub(crate) enum StoredBody {
    UserMessage(Acp<v2::UserMessage>),
    AgentMessage(Acp<v2::AgentMessage>),
    AgentThought(Acp<v2::AgentThought>),
    ToolCallUpdate(Acp<v2::ToolCallUpdate>),
    PlanUpdate(Acp<v2::PlanUpdate>),
    TerminalUpdate(Acp<v2::TerminalUpdate>),
    CompactionUpdate(Acp<v2::CompactionUpdate>),
    #[serde(rename = "_sh.uniji/permission")]
    Permission(StoredPermission),
    #[serde(rename = "_sh.uniji/elicitation")]
    Elicitation(StoredElicitation),
    #[serde(rename = "_sh.uniji/error")]
    Error(StoredError),
    #[serde(rename = "_sh.uniji/turn_end")]
    TurnEnd(StoredTurnEnd),
    #[serde(rename = "_sh.uniji/unknown")]
    Unknown(StoredUnknown),
}

impl Serialize for StoredBody {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        Self::serialize(self, serializer)
    }
}

/// A tagged body this build cannot decode reads as `Unknown`, holding it whole.
impl<'de> Deserialize<'de> for StoredBody {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        match Self::deserialize(&value).and_then(Self::readable) {
            Ok(body) => Ok(body),
            Err(error) if value.get(TAG).is_some_and(Value::is_string) => {
                tracing::debug!(%error, "kept an undecodable stored body whole");
                Ok(Self::Unknown(StoredUnknown {
                    update: Some(value),
                    body: true,
                }))
            }
            Err(error) => Err(serde::de::Error::custom(error)),
        }
    }
}

impl StoredBody {
    fn of(body: &EntryBody) -> serde_json::Result<Self> {
        Ok(match body {
            EntryBody::UserMessage(item) => Self::UserMessage(Acp::of(item)?),
            EntryBody::SessionMessage(item) => Self::UserMessage(sent::stored(item)?),
            EntryBody::AgentMessage(item) => Self::AgentMessage(Acp::of(item)?),
            EntryBody::AgentThought(item) => Self::AgentThought(Acp::of(item)?),
            EntryBody::ToolCallUpdate(item) => Self::ToolCallUpdate(Acp::of(item)?),
            EntryBody::PlanUpdate(item) => Self::PlanUpdate(Acp::of(item)?),
            EntryBody::TerminalUpdate(item) => Self::TerminalUpdate(Acp::of(item)?),
            EntryBody::CompactionUpdate(item) => Self::CompactionUpdate(Acp::of(item)?),
            EntryBody::Permission(body) => Self::Permission(StoredPermission::of(body)?),
            EntryBody::Elicitation(body) => Self::Elicitation(StoredElicitation::of(body)?),
            EntryBody::Error(body) => Self::Error(StoredError::of(body)),
            EntryBody::TurnEnd(TurnEndBody { stop_reason }) => Self::TurnEnd(StoredTurnEnd {
                stop_reason: stop_reason.clone(),
            }),
            EntryBody::Unknown(UnknownBody { update, stored }) => Self::Unknown(StoredUnknown {
                update: Some(update.clone()).filter(|update| !update.is_null()),
                body: *stored,
            }),
        })
    }

    /// Refuses a kind of Uniji's own whose ACP values do not decode, while the
    /// members this build does not know are still at hand to be kept.
    fn readable(self) -> serde_json::Result<Self> {
        if matches!(self, Self::Permission(_) | Self::Elicitation(_)) {
            self.typed(FORMAT_VERSION)?;
        }
        Ok(self)
    }

    fn read(self, version: u32) -> EntryBody {
        match self.typed(version) {
            Ok(body) => body,
            Err(error) => {
                tracing::warn!(%error, "kept an undecodable entry body whole");
                EntryBody::Unknown(UnknownBody::stored(
                    serde_json::to_value(&self).unwrap_or_default(),
                ))
            }
        }
    }

    fn typed(&self, version: u32) -> serde_json::Result<EntryBody> {
        Ok(match self {
            Self::UserMessage(item) => sent::read(item)?,
            Self::AgentMessage(item) => EntryBody::AgentMessage(item.read()?),
            Self::AgentThought(item) => EntryBody::AgentThought(item.read()?),
            Self::ToolCallUpdate(item) => EntryBody::ToolCallUpdate(item.read()?),
            Self::PlanUpdate(item) => EntryBody::PlanUpdate(item.read()?),
            Self::TerminalUpdate(item) => EntryBody::TerminalUpdate(item.read()?),
            Self::CompactionUpdate(item) => EntryBody::CompactionUpdate(item.read()?),
            Self::Permission(body) => EntryBody::Permission(body.read()?),
            Self::Elicitation(body) => EntryBody::Elicitation(body.read()?),
            Self::Error(body) => EntryBody::Error(body.read()),
            Self::TurnEnd(StoredTurnEnd { stop_reason }) => EntryBody::TurnEnd(TurnEndBody {
                stop_reason: stop_reason.clone(),
            }),
            Self::Unknown(unknown) => unknown.read(version),
        })
    }
}

/// An update or a body the daemon could not read.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub(crate) struct StoredUnknown {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    update: Option<Value>,
    /// `update` is an entry body this build could not read, not an update kept as it came.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    body: bool,
}

impl StoredUnknown {
    fn read(&self, version: u32) -> EntryBody {
        let renamed = match &self.update {
            Some(update) if version == 0 => v0::renamed_body(update),
            _ => None,
        };
        renamed
            .and_then(|renamed| {
                let body: StoredBody = serde_json::from_value(renamed.clone()).ok()?;
                let kept_whole = matches!(&body, StoredBody::Unknown(held)
                    if held.update.as_ref() == Some(&renamed));
                (!kept_whole).then(|| body.typed(version).ok()).flatten()
            })
            .unwrap_or_else(|| {
                EntryBody::Unknown(UnknownBody {
                    update: self.update.clone().unwrap_or_default(),
                    stored: self.body,
                })
            })
    }
}

/// A request to run a tool, and what was decided.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredPermission {
    permission_id: String,
    title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    subject: Option<Acp<v2::RequestPermissionSubject>>,
    options: Acp<Vec<v2::PermissionOption>>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    meta: Option<StoredMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    outcome: Option<Acp<v2::RequestPermissionOutcome>>,
    #[serde(default)]
    requested_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    decided_at: Option<u64>,
}

impl StoredPermission {
    fn of(body: &PermissionBody) -> serde_json::Result<Self> {
        let PermissionBody {
            permission_id,
            title,
            description,
            subject,
            options,
            meta,
            outcome,
            requested_at,
            decided_at,
        } = body;
        Ok(Self {
            permission_id: permission_id.clone(),
            title: title.clone(),
            description: description.clone(),
            subject: Acp::of_some(subject.as_ref())?,
            options: Acp::of(options)?,
            meta: meta.as_ref().map(StoredMeta::of),
            outcome: Acp::of_some(outcome.as_ref())?,
            requested_at: *requested_at,
            decided_at: *decided_at,
        })
    }

    fn read(&self) -> serde_json::Result<PermissionBody> {
        Ok(PermissionBody {
            permission_id: self.permission_id.clone(),
            title: self.title.clone(),
            description: self.description.clone(),
            subject: Acp::read_some(self.subject.as_ref())?,
            options: self.options.read()?,
            meta: self.meta.as_ref().map(StoredMeta::read),
            outcome: Acp::read_some(self.outcome.as_ref())?,
            requested_at: self.requested_at,
            decided_at: self.decided_at,
        })
    }
}

fn ordered_by_its_members(schema: &v2::ElicitationSchema) -> v2::ElicitationSchema {
    let mut schema = schema.clone();
    unmark_order(&mut schema);
    schema
}

fn naming_its_order(mut schema: v2::ElicitationSchema) -> v2::ElicitationSchema {
    mark_order(&mut schema, []);
    schema
}

/// How an elicitation asks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
enum StoredMode {
    #[default]
    Form,
    Url,
}

/// A form the agent asked a person to fill in, and how it ended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StoredElicitation {
    elicitation_id: Acp<v2::ElicitationId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<String>,
    #[serde(default)]
    mode: StoredMode,
    message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    requested_schema: Option<Acp<v2::ElicitationSchema>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    url: Option<String>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    meta: Option<StoredMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    response: Option<Acp<v2::CreateElicitationResponse>>,
    #[serde(default)]
    requested_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    decided_at: Option<u64>,
}

impl StoredElicitation {
    fn of(body: &ElicitationBody) -> serde_json::Result<Self> {
        let ElicitationBody {
            elicitation_id,
            tool_call_id,
            mode,
            message,
            requested_schema,
            url,
            meta,
            response,
            requested_at,
            decided_at,
        } = body;
        Ok(Self {
            elicitation_id: Acp::of(elicitation_id)?,
            tool_call_id: tool_call_id.clone(),
            mode: match mode {
                RaisedMode::Form => StoredMode::Form,
                RaisedMode::Url => StoredMode::Url,
                other => {
                    return Err(serde::ser::Error::custom(format!(
                        "no stored spelling of the mode {other:?}"
                    )));
                }
            },
            message: message.clone(),
            requested_schema: if asks_no_form(requested_schema) {
                None
            } else {
                Some(Acp::of(&ordered_by_its_members(requested_schema))?)
            },
            url: url.clone(),
            meta: meta.as_ref().map(StoredMeta::of),
            response: Acp::of_some(response.as_ref())?,
            requested_at: *requested_at,
            decided_at: *decided_at,
        })
    }

    pub(crate) fn read(&self) -> serde_json::Result<ElicitationBody> {
        Ok(ElicitationBody {
            elicitation_id: self.elicitation_id.read()?,
            tool_call_id: self.tool_call_id.clone(),
            mode: match self.mode {
                StoredMode::Form => RaisedMode::Form,
                StoredMode::Url => RaisedMode::Url,
            },
            message: self.message.clone(),
            requested_schema: Acp::read_some(self.requested_schema.as_ref())?
                .map(naming_its_order)
                .unwrap_or_default(),
            url: self.url.clone(),
            meta: self.meta.as_ref().map(StoredMeta::read),
            response: Acp::read_some(self.response.as_ref())?,
            requested_at: self.requested_at,
            decided_at: self.decided_at,
        })
    }
}

/// Something the agent reported failing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredError {
    message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failure: Option<StoredFailure>,
}

/// What the agent said of a failure, typed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct StoredFailure {
    category: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    details: Option<String>,
    #[serde(default)]
    actions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    resets_at: Option<u64>,
}

impl StoredError {
    fn of(body: &ErrorBody) -> Self {
        let ErrorBody {
            message,
            code,
            failure,
        } = body.clone();
        Self {
            message,
            code,
            failure: failure.map(
                |SessionFailure {
                     category,
                     reason,
                     details,
                     actions,
                     resets_at,
                 }| StoredFailure {
                    category,
                    reason,
                    details,
                    actions,
                    resets_at,
                },
            ),
        }
    }

    fn read(&self) -> ErrorBody {
        let Self {
            message,
            code,
            failure,
        } = self.clone();
        ErrorBody {
            message,
            code,
            failure: failure.map(
                |StoredFailure {
                     category,
                     reason,
                     details,
                     actions,
                     resets_at,
                 }| SessionFailure {
                    category,
                    reason,
                    details,
                    actions,
                    resets_at,
                },
            ),
        }
    }
}

/// Closes the turn it carries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredTurnEnd {
    stop_reason: String,
}

/// A patch to an entry's body: a null member clears it, an absent one keeps it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StoredPatch(Map<String, Value>);

impl StoredPatch {
    pub(crate) fn of(patch: &BodyPatch) -> Self {
        let mut members = patch.0.clone();
        change_form(&mut members, |form| ordered_by_its_members(&form));
        names::members_to_stored(&mut members);
        Self(members)
    }

    pub(crate) fn read(self, version: u32) -> BodyPatch {
        let mut members = self.0;
        if version == 0 {
            v0::rename_tag(&mut members);
        }
        names::members_to_wire(&mut members);
        change_form(&mut members, naming_its_order);
        BodyPatch(members)
    }

    /// Patches the stored entry's `body`, and answers the patch as the wire carries it.
    /// A plan's written before 2026-11-25 can lack the `plan` the wire requires.
    pub(crate) fn apply(
        self,
        body: &mut EntryBody,
        version: u32,
    ) -> Result<BodyPatch, MutationRefused> {
        let mut patch = self.read(version);
        let before = body.clone();
        meta_replaced_whole(&mut patch, body)?;
        if let EntryBody::PlanUpdate(held) = &*body
            && !patch.0.contains_key("plan")
        {
            patch
                .0
                .insert("plan".to_string(), serde_json::to_value(&held.plan)?);
        }
        body.patch(&patch)?;
        if patch.0.contains_key(META_KEY) {
            match BodyPatch::between(&before, body).and_then(|mut wire| wire.0.remove(META_KEY)) {
                Some(changed) => patch.0.insert(META_KEY.to_string(), changed),
                None => patch.0.remove(META_KEY),
            };
        }
        Ok(patch)
    }

    /// The patch as the file stores it: a changed `_meta` as the entry holds it after.
    pub(crate) fn of_update(patch: &BodyPatch, next: &EntryBody) -> Self {
        let mut stored = patch.clone();
        if stored.0.contains_key(META_KEY) {
            let whole = serde_json::to_value(next)
                .ok()
                .and_then(|mut body| body.get_mut(META_KEY).map(Value::take))
                .unwrap_or(Value::Null);
            stored.0.insert(META_KEY.to_string(), whole);
        }
        Self::of(&stored)
    }
}

const META_KEY: &str = "_meta";

/// A stored patch's `_meta` replaces the held one whole, in a file of any version; patching
/// by key, that reads as a `null` for every held key it leaves out.
fn meta_replaced_whole(patch: &mut BodyPatch, body: &EntryBody) -> Result<(), MutationRefused> {
    let Some(Value::Object(meta)) = patch.0.get_mut(META_KEY) else {
        return Ok(());
    };
    if let Value::Object(mut held) = serde_json::to_value(body)?
        && let Some(Value::Object(held_meta)) = held.remove(META_KEY)
    {
        for key in held_meta.keys() {
            meta.entry(key.clone()).or_insert(Value::Null);
        }
    }
    Ok(())
}

fn change_form(
    members: &mut Map<String, Value>,
    change: impl FnOnce(v2::ElicitationSchema) -> v2::ElicitationSchema,
) {
    if let Some(form) = members.get_mut("requestedSchema")
        && let Ok(schema) = serde_json::from_value(form.clone())
        && let Ok(changed) = serde_json::to_value(change(schema))
    {
        *form = changed;
    }
}

/// A chunk streamed into an entry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StoredChunk(Value);

impl StoredChunk {
    pub(crate) fn of(chunk: &Value) -> Self {
        let mut chunk = chunk.clone();
        CHUNK.each_meta(&mut chunk, &mut |meta| names::meta_to_stored(meta));
        Self(chunk)
    }

    pub(crate) fn read(self) -> Value {
        let mut chunk = self.0;
        metas_to_wire(&CHUNK, &mut chunk);
        chunk
    }
}

/// A session's declared options, as the agent declared them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StoredConfig {
    pub(crate) options: Vec<Acp<SessionConfigOption>>,
    #[serde(default)]
    pub(crate) mode_is_legacy: bool,
}

/// Where a person has put a session in the list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StoredMark {
    /// Kept at the top of the list.
    Pinned,
    /// Neither pinned nor set aside.
    #[serde(rename = "default")]
    Unmarked,
    /// Kept out of the way, below the rest.
    SetAside,
    /// A value this build does not know, kept as written.
    #[serde(untagged)]
    Other(String),
}

impl StoredMark {
    /// # Errors
    ///
    /// For a mark the file has no spelling of.
    pub(crate) fn of(mark: &SessionMark) -> serde_json::Result<Self> {
        Ok(match mark {
            SessionMark::Pinned => Self::Pinned,
            SessionMark::Unmarked => Self::Unmarked,
            SessionMark::SetAside => Self::SetAside,
            SessionMark::Other(other) => Self::Other(other.clone()),
            other => {
                return Err(serde::ser::Error::custom(format!(
                    "no stored spelling of the mark {other:?}"
                )));
            }
        })
    }

    pub(crate) fn read(self) -> SessionMark {
        match self {
            Self::Pinned => SessionMark::Pinned,
            Self::Unmarked => SessionMark::Unmarked,
            Self::SetAside => SessionMark::SetAside,
            Self::Other(other) => SessionMark::Other(other),
        }
    }
}

#[cfg(test)]
mod schema;
#[cfg(test)]
mod tests;
