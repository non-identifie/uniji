//! The transcript as ACP v2 items in Uniji's envelope.
//!
//! The protocol specification's *Transcript* page states the rules.

use std::borrow::Cow;
use std::num::NonZeroU64;

use crate::elicitation::{
    CreateElicitationResponse, ElicitationId, ElicitationSchema, Meta, RaisedMode,
};
use crate::meta::{self, key};
use crate::permission::PermissionId;
use crate::session::SessionId;
use agent_client_protocol_schema::MaybeUndefined;
pub use agent_client_protocol_schema::v2;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Identifies one entry within its session's transcript: numbered from 1, so
/// a server never sends 0. Unique within one transcript, and nowhere else.
pub type EntryId = u64;

/// Which turn an entry belongs to, counted from zero within its session.
pub type TurnIndex = u64;

const USER_MESSAGE: &str = "user_message";
const SESSION_MESSAGE: &str = "session_message";
const AGENT_MESSAGE: &str = "agent_message";
const AGENT_THOUGHT: &str = "agent_thought";
const TOOL_CALL_UPDATE: &str = "tool_call_update";
const PLAN_UPDATE: &str = "plan_update";
const TERMINAL_UPDATE: &str = "terminal_update";
const COMPACTION_UPDATE: &str = "compaction_update";
const PERMISSION: &str = "_sh.uniji/permission";
const ELICITATION: &str = "_sh.uniji/elicitation";
const ERROR: &str = "_sh.uniji/error";
const TURN_END: &str = "_sh.uniji/turn_end";
const UNKNOWN: &str = "_sh.uniji/unknown";
const TAG: &str = "sessionUpdate";

/// Every `sessionUpdate` tag an entry body can carry, `_sh.uniji/unknown` left out.
pub const ENTRY_KINDS: &[&str] = &[
    USER_MESSAGE,
    SESSION_MESSAGE,
    AGENT_MESSAGE,
    AGENT_THOUGHT,
    TOOL_CALL_UPDATE,
    PLAN_UPDATE,
    TERMINAL_UPDATE,
    COMPACTION_UPDATE,
    PERMISSION,
    ELICITATION,
    ERROR,
    TURN_END,
];

/// One entry of a transcript: an item, with its identity, turn and stamps.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TranscriptEntry {
    /// The entry's identity within its transcript, minted by the server.
    #[serde(deserialize_with = "minted_id")]
    #[schemars(range(min = 1))]
    pub id: EntryId,
    /// The turn the entry belongs to.
    #[serde(default)]
    pub turn: TurnIndex,
    /// When the server opened the entry, in milliseconds since the epoch; 0 when unknown.
    #[serde(default)]
    pub recorded_at: u64,
    /// When the entry last grew or was patched; 0 when it has not moved.
    #[serde(default)]
    pub updated_at: u64,
    /// What the entry is, tagged by `sessionUpdate`.
    pub body: EntryBody,
}

pub(crate) fn minted_id<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<EntryId, D::Error> {
    NonZeroU64::deserialize(deserializer).map(NonZeroU64::get)
}

/// What an entry is: an ACP v2 session item, or one of Uniji's own kinds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(remote = "Self", tag = "sessionUpdate", rename_all = "snake_case")]
// Other crates match every kind exhaustively, so a new kind must break them.
#[allow(clippy::exhaustive_enums)]
pub enum EntryBody {
    /// What a person said.
    UserMessage(v2::UserMessage),
    /// What another session sent, which opens a turn as a person's prompt does.
    SessionMessage(v2::SessionMessage),
    /// What the agent said.
    AgentMessage(v2::AgentMessage),
    /// The agent reasoning aloud.
    AgentThought(v2::AgentThought),
    /// The agent doing something.
    ToolCallUpdate(v2::ToolCallUpdate),
    /// The agent's plan.
    PlanUpdate(v2::PlanUpdate),
    /// A terminal the agent owns.
    TerminalUpdate(v2::TerminalUpdate),
    /// The agent compacting its context.
    CompactionUpdate(v2::CompactionUpdate),
    /// A permission the agent asked for, and how it ended.
    #[serde(rename = "_sh.uniji/permission")]
    Permission(PermissionBody),
    /// A form the agent asked a person to fill in, and how it ended.
    #[serde(rename = "_sh.uniji/elicitation")]
    Elicitation(ElicitationBody),
    /// Something the agent reported failing.
    #[serde(rename = "_sh.uniji/error")]
    Error(ErrorBody),
    /// Closes the turn it carries.
    #[serde(rename = "_sh.uniji/turn_end")]
    TurnEnd(TurnEndBody),
    /// An update or a body the server could not read, kept whole.
    #[serde(rename = "_sh.uniji/unknown")]
    Unknown(UnknownBody),
}

/// An update whose tag this build does not know is relayed as it came; only a
/// known tag that did not decode, or a body not kept, takes the wrapper.
impl Serialize for EntryBody {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Unknown(UnknownBody {
                update,
                stored: false,
            }) if has_unheard_of_tag(update) => update.serialize(serializer),
            _ => Self::serialize(self, serializer),
        }
    }
}

fn has_unheard_of_tag(update: &Value) -> bool {
    update.get(TAG).and_then(Value::as_str).is_some_and(|tag| {
        tag != UNKNOWN && !ENTRY_KINDS.contains(&tag) && !ACP_UPDATE_TAGS.contains(tag)
    })
}

/// Every `sessionUpdate` tag ACP's `SessionUpdate` defines, v1 or v2, read from its schemas.
/// v1 counts: agents still speak it, and the daemon decodes their updates as v1.
static ACP_UPDATE_TAGS: std::sync::LazyLock<std::collections::BTreeSet<String>> =
    std::sync::LazyLock::new(|| {
        let mut tags = std::collections::BTreeSet::new();
        for schema in [
            schemars::schema_for!(agent_client_protocol_schema::v1::SessionUpdate),
            schemars::schema_for!(v2::SessionUpdate),
        ] {
            collect_tags(schema.as_value(), &mut tags);
        }
        tags
    });

fn collect_tags(value: &Value, tags: &mut std::collections::BTreeSet<String>) {
    match value {
        Value::Object(object) => {
            if let Some(tag) = object
                .get("properties")
                .and_then(|properties| properties.get(TAG))
                .and_then(|tag| tag.get("const"))
                .and_then(Value::as_str)
            {
                tags.insert(tag.to_owned());
            }
            object.values().for_each(|value| collect_tags(value, tags));
        }
        Value::Array(values) => values.iter().for_each(|value| collect_tags(value, tags)),
        _ => {}
    }
}

/// A tagged body this build cannot decode reads as `Unknown`, holding it whole.
impl<'de> Deserialize<'de> for EntryBody {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        let error = match Self::deserialize(&value) {
            Ok(body) => return Ok(body),
            Err(error) => error,
        };
        let Some(tag) = value.get(TAG).and_then(Value::as_str) else {
            return Err(serde::de::Error::custom(error));
        };
        if ENTRY_KINDS.contains(&tag) {
            tracing::warn!(%error, tag, "kept an undecodable entry body whole");
        }
        Ok(Self::Unknown(UnknownBody::relayed(value)))
    }
}

/// An update or a body the server could not read.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct UnknownBody {
    /// What the server could not read, as received and tag included: an ACP
    /// update it could not type, or an entry's body. Null when it was not kept.
    pub update: Value,
    /// `update` is a stored entry body the server could not read, never relayed raw.
    #[serde(skip)]
    #[schemars(skip)]
    pub stored: bool,
}

impl UnknownBody {
    /// An update kept as it came, relayed raw when its tag is one this build does not know.
    #[must_use]
    pub fn relayed(update: Value) -> Self {
        Self {
            update,
            stored: false,
        }
    }

    /// A stored entry body this build could not read, always sent wrapped.
    #[must_use]
    pub fn stored(update: Value) -> Self {
        Self {
            update,
            stored: true,
        }
    }
}

/// A permission the agent asked for, and how it ended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PermissionBody {
    /// Uniji's id for the request, the one `_sh.uniji/permission/respond` names.
    pub permission_id: PermissionId,
    /// What was asked, as ACP's request titles it.
    pub title: String,
    /// More of what was asked, as ACP's request describes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// What the request is about, as ACP's request names it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<v2::RequestPermissionSubject>,
    /// The choices offered, as ACP's request lists them.
    pub options: Vec<v2::PermissionOption>,
    /// The request's `_meta`, as the agent sent it.
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Meta>,
    /// How it ended; absent while pending.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<v2::RequestPermissionOutcome>,
    /// When the agent asked; 0 when unknown.
    #[serde(default)]
    pub requested_at: u64,
    /// When it ended; absent while pending.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_at: Option<u64>,
}

/// A form the agent asked a person to fill in, and how it ended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ElicitationBody {
    /// The server's id for the elicitation, the one `_sh.uniji/elicitation/respond` names.
    pub elicitation_id: ElicitationId,
    /// The id of the call the elicitation belongs to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    /// ACP's mode.
    #[serde(default)]
    pub mode: RaisedMode,
    /// The agent's framing of the form or the page.
    pub message: String,
    /// What was asked; absent in URL mode.
    #[serde(default, skip_serializing_if = "crate::elicitation::asks_no_form")]
    pub requested_schema: ElicitationSchema,
    /// The page the person was asked to open, in URL mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// The elicitation's `_meta`, as the agent sent it.
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Meta>,
    /// How it ended; absent while pending.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<CreateElicitationResponse>,
    /// When the agent asked; 0 when unknown.
    #[serde(default)]
    pub requested_at: u64,
    /// When it ended; absent while pending.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_at: Option<u64>,
}

impl ElicitationBody {
    /// A form asked at `requested_at` and not yet answered, with no `_meta`.
    #[must_use]
    pub fn form(
        elicitation_id: ElicitationId,
        tool_call_id: Option<String>,
        message: String,
        requested_schema: ElicitationSchema,
        requested_at: u64,
    ) -> Self {
        Self {
            elicitation_id,
            tool_call_id,
            mode: RaisedMode::Form,
            message,
            requested_schema,
            url: None,
            meta: None,
            response: None,
            requested_at,
            decided_at: None,
        }
    }
}

/// Something the agent reported failing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ErrorBody {
    /// What failed, in the agent's words.
    pub message: String,
    /// The failure's code, when it has one: an open vocabulary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// What the agent said of the failure, typed, when it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<SessionFailure>,
}

/// What the agent said of a failure, typed: its kind and what a person can do.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionFailure {
    /// The kind of failure, such as `access` or `limit`: an open vocabulary.
    pub category: String,
    /// The agent's refinement of the category, such as `rate_limit`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// More of the agent's words than the error's `message` carries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<String>,
    /// What the agent offers a person, such as `login` or `retry`: an open vocabulary.
    #[serde(default)]
    pub actions: Vec<String>,
    /// When the limit that refused the turn resets, in Unix epoch milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<u64>,
}

/// The `_sh.uniji/error` code of a failure the agent typed.
pub const SESSION_FAILURE: &str = "session_failure";

/// The `_sh.uniji/error` code for a resume whose agent no longer holds the conversation.
pub const CONTEXT_LOST: &str = "context_lost";

/// The `_sh.uniji/error` code for a resume that recut a session's deleted worktree branch.
pub const WORKTREE_RECUT: &str = "worktree_recut";

/// The `_sh.uniji/error` code for a resume that rebuilt a session's worktree without its
/// archived changes.
pub const WORKTREE_UNRESTORED: &str = "worktree_unrestored";

/// Closes the turn it carries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TurnEndBody {
    /// Why the turn ended: ACP's `StopReason`, an open vocabulary.
    pub stop_reason: String,
}

/// A refused mutation leaves the body as it was.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum MutationRefused {
    /// An append to a kind that does not grow by a chunk.
    #[error("this kind does not grow by a chunk")]
    DoesNotGrow,
    /// A patch to a kind that is never patched.
    #[error("this kind is never patched")]
    NotPatched,
    /// A chunk or a patch whose `sessionUpdate` is not the body's.
    #[error("the mutation names another kind")]
    KindMismatch,
    /// A chunk or a patch whose ACP id is not the body's.
    #[error("the mutation names another item")]
    IdMismatch,
    /// A chunk or a patched body that does not decode, with the reason.
    #[error("the mutation does not decode: {0}")]
    Invalid(String),
}

impl From<serde_json::Error> for MutationRefused {
    fn from(error: serde_json::Error) -> Self {
        Self::Invalid(error.to_string())
    }
}

impl EntryBody {
    /// The body's `sessionUpdate` tag.
    #[must_use]
    pub fn session_update(&self) -> &'static str {
        match self {
            Self::UserMessage(_) => USER_MESSAGE,
            Self::SessionMessage(_) => SESSION_MESSAGE,
            Self::AgentMessage(_) => AGENT_MESSAGE,
            Self::AgentThought(_) => AGENT_THOUGHT,
            Self::ToolCallUpdate(_) => TOOL_CALL_UPDATE,
            Self::PlanUpdate(_) => PLAN_UPDATE,
            Self::TerminalUpdate(_) => TERMINAL_UPDATE,
            Self::CompactionUpdate(_) => COMPACTION_UPDATE,
            Self::Permission(_) => PERMISSION,
            Self::Elicitation(_) => ELICITATION,
            Self::Error(_) => ERROR,
            Self::TurnEnd(_) => TURN_END,
            Self::Unknown(_) => UNKNOWN,
        }
    }

    /// The member naming the item's ACP id, and that id; `None` for a kind without one.
    /// `None` for a plan too: its `planId` is nested inside `plan`.
    #[must_use]
    pub fn acp_id(&self) -> Option<(&'static str, String)> {
        match self {
            Self::UserMessage(m) => Some(("messageId", m.message_id.to_string())),
            Self::SessionMessage(m) => Some(("messageId", m.message_id.to_string())),
            Self::AgentMessage(m) => Some(("messageId", m.message_id.to_string())),
            Self::AgentThought(m) => Some(("messageId", m.message_id.to_string())),
            Self::ToolCallUpdate(call) => Some(("toolCallId", call.tool_call_id.to_string())),
            Self::TerminalUpdate(t) => Some(("terminalId", t.terminal_id.to_string())),
            Self::CompactionUpdate(c) => Some(("compactionId", c.compaction_id.to_string())),
            Self::Permission(p) => Some(("permissionId", p.permission_id.clone())),
            Self::Elicitation(e) => Some(("elicitationId", e.elicitation_id.to_string())),
            Self::PlanUpdate(_) | Self::Error(_) | Self::TurnEnd(_) | Self::Unknown(_) => None,
        }
    }

    /// Where the item's ACP id sits in its body, which a patch repeats; `None` for a
    /// kind that is never patched.
    fn identity(&self) -> Option<&'static [&'static str]> {
        Some(match self {
            Self::UserMessage(_)
            | Self::SessionMessage(_)
            | Self::AgentMessage(_)
            | Self::AgentThought(_) => &["messageId"],
            Self::ToolCallUpdate(_) => &["toolCallId"],
            Self::PlanUpdate(_) => &["plan", "planId"],
            Self::TerminalUpdate(_) => &["terminalId"],
            Self::CompactionUpdate(_) => &["compactionId"],
            Self::Permission(_) => &["permissionId"],
            Self::Elicitation(_) => &["elicitationId"],
            Self::Error(_) | Self::TurnEnd(_) | Self::Unknown(_) => return None,
        })
    }

    /// Whether the kind grows by a chunk.
    #[must_use]
    pub fn grows(&self) -> bool {
        matches!(
            self,
            Self::UserMessage(_)
                | Self::SessionMessage(_)
                | Self::AgentMessage(_)
                | Self::AgentThought(_)
                | Self::ToolCallUpdate(_)
                | Self::TerminalUpdate(_)
                | Self::CompactionUpdate(_)
        )
    }

    /// The chunk that grows this item; `None` exactly when the kind does not grow.
    #[must_use]
    pub fn chunk_target(&self) -> Option<ChunkTarget> {
        let session_update = match self {
            Self::UserMessage(_) => "user_message_chunk",
            Self::SessionMessage(_) => "session_message_chunk",
            Self::AgentMessage(_) => "agent_message_chunk",
            Self::AgentThought(_) => "agent_thought_chunk",
            Self::ToolCallUpdate(_) => "tool_call_content_chunk",
            Self::TerminalUpdate(_) => "terminal_output_chunk",
            Self::CompactionUpdate(_) => "compaction_summary_chunk",
            _ => return None,
        };
        let (id_key, id) = self.acp_id()?;
        Some(ChunkTarget {
            session_update: session_update.to_string(),
            id_key: id_key.to_string(),
            id,
        })
    }

    /// Whether the kind is patched by an item update.
    #[must_use]
    pub fn is_patched(&self) -> bool {
        !matches!(self, Self::Error(_) | Self::TurnEnd(_) | Self::Unknown(_))
    }

    /// Whether the body is what a turn answers: a person's prompt or steer, or a message
    /// another session sent.
    #[must_use]
    pub fn is_prompt(&self) -> bool {
        matches!(self, Self::UserMessage(_) | Self::SessionMessage(_))
    }

    /// A prompt's body: a `session_message` when another session sent it, else the `user_message`.
    #[must_use]
    pub fn prompt(message: v2::UserMessage, sender: Option<SessionId>) -> Self {
        let Some(sender) = sender else {
            return Self::UserMessage(message);
        };
        let v2::UserMessage {
            message_id,
            content,
            meta,
            ..
        } = message;
        Self::SessionMessage(
            v2::SessionMessage::new(message_id)
                .sender_session_id(v2::SessionId::new(sender))
                .content(content)
                .meta(meta),
        )
    }

    /// The id of the prompt the body is; `None` for every other kind.
    #[must_use]
    pub fn prompt_message_id(&self) -> Option<&v2::MessageId> {
        match self {
            Self::UserMessage(v2::UserMessage { message_id, .. })
            | Self::SessionMessage(v2::SessionMessage { message_id, .. }) => Some(message_id),
            _ => None,
        }
    }

    /// A message's or thought's text blocks, joined; `None` for every other kind.
    #[must_use]
    pub fn text(&self) -> Option<String> {
        let (Self::UserMessage(v2::UserMessage { content, .. })
        | Self::SessionMessage(v2::SessionMessage { content, .. })
        | Self::AgentMessage(v2::AgentMessage { content, .. })
        | Self::AgentThought(v2::AgentThought { content, .. })) = self
        else {
            return None;
        };
        Some(
            content
                .value()
                .into_iter()
                .flatten()
                .filter_map(|block| match block {
                    v2::ContentBlock::Text(text) => Some(text.text.as_str()),
                    _ => None,
                })
                .collect(),
        )
    }

    /// Appends one chunk's content, sent to `target`.
    ///
    /// # Errors
    ///
    /// [`MutationRefused::KindMismatch`] when `target` names another kind's chunk,
    /// [`MutationRefused::IdMismatch`] when it names another item, and what
    /// [`EntryBody::grow`] refuses.
    pub fn append(&mut self, target: &ChunkTarget, chunk: &Value) -> Result<(), MutationRefused> {
        let own = self.chunk_target().ok_or(MutationRefused::DoesNotGrow)?;
        if target.session_update != own.session_update {
            return Err(MutationRefused::KindMismatch);
        }
        if *target != own {
            return Err(MutationRefused::IdMismatch);
        }
        self.grow(chunk).map(drop)
    }

    /// Appends one chunk's content to this item, and says what names it.
    ///
    /// # Errors
    ///
    /// [`MutationRefused::DoesNotGrow`] for a kind that does not grow, and
    /// [`MutationRefused::Invalid`] for a chunk that does not decode.
    pub fn grow(&mut self, chunk: &Value) -> Result<ChunkTarget, MutationRefused> {
        match self {
            Self::UserMessage(v2::UserMessage { content, .. })
            | Self::SessionMessage(v2::SessionMessage { content, .. })
            | Self::AgentMessage(v2::AgentMessage { content, .. })
            | Self::AgentThought(v2::AgentThought { content, .. }) => {
                push(content, serde_json::from_value(chunk.clone())?);
            }
            Self::ToolCallUpdate(call) => {
                push(&mut call.content, serde_json::from_value(chunk.clone())?);
            }
            Self::CompactionUpdate(compaction) => {
                push(
                    &mut compaction.summary,
                    serde_json::from_value(chunk.clone())?,
                );
            }
            Self::TerminalUpdate(terminal) => {
                let data: String = serde_json::from_value(chunk.clone())?;
                let mut bytes = match &terminal.output {
                    MaybeUndefined::Value(output) => decode_base64(&output.data)?,
                    _ => Vec::new(),
                };
                bytes.extend(decode_base64(&data)?);
                let encoded = BASE64.encode(bytes);
                match &mut terminal.output {
                    MaybeUndefined::Value(output) => output.data = encoded,
                    held => *held = MaybeUndefined::Value(v2::TerminalOutput::new(encoded)),
                }
            }
            Self::PlanUpdate(_)
            | Self::Permission(_)
            | Self::Elicitation(_)
            | Self::Error(_)
            | Self::TurnEnd(_)
            | Self::Unknown(_) => {}
        }
        self.chunk_target().ok_or(MutationRefused::DoesNotGrow)
    }

    /// Applies an item update's patch.
    ///
    /// # Errors
    ///
    /// A [`MutationRefused`] naming why, when the body is never patched, the patch
    /// names another kind or item, or the patched body does not decode.
    pub fn patch(&mut self, patch: &BodyPatch) -> Result<(), MutationRefused> {
        if !self.is_patched() {
            return Err(MutationRefused::NotPatched);
        }
        if patch.session_update() != Some(self.session_update()) {
            return Err(MutationRefused::KindMismatch);
        }
        let mut held = object(self);
        if let Some(path) = self.identity()
            && member(&patch.0, path) != member(&held, path)
        {
            return Err(MutationRefused::IdMismatch);
        }
        let by_key = self.patches_meta_by_key();
        for (key, value) in &patch.0 {
            match value {
                Value::Object(keys) if by_key && key == META => patch_meta(&mut held, keys),
                Value::Null => {
                    held.remove(key);
                }
                // ACP's types decode a malformed `_meta` as omitted (`DefaultOnError`).
                _ if by_key && key == META => {}
                _ => {
                    held.insert(key.clone(), value.clone());
                }
            }
        }
        // The inherent decoder: the trait's falls back to a placeholder and refuses nothing.
        *self = Self::deserialize(Value::Object(held))?;
        Ok(())
    }

    /// A plan's `_meta` is not a patch: an update replaces it whole.
    /// <https://agentclientprotocol.com/protocol/v2/extensibility#metadata-patches>
    fn patches_meta_by_key(&self) -> bool {
        !matches!(self, Self::PlanUpdate(_))
    }
}

const META: &str = "_meta";

/// <https://agentclientprotocol.com/protocol/v2/extensibility#metadata-patches>
fn patch_meta(held: &mut Map<String, Value>, keys: &Map<String, Value>) {
    let meta = match held.remove(META) {
        Some(Value::Object(meta)) => meta,
        _ => Map::new(),
    };
    let meta = keys.iter().fold(meta, |mut meta, (key, value)| {
        if value.is_null() {
            meta.remove(key);
        } else {
            meta.insert(key.clone(), value.clone());
        }
        meta
    });
    held.insert(META.to_string(), Value::Object(meta));
}

/// The `_meta` patch turning `held` into `next`: the keys that changed, and `null`
/// for each key that went; `null` when `next` has none, so both sides end equal.
fn meta_between(held: Option<&Value>, next: Option<&Value>) -> Option<Value> {
    let (Some(Value::Object(held)), Some(Value::Object(next))) = (held, next) else {
        return (held != next).then(|| next.cloned().unwrap_or(Value::Null));
    };
    let mut changed: Map<String, Value> = next
        .iter()
        .filter(|(key, value)| held.get(*key) != Some(*value))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    for key in held.keys().filter(|key| !next.contains_key(*key)) {
        changed.insert(key.clone(), Value::Null);
    }
    (!changed.is_empty()).then_some(Value::Object(changed))
}

fn member<'a>(members: &'a Map<String, Value>, path: &[&str]) -> Option<&'a Value> {
    let (first, rest) = path.split_first()?;
    rest.iter()
        .try_fold(members.get(*first)?, |held, key| held.get(*key))
}

fn decode_base64(data: &str) -> Result<Vec<u8>, MutationRefused> {
    BASE64
        .decode(data)
        .map_err(|error| MutationRefused::Invalid(error.to_string()))
}

fn push<T>(content: &mut MaybeUndefined<Vec<T>>, next: T) {
    match content {
        MaybeUndefined::Value(items) => items.push(next),
        _ => *content = MaybeUndefined::Value(vec![next]),
    }
}

/// A patch to an entry's body: a null member clears it, an absent one keeps it,
/// and `_meta` patches one key at a time the same way, as ACP's metadata patches do,
/// except a plan's, which an update replaces whole.
/// Always carries the tag and the item's ACP id, as ACP's item updates do.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BodyPatch(pub Map<String, Value>);

impl BodyPatch {
    /// The patch turning `held` into `next`, both the same item; `None` when nothing changed.
    /// A patch never changes an item's id, so a change to an [`EntryBody::acp_id`] alone is
    /// `None`; a plan's `planId`, nested in `plan`, diffs as a change `patch` refuses.
    #[must_use]
    pub fn between(held: &EntryBody, next: &EntryBody) -> Option<Self> {
        let (held, next_members) = (object(held), object(next));
        let mut members: Map<String, Value> = next_members
            .iter()
            .filter(|(key, value)| held.get(*key) != Some(*value))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        for key in held.keys().filter(|key| !next_members.contains_key(*key)) {
            members.insert(key.clone(), Value::Null);
        }
        if next.patches_meta_by_key() {
            match meta_between(held.get(META), next_members.get(META)) {
                Some(meta) => members.insert(META.to_string(), meta),
                None => members.remove(META),
            };
        }
        let id = next.acp_id();
        members.remove(TAG);
        if let Some((key, _)) = &id {
            members.remove(*key);
        }
        if members.is_empty() {
            return None;
        }
        members.insert(TAG.to_string(), Value::from(next.session_update()));
        if let Some((key, value)) = id {
            members.insert(key.to_string(), Value::String(value));
        }
        // ACP's updates require these; without one a bare client cannot read the patch.
        let required = match next {
            EntryBody::CompactionUpdate(_) => Some("status"),
            EntryBody::PlanUpdate(_) => Some("plan"),
            _ => None,
        };
        if let Some((key, value)) = required.and_then(|key| next_members.get_key_value(key)) {
            members.insert(key.clone(), value.clone());
        }
        Some(Self(members))
    }

    /// A patch carrying every member of the body.
    #[must_use]
    pub fn whole(body: &EntryBody) -> Self {
        Self(object(body))
    }

    /// The patch's `sessionUpdate` tag, when it carries one.
    #[must_use]
    pub fn session_update(&self) -> Option<&str> {
        self.0.get(TAG).and_then(Value::as_str)
    }
}

/// Null-free: a cleared member is absent, as `patch` leaves it, so a diff never re-sends it.
fn object(body: &EntryBody) -> Map<String, Value> {
    match serde_json::to_value(body) {
        Ok(Value::Object(members)) => members.into_iter().filter(|(_, v)| !v.is_null()).collect(),
        _ => Map::from_iter([(TAG.to_string(), Value::from(body.session_update()))]),
    }
}

impl JsonSchema for BodyPatch {
    fn schema_name() -> Cow<'static, str> {
        "BodyPatch".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "description": "A patch to an entry's body. A null member clears it; an absent one keeps it.",
            "type": "object",
            "properties": { "sessionUpdate": { "type": "string" } },
            "required": ["sessionUpdate"],
            "additionalProperties": true
        })
    }
}

/// The ACP chunk an entry grows by: its tag, and the item's ACP id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ChunkTarget {
    /// The chunk's `sessionUpdate` tag, such as `agent_message_chunk`.
    pub session_update: String,
    /// The member naming the item's ACP id, such as `messageId`.
    pub id_key: String,
    /// The item's ACP id.
    pub id: String,
}

const CHUNK_ID_KEYS: &[(&str, &str)] = &[
    ("user_message_chunk", "messageId"),
    ("session_message_chunk", "messageId"),
    ("agent_message_chunk", "messageId"),
    ("agent_thought_chunk", "messageId"),
    ("tool_call_content_chunk", "toolCallId"),
    ("terminal_output_chunk", "terminalId"),
    ("compaction_summary_chunk", "compactionId"),
];

impl ChunkTarget {
    /// The target an ACP chunk update names; `None` for any other update.
    #[must_use]
    pub fn of_update(update: &Value) -> Option<Self> {
        let tag = update.get(TAG)?.as_str()?;
        let (session_update, id_key) = CHUNK_ID_KEYS.iter().find(|(chunk, _)| *chunk == tag)?;
        let id = update.get(*id_key)?.as_str()?;
        Some(Self {
            session_update: (*session_update).to_string(),
            id_key: (*id_key).to_string(),
            id: id.to_string(),
        })
    }

    /// The member the chunk's content rides under.
    #[must_use]
    pub fn member(&self) -> &'static str {
        if self.session_update == "terminal_output_chunk" {
            "data"
        } else {
            "content"
        }
    }
}

/// Adds one whole entry at the end of a transcript.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TranscriptEntryNotification {
    /// The session whose transcript grows.
    pub session_id: SessionId,
    /// The entry added.
    pub entry: TranscriptEntry,
}

/// Appends one chunk to the named entry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TranscriptAppendNotification {
    /// The session whose transcript holds the entry.
    pub session_id: SessionId,
    /// The entry the chunk continues.
    pub entry_id: EntryId,
    /// The chunk's tag and the item's ACP id.
    pub target: ChunkTarget,
    /// The chunk: a content block, a tool call's content, or a terminal's base64 bytes.
    #[schemars(schema_with = "chunk_schema")]
    pub content: Value,
    /// When the chunk arrived; 0 when unknown.
    #[serde(default)]
    pub at: u64,
}

fn chunk_schema(generator: &mut SchemaGenerator) -> Schema {
    json_schema!({
        "anyOf": [
            generator.subschema_for::<v2::ContentBlock>(),
            generator.subschema_for::<v2::ToolCallContent>(),
            { "type": "string", "contentEncoding": "base64" },
        ]
    })
}

/// Patches the named entry's body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TranscriptUpdateNotification {
    /// The session whose transcript holds the entry.
    pub session_id: SessionId,
    /// The entry patched.
    pub entry_id: EntryId,
    /// The patch to its body.
    pub body: BodyPatch,
    /// When the patch was made; 0 when unknown.
    #[serde(default)]
    pub at: u64,
}

/// A scheduled job's output arriving as a prompt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Delivery {
    /// The job's name.
    pub name: String,
}

/// Marks a message as a scheduled job's output.
#[must_use]
pub fn mark_delivery(message: v2::UserMessage, delivery: &Delivery) -> v2::UserMessage {
    with_message_meta(message, |held| held.delivery = Some(delivery.clone()))
}

/// The scheduled job a message is the output of, when it carries a readable mark.
#[must_use]
pub fn delivery(message: &v2::UserMessage) -> Option<Delivery> {
    user_message_member(message, "delivery")
}

/// What Uniji marks on a message chunk, under `sh.uniji/message`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MessageMeta {
    /// The scheduled job a prompt is the output of.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<Delivery>,
    /// The file links in an agent message's text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub links: Option<Vec<crate::file_link::FileLink>>,
    /// The sessions an agent message's text names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_links: Option<Vec<crate::session_mention::SessionMention>>,
    /// A thought that reports progress rather than reasoning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_update: Option<bool>,
}

/// What Uniji marks on a diff's change, under `sh.uniji/diffChange`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DiffChangeMeta {
    /// The hunks are numbered from 1, not placed in the file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unplaced: Option<bool>,
}

/// What Uniji marks on a resource link to media, under `sh.uniji/media`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MediaMeta {
    /// In pixels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    /// In pixels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
}

/// Puts `keys` in the message's `_meta` beside `sh.uniji/message`, replacing a key it holds.
#[must_use]
pub fn with_meta_keys(message: v2::UserMessage, keys: Map<String, Value>) -> v2::UserMessage {
    if keys.is_empty() {
        return message;
    }
    let mut held = match &message.meta {
        MaybeUndefined::Value(held) => held.clone(),
        _ => Map::new(),
    };
    held.extend(keys);
    message.meta(Some(held))
}

fn with_message_meta(
    message: v2::UserMessage,
    change: impl FnOnce(&mut MessageMeta),
) -> v2::UserMessage {
    let mut held = match &message.meta {
        MaybeUndefined::Value(held) => Some(held.clone()),
        _ => None,
    };
    meta::update(&mut held, key::MESSAGE, change);
    message.meta(held)
}

fn user_message_member<T: DeserializeOwned>(message: &v2::UserMessage, name: &str) -> Option<T> {
    let MaybeUndefined::Value(held) = &message.meta else {
        return None;
    };
    serde_json::from_value(meta::member(Some(held), key::MESSAGE, name)?.clone()).ok()
}

/// Reads an ACP v1 value as its v2 type, through JSON.
/// Only for shapes ACP v1 and v2 spell alike on the wire.
///
/// # Errors
///
/// The [`serde_json::Error`] of a value that does not read as the v2 type.
pub fn lift_v1<T: Serialize, U: DeserializeOwned>(value: &T) -> Result<U, serde_json::Error> {
    serde_json::from_value(serde_json::to_value(value)?)
}

/// Says a session's transcript no longer extends what was served, so a client
/// holding it discards it and re-reads it with `_sh.uniji/session/open`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TranscriptReplacedNotification {
    /// The session whose transcript was replaced.
    pub session_id: SessionId,
}

/// ACP's `plan_removed`, live only: the *Transcript* page, § `plan_update`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PlanRemovedNotification {
    /// The session whose plan was removed.
    pub session_id: SessionId,
    /// ACP's removal, unchanged, flattened beside the id.
    #[serde(flatten)]
    pub removed: v2::PlanRemoved,
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    fn body(value: Value) -> EntryBody {
        serde_json::from_value(value).expect("a body decodes")
    }

    fn wire(body: &EntryBody) -> Value {
        serde_json::to_value(body).expect("a body serialises")
    }

    fn patch(value: Value) -> BodyPatch {
        serde_json::from_value(value).expect("a patch decodes")
    }

    #[test]
    fn an_entry_serialises_camel_case_with_its_body_tagged_session_update() {
        let entry = TranscriptEntry {
            id: 8,
            turn: 1,
            recorded_at: 5,
            updated_at: 0,
            body: EntryBody::AgentMessage(
                v2::AgentMessage::new("msg_3")
                    .content(vec![v2::ContentBlock::Text(v2::TextContent::new("Sure"))]),
            ),
        };
        let expected = json!({
            "id": 8, "turn": 1, "recordedAt": 5, "updatedAt": 0,
            "body": {
                "sessionUpdate": "agent_message",
                "messageId": "msg_3",
                "content": [{"type": "text", "text": "Sure"}]
            }
        });
        assert_eq!(serde_json::to_value(&entry).unwrap(), expected);
        assert_eq!(
            serde_json::from_value::<TranscriptEntry>(expected).unwrap(),
            entry
        );
    }

    #[test]
    fn an_entry_reads_its_absent_turn_and_stamps_as_zero() {
        let entry: TranscriptEntry = serde_json::from_value(json!({
            "id": 1, "body": {"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "end_turn"},
        }))
        .unwrap();
        assert_eq!(
            (entry.id, entry.turn, entry.recorded_at, entry.updated_at),
            (1, 0, 0, 0)
        );
    }

    #[test]
    fn an_entry_without_a_positive_id_does_not_decode() {
        let body = json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "end_turn"});
        for entry in [
            json!({"body": body}),
            json!({"id": 0, "body": body}),
            json!({"id": null, "body": body}),
            json!({"id": "1", "body": body}),
        ] {
            assert!(
                serde_json::from_value::<TranscriptEntry>(entry.clone()).is_err(),
                "{entry}"
            );
        }
    }

    #[test]
    fn an_unheard_of_session_update_decodes_as_unknown_and_is_relayed_raw() {
        let newer = json!({"sessionUpdate": "hologram", "x": 1});
        let decoded = body(newer.clone());
        assert_eq!(
            decoded,
            EntryBody::Unknown(UnknownBody::relayed(newer.clone()))
        );
        assert_eq!(wire(&decoded), newer);
        assert_eq!(body(wire(&decoded)), decoded);
        let wrapped = json!({"sessionUpdate": "_sh.uniji/unknown", "update": newer});
        assert_eq!(
            wire(&body(wrapped)),
            newer,
            "a wrapped unknown tag from an older server is relayed raw too"
        );
        let bare = json!({"sessionUpdate": "_sh.uniji/unknown"});
        assert_eq!(
            body(bare.clone()),
            EntryBody::Unknown(UnknownBody::relayed(bare)),
            "a body without the one member every placeholder carries is unreadable like any other"
        );
    }

    #[test]
    fn an_unknown_tag_is_relayed_byte_for_byte() {
        let raw = r#"{"sessionUpdate":"hologram","x":1,"nested":{"y":[true,null]}}"#;
        let decoded: EntryBody = serde_json::from_str(raw).unwrap();
        assert_eq!(
            decoded,
            EntryBody::Unknown(UnknownBody::relayed(
                json!({"sessionUpdate": "hologram", "x": 1, "nested": {"y": [true, null]}})
            ))
        );
        assert_eq!(serde_json::to_string(&decoded).unwrap(), raw);
    }

    #[test]
    fn a_known_tag_that_does_not_decode_reads_as_unknown_holding_it_whole() {
        let sent = json!({"sessionUpdate": "_sh.uniji/error", "message": 3});
        assert_eq!(
            body(sent.clone()),
            EntryBody::Unknown(UnknownBody::relayed(sent.clone()))
        );
        assert_eq!(
            wire(&body(sent.clone())),
            json!({"sessionUpdate": "_sh.uniji/unknown", "update": sent})
        );
    }

    #[test]
    fn only_an_unknown_tag_goes_raw_and_the_rest_keeps_the_wrapper() {
        for update in [
            json!({"sessionUpdate": "agent_message_chunk", "content": 3}),
            json!({"sessionUpdate": "usage_update", "used": "lots"}),
            json!({"sessionUpdate": "tool_call", "toolCallId": 3}),
            json!({"sessionUpdate": "plan", "entries": 3}),
            json!({"sessionUpdate": "current_mode_update", "currentModeId": 3}),
            json!({"sessionUpdate": "tool_call_update"}),
            json!({"sessionUpdate": "_sh.uniji/unknown"}),
            json!({"sessionUpdate": 7}),
            json!({"kind": "hologram"}),
            json!("hologram"),
            Value::Null,
        ] {
            let held = EntryBody::Unknown(UnknownBody::relayed(update.clone()));
            assert_eq!(
                wire(&held),
                json!({"sessionUpdate": "_sh.uniji/unknown", "update": update}),
                "{update}"
            );
        }
    }

    #[test]
    fn the_acp_tags_are_read_from_its_schema() {
        for tag in [
            "agent_message_chunk",
            "state_update",
            "usage_update",
            "tool_call_update",
            "session_info_update",
            "tool_call",
            "plan",
            "current_mode_update",
        ] {
            assert!(ACP_UPDATE_TAGS.contains(tag), "{tag}");
        }
        assert!(!ACP_UPDATE_TAGS.contains("hologram"));
    }

    #[test]
    fn a_body_with_no_tag_does_not_decode() {
        let untagged = serde_json::from_value::<EntryBody>(json!({"kind": "hologram"}));
        assert!(untagged.is_err());
    }

    #[test]
    fn an_unknown_body_keeps_its_envelope() {
        let entry: TranscriptEntry = serde_json::from_value(json!({
            "id": 4, "turn": 2, "recordedAt": 9, "updatedAt": 10,
            "body": {"sessionUpdate": "hologram"}
        }))
        .unwrap();
        assert_eq!(
            (entry.id, entry.turn, entry.recorded_at, entry.updated_at),
            (4, 2, 9, 10)
        );
        assert_eq!(
            entry.body,
            EntryBody::Unknown(UnknownBody::relayed(json!({"sessionUpdate": "hologram"})))
        );
    }

    #[test]
    fn two_text_chunks_make_two_blocks() {
        let mut held = body(json!({
            "sessionUpdate": "agent_message", "messageId": "m",
            "content": [{"type": "text", "text": "Hel"}]
        }));
        held.grow(&json!({"type": "text", "text": "lo"})).unwrap();
        assert_eq!(
            wire(&held)["content"],
            json!([{"type": "text", "text": "Hel"}, {"type": "text", "text": "lo"}])
        );
        assert_eq!(held.text().as_deref(), Some("Hello"));
    }

    #[test]
    fn two_content_items_make_two_items() {
        let mut held = body(json!({
            "sessionUpdate": "tool_call_update", "toolCallId": "c1",
            "content": [{"type": "content", "content": {"type": "text", "text": "ru"}}]
        }));
        held.grow(&json!({"type": "content", "content": {"type": "text", "text": "nning"}}))
            .unwrap();
        assert_eq!(
            wire(&held)["content"],
            json!([
                {"type": "content", "content": {"type": "text", "text": "ru"}},
                {"type": "content", "content": {"type": "text", "text": "nning"}}
            ])
        );
    }

    #[test]
    fn a_non_text_chunk_is_added_at_the_end() {
        let mut held = body(json!({
            "sessionUpdate": "user_message", "messageId": "m",
            "content": [{"type": "text", "text": "see"}]
        }));
        let link = json!({"type": "resource_link", "name": "a.png", "uri": "uniji://media/YQ"});
        held.grow(&link).unwrap();
        held.grow(&json!({"type": "text", "text": "and"})).unwrap();
        assert_eq!(
            wire(&held)["content"],
            json!([
                {"type": "text", "text": "see"},
                link,
                {"type": "text", "text": "and"}
            ])
        );
    }

    #[test]
    fn text_joins_a_messages_text_blocks_and_skips_the_rest() {
        let message = body(json!({
            "sessionUpdate": "agent_message", "messageId": "m",
            "content": [
                {"type": "text", "text": "see "},
                {"type": "resource_link", "name": "a.png", "uri": "uniji://media/YQ"},
                {"type": "text", "text": "this"}
            ]
        }));
        assert_eq!(message.text().as_deref(), Some("see this"));
        let empty = body(json!({"sessionUpdate": "agent_thought", "messageId": "t"}));
        assert_eq!(empty.text().as_deref(), Some(""));
        let call = body(json!({"sessionUpdate": "tool_call_update", "toolCallId": "c1"}));
        assert_eq!(call.text(), None);
    }

    #[test]
    fn a_kind_that_does_not_grow_refuses_a_chunk() {
        let mut plan = body(json!({
            "sessionUpdate": "plan_update",
            "plan": {"type": "items", "planId": "p", "entries": []}
        }));
        let chunk = json!({"type": "text", "text": "x"});
        assert_eq!(plan.grow(&chunk), Err(MutationRefused::DoesNotGrow));
        let mut error = body(json!({"sessionUpdate": "_sh.uniji/error", "message": "m"}));
        assert_eq!(error.grow(&chunk), Err(MutationRefused::DoesNotGrow));
    }

    #[test]
    fn a_null_member_clears_and_an_absent_one_keeps() {
        let mut held = body(json!({
            "sessionUpdate": "tool_call_update", "toolCallId": "c1",
            "title": "Edit", "status": "pending"
        }));
        held.patch(&patch(json!({
            "sessionUpdate": "tool_call_update", "toolCallId": "c1", "title": null
        })))
        .unwrap();
        assert_eq!(
            wire(&held),
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "pending"})
        );
    }

    #[test]
    fn a_patch_replaces_an_array_whole() {
        let mut held = body(json!({
            "sessionUpdate": "agent_message", "messageId": "m",
            "content": [{"type": "text", "text": "a"}, {"type": "text", "text": "b"}]
        }));
        held.patch(&patch(json!({
            "sessionUpdate": "agent_message", "messageId": "m",
            "content": [{"type": "text", "text": "c"}]
        })))
        .unwrap();
        assert_eq!(
            wire(&held)["content"],
            json!([{"type": "text", "text": "c"}])
        );
    }

    #[test]
    fn a_patch_of_another_kind_or_id_is_refused() {
        let held = body(json!({"sessionUpdate": "tool_call_update", "toolCallId": "c1"}));
        let mut target = held.clone();
        assert_eq!(
            target.patch(&patch(
                json!({"sessionUpdate": "agent_message", "messageId": "c1"})
            )),
            Err(MutationRefused::KindMismatch)
        );
        assert_eq!(
            target.patch(&patch(
                json!({"sessionUpdate": "tool_call_update", "toolCallId": "c2"})
            )),
            Err(MutationRefused::IdMismatch)
        );
        assert_eq!(target, held);
        let mut error = body(json!({"sessionUpdate": "_sh.uniji/error", "message": "m"}));
        assert_eq!(
            error.patch(&patch(
                json!({"sessionUpdate": "_sh.uniji/error", "message": "n"})
            )),
            Err(MutationRefused::NotPatched)
        );
    }

    #[test]
    fn between_patches_held_into_next_and_always_names_the_id() {
        let pairs = [
            (
                json!({"sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "pending", "title": "Edit"}),
                json!({"sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "completed"}),
            ),
            (
                json!({"sessionUpdate": "agent_message", "messageId": "m"}),
                json!({"sessionUpdate": "agent_message", "messageId": "m", "content": [{"type": "text", "text": "x"}]}),
            ),
            (
                json!({"sessionUpdate": "_sh.uniji/permission", "permissionId": "p", "title": "Write", "options": [], "requestedAt": 1}),
                json!({"sessionUpdate": "_sh.uniji/permission", "permissionId": "p", "title": "Write", "options": [], "requestedAt": 1,
                       "outcome": {"outcome": "cancelled"}, "decidedAt": 2}),
            ),
        ];
        for (held, next) in pairs {
            let (mut held, next) = (body(held), body(next));
            let diff = BodyPatch::between(&held, &next).expect("the bodies differ");
            assert_eq!(diff.session_update(), Some(next.session_update()));
            let (key, id) = next.acp_id().expect("each kind here has an ACP id");
            assert_eq!(diff.0.get(key), Some(&Value::String(id)));
            held.patch(&diff).unwrap();
            assert_eq!(held, next);
        }
        let removed = BodyPatch::between(
            &body(
                json!({"sessionUpdate": "tool_call_update", "toolCallId": "c1", "title": "Edit"}),
            ),
            &body(json!({"sessionUpdate": "tool_call_update", "toolCallId": "c1"})),
        )
        .unwrap();
        assert_eq!(removed.0.get("title"), Some(&Value::Null));
    }

    #[test]
    fn a_compaction_patch_always_carries_the_status_acp_requires() {
        let held = body(json!({
            "sessionUpdate": "compaction_update", "compactionId": "cmp_1", "status": "completed"
        }));
        let next = body(json!({
            "sessionUpdate": "compaction_update", "compactionId": "cmp_1", "status": "completed",
            "error": "context still too large"
        }));
        let diff = BodyPatch::between(&held, &next).expect("the bodies differ");
        assert_eq!(diff.0.get("status"), Some(&json!("completed")));
        let as_acp: Result<v2::CompactionUpdate, _> = serde_json::from_value(Value::Object(diff.0));
        assert!(as_acp.is_ok(), "{as_acp:?}");
    }

    #[test]
    fn a_meta_patch_drops_a_null_key_and_keeps_an_absent_one() {
        let mut held = body(json!({
            "sessionUpdate": "agent_message", "messageId": "m",
            "_meta": {"sh.uniji/message": {"progressUpdate": true}, "vendor": {"trace": "t"}}
        }));
        held.patch(&patch(json!({
            "sessionUpdate": "agent_message", "messageId": "m",
            "_meta": {"sh.uniji/message": null, "other": 1}
        })))
        .unwrap();
        assert_eq!(
            wire(&held)["_meta"],
            json!({"vendor": {"trace": "t"}, "other": 1})
        );
        held.patch(&patch(json!({
            "sessionUpdate": "agent_message", "messageId": "m", "_meta": null
        })))
        .unwrap();
        assert_eq!(wire(&held).get("_meta"), None);
    }

    #[test]
    fn a_plans_meta_is_replaced_whole() {
        let plan = |meta: Value| {
            body(json!({
                "sessionUpdate": "plan_update",
                "plan": {"type": "items", "planId": "p", "entries": []}, "_meta": meta
            }))
        };
        let mut held = plan(json!({"a": 1, "b": 2}));
        let next = plan(json!({"a": 3}));
        let diff = BodyPatch::between(&held, &next).expect("the bodies differ");
        assert_eq!(diff.0.get("_meta"), Some(&json!({"a": 3})));
        held.patch(&diff).unwrap();
        assert_eq!(held, next);
    }

    #[test]
    fn a_meta_that_is_not_an_object_reads_as_left_out() {
        let held = body(json!({
            "sessionUpdate": "agent_message", "messageId": "m", "_meta": {"a": 1}
        }));
        let mut target = held.clone();
        target
            .patch(&patch(
                json!({"sessionUpdate": "agent_message", "messageId": "m", "_meta": []}),
            ))
            .unwrap();
        assert_eq!(target, held);
    }

    #[test]
    fn between_sends_only_the_meta_keys_that_changed() {
        let message = |meta: Value| {
            body(json!({"sessionUpdate": "agent_message", "messageId": "m", "_meta": meta}))
        };
        let held = message(json!({"sh.uniji/message": {"progressUpdate": true}, "vendor": 1}));
        let next = message(json!({"vendor": 1, "added": 2}));
        let diff = BodyPatch::between(&held, &next).expect("the bodies differ");
        assert_eq!(
            diff.0.get("_meta"),
            Some(&json!({"sh.uniji/message": null, "added": 2}))
        );
        let mut patched = held.clone();
        patched.patch(&diff).unwrap();
        assert_eq!(patched, next);

        let bare = body(json!({"sessionUpdate": "agent_message", "messageId": "m"}));
        let cleared = BodyPatch::between(&held, &bare).expect("the bodies differ");
        assert_eq!(cleared.0.get("_meta"), Some(&Value::Null));
        let mut patched = held;
        patched.patch(&cleared).unwrap();
        assert_eq!(patched, bare);
        assert_eq!(BodyPatch::between(&next, &next.clone()), None);
    }

    #[test]
    fn a_patch_never_changes_an_items_id() {
        let call = |id: &str| {
            body(
                json!({"sessionUpdate": "tool_call_update", "toolCallId": id, "status": "pending"}),
            )
        };
        let (held, next) = (call("c1"), call("c2"));
        assert_eq!(BodyPatch::between(&held, &next), None);
        assert!(matches!(
            held.clone().patch(&BodyPatch::whole(&next)),
            Err(MutationRefused::IdMismatch)
        ));

        let plan = |id: &str| {
            body(json!({
                "sessionUpdate": "plan_update",
                "plan": {"type": "items", "planId": id, "entries": []}
            }))
        };
        let (held, next) = (plan("p1"), plan("p2"));
        let diff = BodyPatch::between(&held, &next).expect("a nested id diffs");
        assert!(matches!(
            held.clone().patch(&diff),
            Err(MutationRefused::IdMismatch)
        ));
    }

    #[test]
    fn between_identical_bodies_is_none() {
        let call = body(
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "pending"}),
        );
        assert_eq!(BodyPatch::between(&call, &call.clone()), None);
    }

    #[test]
    fn between_an_absent_member_and_a_null_one_is_none() {
        let absent = body(json!({"sessionUpdate": "tool_call_update", "toolCallId": "c1"}));
        let null =
            body(json!({"sessionUpdate": "tool_call_update", "toolCallId": "c1", "title": null}));
        assert_eq!(BodyPatch::between(&absent, &null), None);
        assert_eq!(BodyPatch::between(&null, &absent), None);
    }

    #[test]
    fn a_between_patch_clearing_a_member_settles_in_one_step() {
        let mut held = body(json!({
            "sessionUpdate": "tool_call_update", "toolCallId": "c1", "title": "Edit", "status": "pending"
        }));
        let next = body(json!({
            "sessionUpdate": "tool_call_update", "toolCallId": "c1", "title": null, "status": "completed"
        }));
        let diff = BodyPatch::between(&held, &next).expect("the bodies differ");
        assert_eq!(diff.0.get("title"), Some(&Value::Null));
        held.patch(&diff).unwrap();
        assert_eq!(BodyPatch::whole(&held), BodyPatch::whole(&next));
        assert_eq!(BodyPatch::between(&held, &next), None);
    }

    #[test]
    fn whole_omits_a_null_member() {
        let null =
            body(json!({"sessionUpdate": "tool_call_update", "toolCallId": "c1", "title": null}));
        assert!(!BodyPatch::whole(&null).0.contains_key("title"));
    }

    #[test]
    fn whole_carries_every_member() {
        let call = body(
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "pending"}),
        );
        let whole = BodyPatch::whole(&call);
        assert_eq!(Value::Object(whole.0), wire(&call));
    }

    /// The permission entry carries the request as the push does, `_meta` included.
    #[test]
    fn a_permission_entry_carries_the_requests_meta() {
        let raw = json!({
            "sessionUpdate": "_sh.uniji/permission", "permissionId": "perm-1", "title": "",
            "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}],
            "_meta": {"vendor": {"trace": "t-1"}}, "requestedAt": 7
        });
        let body: EntryBody = serde_json::from_value(raw.clone()).expect("decodes");
        let EntryBody::Permission(permission) = &body else {
            panic!("a permission entry: {body:?}");
        };
        assert_eq!(
            permission.meta.as_ref().and_then(|meta| meta.get("vendor")),
            Some(&json!({"trace": "t-1"}))
        );
        assert_eq!(wire(&body), raw);
    }

    /// The elicitation entry keeps `mode` and `_meta` as the agent sent them; an
    /// entry recorded before either was kept reads as form mode.
    #[test]
    fn an_elicitation_entry_carries_the_requests_mode_and_meta() {
        let raw = json!({
            "sessionUpdate": "_sh.uniji/elicitation", "elicitationId": "elicitation-1",
            "mode": "form", "message": "Which?",
            "requestedSchema": {"type": "object", "properties": {"ok": {"type": "boolean"}}},
            "_meta": {"vendor": 1}, "requestedAt": 7
        });
        let body: EntryBody = serde_json::from_value(raw.clone()).expect("decodes");
        assert_eq!(wire(&body), raw);
        let page = json!({
            "sessionUpdate": "_sh.uniji/elicitation", "elicitationId": "elicitation-2",
            "mode": "url", "message": "Sign in", "url": "https://example.com/device",
            "requestedAt": 7
        });
        let body: EntryBody = serde_json::from_value(page.clone()).expect("decodes");
        assert_eq!(wire(&body), page, "a page carries no form");

        let mut earlier = raw;
        let earlier_object = earlier.as_object_mut().expect("an object");
        earlier_object.remove("mode");
        earlier_object.remove("_meta");
        let EntryBody::Elicitation(elicitation) = serde_json::from_value(earlier).expect("decodes")
        else {
            panic!("an elicitation entry");
        };
        assert_eq!(elicitation.mode, RaisedMode::Form);
        assert_eq!(elicitation.meta, None);
    }

    #[test]
    fn a_pending_permission_omits_outcome_and_decided_at() {
        let pending = EntryBody::Permission(PermissionBody {
            permission_id: "perm-1".to_string(),
            title: "Write src/lib.rs".to_string(),
            description: None,
            subject: None,
            options: vec![],
            meta: None,
            outcome: None,
            requested_at: 7,
            decided_at: None,
        });
        assert_eq!(
            wire(&pending),
            json!({
                "sessionUpdate": "_sh.uniji/permission", "permissionId": "perm-1",
                "title": "Write src/lib.rs", "options": [], "requestedAt": 7
            })
        );
    }

    #[test]
    fn an_error_body_carries_its_code_only_when_given() {
        let bare = EntryBody::Error(ErrorBody {
            message: "Rate limit reached".to_string(),
            code: None,
            failure: None,
        });
        assert_eq!(
            wire(&bare),
            json!({"sessionUpdate": "_sh.uniji/error", "message": "Rate limit reached"})
        );
        let coded = EntryBody::Error(ErrorBody {
            message: "Rate limit reached".to_string(),
            code: Some("rate_limit".to_string()),
            failure: None,
        });
        assert_eq!(wire(&coded)["code"], json!("rate_limit"));
        assert!(wire(&coded).get("failure").is_none());
    }

    #[test]
    fn an_error_body_carries_a_typed_failure_with_its_actions() {
        let wire_shape = json!({
            "sessionUpdate": "_sh.uniji/error", "message": "The agent is temporarily rate limited.",
            "code": "session_failure",
            "failure": {"category": "limit", "reason": "rate_limit", "actions": ["retry"]}
        });
        let held = body(wire_shape.clone());
        let EntryBody::Error(error) = &held else {
            panic!("an _sh.uniji/error, got {held:?}");
        };
        let failure = error.failure.as_ref().expect("the failure decodes");
        assert_eq!(failure.category, "limit");
        assert_eq!(failure.actions, ["retry"]);
        assert_eq!(wire(&held), wire_shape);
    }

    #[test]
    fn a_failure_without_actions_decodes_with_none() {
        let held = body(json!({
            "sessionUpdate": "_sh.uniji/error", "message": "m", "failure": {"category": "limit"}
        }));
        let EntryBody::Error(error) = held else {
            panic!("an _sh.uniji/error");
        };
        assert_eq!(error.failure.map(|failure| failure.actions), Some(vec![]));
    }

    #[test]
    fn a_compaction_round_trips_and_grows_its_summary() {
        let wire_shape = json!({
            "sessionUpdate": "compaction_update", "compactionId": "cmp_1",
            "status": "in_progress", "summary": [{"type": "text", "text": "Kept "}]
        });
        let mut held = body(wire_shape.clone());
        assert!(matches!(held, EntryBody::CompactionUpdate(_)));
        assert_eq!(wire(&held), wire_shape);
        assert_eq!(held.acp_id(), Some(("compactionId", "cmp_1".to_string())));
        held.grow(&json!({"type": "text", "text": "the plan."}))
            .unwrap();
        assert_eq!(
            wire(&held)["summary"],
            json!([{"type": "text", "text": "Kept "}, {"type": "text", "text": "the plan."}])
        );
        held.patch(&patch(json!({
            "sessionUpdate": "compaction_update", "compactionId": "cmp_1", "status": "completed"
        })))
        .unwrap();
        assert_eq!(wire(&held)["status"], json!("completed"));
    }

    #[test]
    fn a_terminal_output_chunk_appends_its_bytes() {
        let mut held = body(json!({
            "sessionUpdate": "terminal_update", "terminalId": "term_1",
            "output": {"data": "aGk="}
        }));
        held.grow(&json!("IHRoZXJl")).unwrap();
        assert_eq!(wire(&held)["output"], json!({"data": "aGkgdGhlcmU="}));
        let mut fresh = body(json!({"sessionUpdate": "terminal_update", "terminalId": "term_2"}));
        fresh.grow(&json!("aGk=")).unwrap();
        assert_eq!(wire(&fresh)["output"], json!({"data": "aGk="}));
    }

    #[test]
    fn two_terminal_chunks_join_their_bytes_when_the_first_ends_in_padding() {
        let mut held = body(json!({"sessionUpdate": "terminal_update", "terminalId": "term_1"}));
        for chunk in ["aGk=", "IHRoZXJl"] {
            held.grow(&json!(chunk)).unwrap();
        }
        let EntryBody::TerminalUpdate(terminal) = &held else {
            panic!("a terminal");
        };
        let data = &terminal.output.value().expect("output").data;
        assert_eq!(BASE64.decode(data).expect("base64"), b"hi there");
    }

    #[test]
    fn a_plan_patch_always_carries_the_plan_acp_requires() {
        let plan = |meta: Value| {
            body(json!({"sessionUpdate": "plan_update", "_meta": meta,
                "plan": {"type": "items", "planId": "p", "entries": []}}))
        };
        let (mut held, next) = (plan(json!({"a": 1})), plan(json!({"a": 2})));
        let diff = BodyPatch::between(&held, &next).expect("the bodies differ");
        assert_eq!(diff.0["plan"]["planId"], "p");
        held.patch(&diff).unwrap();
        assert_eq!(held, next);
    }

    #[test]
    fn a_terminal_chunk_that_is_not_base64_is_refused() {
        let mut held = body(json!({"sessionUpdate": "terminal_update", "terminalId": "term_1"}));
        let before = held.clone();
        assert!(matches!(
            held.grow(&json!("not base64!")),
            Err(MutationRefused::Invalid(_))
        ));
        assert!(matches!(
            held.grow(&json!({"data": "aGk="})),
            Err(MutationRefused::Invalid(_))
        ));
        assert_eq!(held, before);
    }

    #[test]
    fn a_media_duration_is_ignored() {
        let media: MediaMeta =
            serde_json::from_value(json!({"width": 2, "height": 1, "duration": 3.5}))
                .expect("decodes");
        assert_eq!(
            serde_json::to_value(media).expect("encodes"),
            json!({"width": 2, "height": 1})
        );
    }

    #[test]
    fn the_kinds_name_every_body_but_the_placeholder() {
        assert_eq!(ENTRY_KINDS.len(), 12);
        assert!(ENTRY_KINDS.contains(&"compaction_update"));
        assert!(ENTRY_KINDS.contains(&"session_message"));
        assert!(!ENTRY_KINDS.contains(&"_sh.uniji/unknown"));
        assert!(ENTRY_KINDS.contains(&"tool_call_update"));
    }

    #[test]
    fn a_session_message_opens_a_prompt_naming_its_sender() {
        let mut held = body(json!({
            "sessionUpdate": "session_message", "messageId": "m-7",
            "senderSessionId": "a-parent",
            "content": [{"type": "text", "text": "/start-task "}]
        }));
        let EntryBody::SessionMessage(message) = &held else {
            panic!("a session message decodes as one, not {held:?}");
        };
        assert_eq!(
            message.sender_session_id,
            MaybeUndefined::Value("a-parent".into())
        );
        assert!(held.is_prompt());
        let target = ChunkTarget::of_update(&json!({
            "sessionUpdate": "session_message_chunk", "messageId": "m-7",
            "content": {"type": "text", "text": "fix-login"}
        }))
        .expect("a session message chunk names its message");
        held.append(&target, &json!({"type": "text", "text": "fix-login"}))
            .expect("a session message grows by its chunk");
        assert_eq!(held.text().as_deref(), Some("/start-task fix-login"));
    }

    #[test]
    fn a_prompt_another_session_sent_is_its_session_message() {
        let message = v2::UserMessage::new("m-7")
            .content(vec!["Go.".into()])
            .meta(
                json!({"sh.uniji/review": {"id": "rv_1"}})
                    .as_object()
                    .cloned(),
            );
        assert_eq!(
            serde_json::to_value(EntryBody::prompt(message.clone(), Some("a1".into())))
                .expect("serializes"),
            json!({
                "sessionUpdate": "session_message", "messageId": "m-7",
                "senderSessionId": "a1",
                "content": [{"type": "text", "text": "Go."}],
                "_meta": {"sh.uniji/review": {"id": "rv_1"}}
            })
        );
        let own = EntryBody::prompt(message, None);
        assert_eq!(own.session_update(), USER_MESSAGE);
        assert_eq!(
            own.prompt_message_id().map(ToString::to_string).as_deref(),
            Some("m-7")
        );
    }

    #[test]
    fn a_delivery_marked_user_message_carries_it_across_the_wire() {
        let delivery_mark = Delivery {
            name: "Morning digest".into(),
        };
        let marked = EntryBody::UserMessage(mark_delivery(
            v2::UserMessage::new("msg-1").content(vec![v2::ContentBlock::from("output")]),
            &delivery_mark,
        ));
        assert_eq!(
            wire(&marked)["_meta"],
            json!({"sh.uniji/message": {"delivery": {"name": "Morning digest"}}})
        );
        let EntryBody::UserMessage(read) = body(wire(&marked)) else {
            panic!("a user message decodes as one");
        };
        assert_eq!(delivery(&read), Some(delivery_mark));
    }

    #[test]
    fn an_extension_key_sits_beside_the_marker() {
        let marked = with_meta_keys(
            mark_delivery(
                v2::UserMessage::new("m"),
                &Delivery {
                    name: "nightly".into(),
                },
            ),
            serde_json::Map::from_iter([("vendor/x".to_string(), json!({"a": 1}))]),
        );
        assert_eq!(
            wire(&EntryBody::UserMessage(marked))["_meta"],
            json!({"sh.uniji/message": {"delivery": {"name": "nightly"}}, "vendor/x": {"a": 1}})
        );
    }

    #[test]
    fn lift_v1_carries_a_shared_shape_across() {
        let v1 = agent_client_protocol_schema::v1::ContentBlock::from("hi");
        let lifted: v2::ContentBlock = lift_v1(&v1).unwrap();
        assert_eq!(lifted, v2::ContentBlock::Text(v2::TextContent::new("hi")));
    }

    #[test]
    fn each_growing_kind_names_its_chunk_tag_and_member() {
        let target = |value: Value| {
            body(value).chunk_target().map(|t| {
                (
                    t.session_update.clone(),
                    t.id_key.clone(),
                    t.id.clone(),
                    t.member(),
                )
            })
        };
        assert_eq!(
            target(json!({"sessionUpdate": "agent_message", "messageId": "m", "content": []})),
            Some((
                "agent_message_chunk".into(),
                "messageId".into(),
                "m".into(),
                "content"
            ))
        );
        assert_eq!(
            target(
                json!({"sessionUpdate": "tool_call_update", "toolCallId": "c", "title": "Read"})
            ),
            Some((
                "tool_call_content_chunk".into(),
                "toolCallId".into(),
                "c".into(),
                "content"
            ))
        );
        assert_eq!(
            target(json!({"sessionUpdate": "terminal_update", "terminalId": "t"})),
            Some((
                "terminal_output_chunk".into(),
                "terminalId".into(),
                "t".into(),
                "data"
            ))
        );
        assert_eq!(
            target(
                json!({"sessionUpdate": "compaction_update", "compactionId": "k", "status": "in_progress"})
            ),
            Some((
                "compaction_summary_chunk".into(),
                "compactionId".into(),
                "k".into(),
                "content"
            ))
        );
        assert_eq!(
            target(
                json!({"sessionUpdate": "plan_update", "plan": {"type": "items", "planId": "p", "entries": []}})
            ),
            None
        );
    }
}
