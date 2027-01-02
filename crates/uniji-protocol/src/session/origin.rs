//! Where a session came from. The protocol specification's *Session state* page, § Origin, states
//! the rules.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::SessionId;

/// The session another one came from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionOrigin {
    /// Its id, which the server may no longer list.
    pub session_id: SessionId,
    /// How the session came from it.
    pub kind: OriginKind,
    /// The message a side chat was asked about.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    /// The text a side chat was asked about.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<String>,
    /// The last message a fork's transcript inherited, a person's or the agent's. Absent where it
    /// inherited none, or where the server does not know.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub through_message_id: Option<String>,
}

impl SessionOrigin {
    /// The origin of a session `session_id`'s agent started.
    pub fn started(session_id: impl Into<SessionId>) -> Self {
        Self::of(session_id, OriginKind::Started)
    }

    /// The origin of a fork of `session_id`.
    pub fn forked(session_id: impl Into<SessionId>) -> Self {
        Self::of(session_id, OriginKind::Forked)
    }

    /// The origin of a fork of `session_id` whose transcript inherited it through the message
    /// `message_id`.
    pub fn forked_through(session_id: impl Into<SessionId>, message_id: impl Into<String>) -> Self {
        Self {
            through_message_id: Some(message_id.into()),
            ..Self::forked(session_id)
        }
    }

    /// The origin of a sub-agent of `session_id`'s agent.
    pub fn subagent(session_id: impl Into<SessionId>) -> Self {
        Self::of(session_id, OriginKind::Subagent)
    }

    /// The origin of a side chat of `session_id`, asked about what `asked` names. A blank
    /// selection reads as none.
    pub fn side_chat(session_id: impl Into<SessionId>, asked: SideChatRequest) -> Self {
        Self {
            message_id: asked.message_id,
            selection: asked.selection.filter(|text| !text.trim().is_empty()),
            ..Self::of(session_id, OriginKind::SideChat)
        }
    }

    fn of(session_id: impl Into<SessionId>, kind: OriginKind) -> Self {
        Self {
            session_id: session_id.into(),
            kind,
            message_id: None,
            selection: None,
            through_message_id: None,
        }
    }
}

/// How a session came from another.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OriginKind {
    /// The other session's agent started it.
    Started,
    /// It is a fork of the other session.
    Forked,
    /// It is a sub-agent of the other session's agent.
    Subagent,
    /// It is a side chat of the other session.
    SideChat,
    /// A kind this version does not know, kept as received.
    #[serde(untagged)]
    Other(String),
}

/// What a side chat is asked about.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SideChatRequest {
    /// The `messageId` of a message in the source's transcript, a person's or the agent's: the
    /// agent holds the session through that message's turn. Absent holds every turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    /// The text selected in the source, quoted to the agent ahead of the prompt. A blank one
    /// reads as absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<String>,
}
