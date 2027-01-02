//! Which forks an agent grants, the chat source each is made from, and the origin a chat made from
//! another is listed with.

use ahp_types::commands::{ChatSource, ForkChatSource, SideChatSource};
use ahp_types::state::{AgentInfo, ChatOrigin, SideChatSelection};
use uniji_protocol::session::{ForkCapability, ForkHistory, SessionOrigin, SideChatRequest};

/// A chat forked verbatim where the agent advertises `multipleChats.fork`, and a side chat,
/// which carries its source as context, where it advertises `multipleChats.sideChat`.
pub(crate) fn grant(agent: Option<&AgentInfo>) -> Option<ForkCapability> {
    let chats = agent?.capabilities.as_ref()?.multiple_chats.as_ref()?;
    let side_chat = chats.side_chat.unwrap_or(false);
    let history: Vec<ForkHistory> = [
        (chats.fork.unwrap_or(false), ForkHistory::Verbatim),
        (side_chat, ForkHistory::Context),
    ]
    .into_iter()
    .filter_map(|(served, history)| served.then_some(history))
    .collect();
    (!history.is_empty()).then_some(ForkCapability { history, side_chat })
}

/// The history the fork carries: the one asked for when granted and usable, else the first
/// granted that is. A context fork is usable only with a prompt.
pub(crate) fn carried(
    grant: &ForkCapability,
    asked: Option<&ForkHistory>,
    prompted: bool,
) -> ForkHistory {
    let usable = |history: &&ForkHistory| prompted || **history != ForkHistory::Context;
    asked
        .filter(|asked| grant.history.contains(asked))
        .filter(usable)
        .or_else(|| grant.history.iter().find(usable))
        .cloned()
        .unwrap_or(ForkHistory::Verbatim)
}

/// The turn of another chat that a side chat was asked about.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Asked {
    pub chat: String,
    pub turn_id: String,
    /// The response part the selected text was in, when the host was told.
    pub part: Option<String>,
}

/// The source of a chat forked from `chat` after its turn `turn_id`.
pub(crate) fn verbatim(chat: &str, turn_id: String) -> ChatSource {
    ChatSource::Fork(ForkChatSource {
        chat: chat.to_string(),
        turn_id,
    })
}

/// The source of a side chat asked about `asked`, quoting `selection` unless it is blank.
pub(crate) fn side_chat(asked: Asked, selection: Option<String>) -> ChatSource {
    let part = asked.part;
    ChatSource::SideChat(SideChatSource {
        chat: asked.chat,
        turn_id: asked.turn_id,
        selection: selection
            .filter(|text| !text.trim().is_empty())
            .map(|text| SideChatSelection {
                text,
                response_part_id: part,
            }),
    })
}

/// The origin a host records on the chat it makes from `source`.
pub(crate) fn recorded(source: &ChatSource) -> Option<ChatOrigin> {
    match source.clone() {
        ChatSource::Fork(ForkChatSource { chat, turn_id }) => {
            Some(ChatOrigin::Fork { chat, turn_id })
        }
        ChatSource::SideChat(SideChatSource {
            chat,
            turn_id,
            selection,
        }) => Some(ChatOrigin::SideChat {
            chat,
            turn_id,
            selection,
        }),
        ChatSource::Unknown(_) => None,
    }
}

/// The chat `origin` says a chat was made from, by a fork or a side chat.
pub(crate) fn made_from(origin: Option<&ChatOrigin>) -> Option<&str> {
    match origin? {
        ChatOrigin::Fork { chat, .. } | ChatOrigin::SideChat { chat, .. } => Some(chat),
        _ => None,
    }
}

/// The origin of a chat the host records `origin` on, whose source chat is `session_id`'s. The
/// message a side chat was asked about is named once its source is read.
pub(crate) fn origin(origin: Option<&ChatOrigin>, session_id: String) -> SessionOrigin {
    match origin {
        Some(ChatOrigin::SideChat { selection, .. }) => SessionOrigin::side_chat(
            session_id,
            SideChatRequest {
                message_id: None,
                selection: selection.as_ref().map(|quoted| quoted.text.clone()),
            },
        ),
        _ => SessionOrigin::forked(session_id),
    }
}

/// What a side chat was asked about, as the host records it.
pub(crate) fn asked(origin: Option<&ChatOrigin>) -> Option<Asked> {
    match origin? {
        ChatOrigin::SideChat {
            chat,
            turn_id,
            selection,
        } => Some(Asked {
            chat: chat.clone(),
            turn_id: turn_id.clone(),
            part: selection
                .as_ref()
                .and_then(|quoted| quoted.response_part_id.clone()),
        }),
        _ => None,
    }
}
