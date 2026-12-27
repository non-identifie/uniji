//! Which forks an agent grants, and the chat source each is made from.

use ahp_types::commands::{ChatSource, ForkChatSource, SideChatSource};
use ahp_types::state::AgentInfo;
use uniji_protocol::session::{ForkCapability, ForkHistory};

/// A chat forked verbatim where the agent advertises `multipleChats.fork`, and a side chat,
/// which carries its source as context, where it advertises `multipleChats.sideChat`.
pub(crate) fn grant(agent: Option<&AgentInfo>) -> Option<ForkCapability> {
    let chats = agent?.capabilities.as_ref()?.multiple_chats.as_ref()?;
    let history: Vec<ForkHistory> = [
        (chats.fork, ForkHistory::Verbatim),
        (chats.side_chat, ForkHistory::Context),
    ]
    .into_iter()
    .filter_map(|(served, history)| served.unwrap_or(false).then_some(history))
    .collect();
    (!history.is_empty()).then_some(ForkCapability::carrying(history))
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

/// `chat` through its completed turn `turn_id`, as the source of a chat carrying `history`.
pub(crate) fn source(history: &ForkHistory, chat: &str, turn_id: String) -> ChatSource {
    let chat = chat.to_string();
    match history {
        ForkHistory::Context => ChatSource::SideChat(SideChatSource {
            chat,
            turn_id,
            selection: None,
        }),
        _ => ChatSource::Fork(ForkChatSource { chat, turn_id }),
    }
}
