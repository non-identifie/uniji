//! The host's bots, read by `bots.list` and again on each `botsChanged`.
//! The Orca backend page § Bots

use serde_json::Value;
use uniji_protocol::session::SessionInfo;
use uniji_server::bot::{Bot, avatar_uri};

use crate::link::Link;

#[derive(Debug)]
struct HostBot {
    id: String,
    name: String,
    /// The home chat, `None` until the bot is first opened in Orca.
    chat: Option<String>,
    /// The version of an uploaded picture; a mascot or an emoji is none.
    upload: Option<String>,
}

#[derive(Debug, Default)]
pub(crate) struct Roster(Vec<HostBot>);

impl Roster {
    pub(crate) fn read(listed: &Value) -> Self {
        if listed["botsEnabled"] == false {
            return Self::default();
        }
        let bots = listed["bots"].as_array().into_iter().flatten();
        Self(
            bots.filter_map(|bot| {
                Some(HostBot {
                    id: bot["id"].as_str()?.to_string(),
                    name: bot["name"].as_str()?.to_string(),
                    chat: bot["chatSessionId"].as_str().map(ToString::to_string),
                    upload: bot["avatar"]
                        .as_str()
                        .and_then(|avatar| avatar.strip_prefix("upload:"))
                        .map(ToString::to_string),
                })
            })
            .collect(),
        )
    }

    fn of_chat(&self, session_id: &str) -> Option<&HostBot> {
        self.0
            .iter()
            .find(|bot| bot.chat.as_deref() == Some(session_id))
    }

    pub(crate) fn is_home(&self, session_id: &str) -> bool {
        self.of_chat(session_id).is_some()
    }

    pub(crate) fn has_upload(&self, bot_id: &str) -> bool {
        self.0
            .iter()
            .any(|bot| bot.id == bot_id && bot.upload.is_some())
    }

    /// Makes `row` its bot's when it is one's home chat.
    pub(crate) fn dress(&self, row: &mut SessionInfo) {
        let Some(bot) = self.of_chat(&row.id) else {
            return;
        };
        row.title.clone_from(&bot.name);
        row.uniji.unattended = false;
        let avatar = bot
            .upload
            .as_deref()
            .map(|version| avatar_uri(&bot.id, Some(version)));
        uniji_server::bot::mark(row, &Bot { avatar });
    }
}

/// `None` when the host does not answer, which leaves the roster last read.
pub(crate) async fn read(link: &Link) -> Option<Roster> {
    link.request("bots.list", &Value::Null)
        .await
        .inspect_err(|error| tracing::debug!(%error, "reading Orca's bots"))
        .ok()
        .map(|listed| Roster::read(&listed))
}

/// A bot's name, picture and home chat are `bot` changes; a notice naming no kind may be any.
/// A host left with no bot sends no `botsChanged`, only the `reposChanged` of the deletion, and
/// turning bots on or off is only a `settingsChanged`.
pub(crate) fn moves_the_roster(event: &Value) -> bool {
    match event["type"].as_str() {
        Some("ready" | "reposChanged") => true,
        Some("botsChanged") => event["kinds"]
            .as_array()
            .is_none_or(|kinds| kinds.iter().any(|kind| kind == "bot")),
        Some("settingsChanged") => event["keys"]
            .as_array()
            .is_some_and(|keys| keys.iter().any(|key| key == "botsEnabled")),
        _ => false,
    }
}
