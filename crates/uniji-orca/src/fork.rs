//! `session/fork`, by a `create` that names the chat it copies and the reply it copies through.
//! The Orca backend page § Fork and rewind

use std::collections::HashMap;
use std::path::Path;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use serde_json::{Value, json};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::prompt::ContentBlock;
use uniji_protocol::session::{
    DeleteSessionRequest, ForkCapability, ForkHistory, ForkSessionRequest,
};
use uniji_protocol::session_options::InitialSessionConfigOption;
use uniji_server::backend::{Reply, Withdrawal, encoded};
use uniji_server::transcript::Transcript;

use crate::client::RequestError;
use crate::follow::{self, Fold, Live, Provenance};
use crate::hub::{Hub, Unwritten, failure, refused_write, request_failure};
use crate::link::LinkError;
use crate::list::publish;
use crate::write;
use uniji_server::held::PromptFiles;

/// What a host lists once its `create` takes `forkFrom`.
pub(crate) const FORK: &str = "agentSession.create.fork.v1";

/// The most a fork of each agent's chats carries, from `agentSession.agents`' rows. An agent
/// Orca can only fork at its tip has none, since the tip may not be a finished reply.
pub(crate) fn histories(registered: &Value) -> HashMap<String, ForkHistory> {
    registered["agents"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let can = &row["capabilities"];
            let history = match can["fork"].as_str()? {
                "checkpoint" => ForkHistory::Verbatim,
                "portable" => ForkHistory::Context,
                _ if can["portableFork"] == true => ForkHistory::Context,
                _ => return None,
            };
            Some((row["agent"].as_str()?.to_string(), history))
        })
        .collect()
}

/// The reply a fork before the prompt `before` goes through, or the last finished one. Orca copies
/// through the end of that reply's turn, so a prompt steered into a turn has none.
fn through(transcript: &Transcript<Fold>, before: Option<&str>) -> Option<String> {
    let own = &transcript.own;
    let mut entries = transcript.entries();
    if let Some(prompt) = before {
        let at = entries.iter().position(|entry| {
            matches!(&entry.body, EntryBody::UserMessage(message)
                if message.message_id.0.as_ref() == prompt)
        })?;
        if own.is_steered(prompt) {
            return None;
        }
        entries = &entries[..at];
    }
    let mut ended = !transcript.running;
    let reply = entries.iter().rev().find_map(|entry| match &entry.body {
        EntryBody::TurnEnd(_) => {
            ended = true;
            None
        }
        EntryBody::UserMessage(message) if before.is_some() => {
            let steered = own.is_steered(message.message_id.0.as_ref());
            (!steered).then_some(None)
        }
        EntryBody::AgentMessage(message) => {
            let id = message.message_id.0.as_ref();
            let finished =
                before.is_some() || own.turn_of(id).map_or(ended, |turn| own.has_ended(turn));
            finished.then_some(Some(id))
        }
        _ => None,
    })??;
    own.said_since_clear(reply).then(|| reply.to_string())
}

/// What `encodeURIComponent`, which encodes each part of an `itemId`, escapes.
const ESCAPED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'!')
    .remove(b'~')
    .remove(b'*')
    .remove(b'\'')
    .remove(b'(')
    .remove(b')');

/// Whether the encoded `part` of an `itemId` is `plain`.
fn says(part: &str, plain: &str) -> bool {
    percent_decode_str(part).eq(plain.bytes())
}

/// Whether the agent's own copy of the conversation `head` holds the reply `item_id`: Claude's reads
/// a reply's session wherever it is saved, Codex's only the thread it copies.
/// `structured-agent-session-native-fork-reach.ts`
fn reaches(item_id: &str, agent: &str, head: &str) -> bool {
    match *item_id.split(':').collect::<Vec<_>>() {
        ["codex", thread, _, _] => agent == "codex" && says(thread, head),
        ["claude", _, _] => agent == "claude",
        ["legacy", whose, _, _] => says(whose, agent),
        _ => true,
    }
}

/// The reply `item_id` as the chat it was inherited from names it: Codex's own copy renames the
/// replies of the thread it copied, `original`, to its own, `head`.
fn as_in_original(item_id: &str, head: &str, original: &str) -> String {
    match *item_id.split(':').collect::<Vec<_>>() {
        ["codex", thread, turn, ordinal] if says(thread, head) => {
            let thread = utf8_percent_encode(original, ESCAPED);
            format!("codex:{thread}:{turn}:{ordinal}")
        }
        _ => item_id.to_string(),
    }
}

/// The agent's saved conversation of the chat `read` pages, as `agentSession.history` names it.
fn head(read: &Value) -> Option<String> {
    let id = read["providerSession"]["id"].as_str()?;
    Some(id.to_string())
}

/// Keeps a fork out of the list until it is dropped: a refused one publishes nothing. One Orca
/// would not delete is listed after all.
struct Making<'a> {
    hub: &'a Hub,
    id: String,
    gone: bool,
}

impl Drop for Making<'_> {
    fn drop(&mut self) {
        if !self.gone {
            publish(&self.hub.sessions, |rows| {
                rows.reveal(&self.id);
            });
        }
    }
}

impl Hub {
    fn making(&self, id: String) -> Making<'_> {
        self.sessions.lock().hide(&id);
        Making {
            hub: self,
            id,
            gone: false,
        }
    }

    pub(crate) async fn fork_capability(
        &self,
        session_id: &str,
    ) -> Result<Option<ForkCapability>, RpcError> {
        self.known(session_id)?;
        if !self.sessions.lock().knows_forks() {
            self.agents().await;
        }
        Ok(self.sessions.lock().fork_capability(session_id))
    }

    pub(crate) async fn fork(&self, params: ForkSessionRequest) -> Reply {
        let source = params.session_id.clone();
        let mut history = self
            .fork_capability(&source)
            .await?
            .and_then(|grant| grant.history.into_iter().next())
            .ok_or_else(|| RpcError::fork_unsupported(&source, "it grants no fork"))?;
        if let Some(cwd) = &params.cwd {
            self.refuse_elsewhere(&source, cwd.as_ref())?;
        }
        let uniji = params.uniji();
        let prompt = uniji.prompt.filter(|prompt| !prompt.is_empty());
        let mut files = PromptFiles::default();
        if let Some(prompt) = &prompt {
            uniji_protocol::prompt::check_prompt(prompt, &crate::list::prompt_capabilities())?;
            files = self.media.uploads().prompt_files(&source, prompt)?;
        }
        let live = self.live(&source).await?;
        let through = through(&*live.transcript.lock().await, uniji.message_id.as_deref())
            .ok_or_else(|| match &uniji.message_id {
                Some(id) => RpcError::no_fork_point(
                    format!("no finished reply Orca can fork through comes just before {id}"),
                    None,
                ),
                None => RpcError::no_fork_point("the chat holds no finished reply to fork", None),
            })?;
        if history == ForkHistory::Verbatim && self.copied_as_context(&live, &through).await? {
            if prompt.is_none() {
                return Err(RpcError::fork_unsupported(
                    &source,
                    "Orca can only copy it as context up to here, which needs a prompt",
                ));
            }
            history = ForkHistory::Context;
        }
        let mut making = self.making(write::session_id());
        let id = self.create_fork(&source, &through, &mut making).await?;
        let first = prompt.map(|prompt| (prompt, files));
        match self.settle_fork(&id, &params.config_options, first).await {
            Ok(()) => {}
            Err(refused) => return Err(self.discard(&id, refused, &mut making).await),
        }
        let live = self.live(&id).await?;
        let transcript = live.transcript.lock().await;
        drop(making);
        encoded(
            &uniji_protocol::session::forked(id, history)
                .config_options(uniji_server::model_config::present(
                    &transcript.config_options,
                ))
                .available_commands(transcript.commands.clone()),
        )
    }

    /// Whether Orca falls back to its portable copy for a fork of `live` through `reply`, which its
    /// answer does not say. An inherited reply is judged in the chat it came from.
    /// `structured-agent-session-fork-source.ts`
    async fn copied_as_context(&self, live: &Live, reply: &str) -> Result<bool, RpcError> {
        let agent = self.sessions.lock().agent(&live.id);
        let mut reply = reply.to_string();
        let mut original = {
            let transcript = live.transcript.lock().await;
            transcript.own.inherited_from(&reply).map(str::to_string)
        };
        let read = self
            .tail(&live.id, 1)
            .await
            .map_err(|error| request_failure(&live.id, &error))?;
        let Some(mut head_id) = head(&read) else {
            return Ok(true);
        };
        while let Some(from) = original {
            let read = match self.tail(&from, follow::HISTORY_LIMIT).await {
                Ok(read) => read,
                Err(error) => {
                    tracing::info!(session_id = %from, %error, "could not read a fork's original");
                    return Ok(false);
                }
            };
            let Some(original_head) = head(&read) else {
                return Ok(true);
            };
            reply = as_in_original(&reply, &head_id, &original_head);
            let seen = |items: &[Value]| follow::provenance(items, &reply) != Provenance::Unseen;
            let items = follow::with_older(&self.link, &from, &read["page"], seen).await;
            original = match follow::provenance(&items, &reply) {
                Provenance::Unseen => return Ok(false),
                Provenance::Own => None,
                Provenance::Inherited(earlier) => Some(earlier),
            };
            head_id = original_head;
        }
        Ok(!reaches(&reply, &agent, &head_id))
    }

    async fn tail(&self, session_id: &str, limit: u64) -> Result<Value, LinkError> {
        let params = json!({"sessionId": session_id, "direction": "tail", "limit": limit});
        self.link.request("agentSession.history", &params).await
    }

    /// Orca forks a chat in its own workspace only.
    fn refuse_elsewhere(&self, source: &str, cwd: &Path) -> Result<(), RpcError> {
        uniji_server::check_cwd(cwd)?;
        if self.sessions.lock().directory(source).as_deref() == Some(cwd) {
            return Ok(());
        }
        Err(RpcError::invalid_params(
            "Orca runs a fork where its source does, so it takes no other cwd",
        ))
    }

    async fn create_fork(
        &self,
        source: &str,
        through: &str,
        making: &mut Making<'_>,
    ) -> Result<String, RpcError> {
        let (workspace, agent) = {
            let sessions = self.sessions.lock();
            (sessions.workspace(source), sessions.agent(source))
        };
        let workspace = workspace.ok_or_else(|| failure("Orca names no workspace for the chat"))?;
        let id = making.id.clone();
        let created = self
            .try_write(
                "agentSession.create",
                "agentSession.create",
                &id,
                None,
                &write::operation_id(),
                json!({
                    "worktree": format!("id:{workspace}"),
                    "agent": agent,
                    "forkFrom": {"sessionId": source, "throughItemId": through},
                }),
            )
            .await;
        match created {
            Ok(created) => Ok(self.take_created(&created, id)),
            Err(Unwritten::Refused(refusal)) => Err(refused_fork(&refusal)),
            Err(Unwritten::Link(error)) => {
                let refused = request_failure(source, &error);
                Err(if answer_lost(&error) {
                    self.discard(&id, refused, making).await
                } else {
                    refused
                })
            }
        }
    }

    async fn settle_fork(
        &self,
        id: &str,
        config: &[InitialSessionConfigOption],
        first: Option<(Vec<ContentBlock>, PromptFiles)>,
    ) -> Result<(), RpcError> {
        self.set_starting(id, config).await?;
        let live = self.live(id).await?;
        if let Some((prompt, files)) = first {
            let uploads = files.ids();
            let blocks = self.message_blocks(id, &prompt, files).await?;
            self.deliver(&live, blocks, &uploads, false, &mut Withdrawal::never())
                .await?;
        }
        Ok(())
    }

    async fn discard(&self, id: &str, refused: RpcError, making: &mut Making<'_>) -> RpcError {
        let deleted = self.delete(DeleteSessionRequest::new(id.to_string())).await;
        if deleted.is_ok() {
            making.gone = true;
            self.forget(vec![id.to_string()]).await;
        }
        uniji_server::fork::discarded(refused, id, deleted)
    }
}

/// Whether the host may have done what it was asked without its answer arriving.
pub(crate) fn answer_lost(error: &LinkError) -> bool {
    match error {
        LinkError::TimedOut(..) => true,
        LinkError::Refused(RequestError { code, .. }) => code == "closed",
        LinkError::Connect(_) => false,
    }
}

/// Orca words a fork's refusal for a person. `structured-agent-session-fork.ts`
fn refused_fork(refusal: &Value) -> RpcError {
    if refusal["details"]["reason"] == "turnActive" {
        let words = refusal["message"].as_str();
        return RpcError::no_fork_point(words.unwrap_or("the reply is not finished"), None);
    }
    refused_write("agentSession.create", refusal)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_portable_copy_is_context_and_a_bare_tip_is_none() {
        let registered = json!({"agents": [
            {"agent": "claude", "capabilities": {"fork": "checkpoint"}},
            {"agent": "pi", "capabilities": {"fork": "portable"}},
            {"agent": "omp", "capabilities": {"fork": "tip", "portableFork": true}},
            {"agent": "tip", "capabilities": {"fork": "tip"}},
            {"agent": "none", "capabilities": {"rewind": true}},
        ]});

        assert_eq!(
            histories(&registered),
            HashMap::from([
                ("claude".to_string(), ForkHistory::Verbatim),
                ("pi".to_string(), ForkHistory::Context),
                ("omp".to_string(), ForkHistory::Context),
            ])
        );
    }
}
