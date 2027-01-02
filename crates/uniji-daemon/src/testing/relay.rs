//! Daemons relayed from another in memory, over links that may change what crosses them.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _};
use uniji_client::backends::{Connectors, Declared};
use uniji_client::hub::Relays;
use uniji_client::{ChannelLink, Incoming, Link};
use uniji_protocol::RpcError;
use uniji_protocol::method::{LIST_SESSIONS, OPEN_SESSION, PROMPT, RESUME, SET_CONFIG_OPTION};
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsRequestExt as _, ListSessionsResponse,
};

use super::ToolCaller;
use crate::state::SharedState;

/// Relays each of `servers` from `hub`: another daemon, reached in memory, declared under its id
/// as a server of a kind of the same name. A server given a [`ToolCaller`] gets the session
/// tools, by a token kept in `tokens_file`.
///
/// # Panics
///
/// When an id does not make a server table.
pub fn relay_daemons(
    hub: &Arc<SharedState>,
    servers: &[(&'static str, Option<ToolCaller>, Arc<SharedState>)],
    tokens_file: &Path,
) {
    relay_linked(hub, servers, tokens_file, in_memory);
}

/// [`relay_daemons`] over links that change what crosses them.
///
/// # Panics
///
/// As [`relay_daemons`].
pub fn relay_daemons_altered(
    hub: &Arc<SharedState>,
    servers: &[(&'static str, Option<ToolCaller>, Arc<SharedState>)],
    tokens_file: &Path,
    altered: Altered,
) {
    relay_linked(hub, servers, tokens_file, move |server| {
        altered_link(server, altered)
    });
}

// A fixture for tests, where a malformed server table is a broken test.
#[allow(clippy::expect_used)]
fn relay_linked(
    hub: &Arc<SharedState>,
    servers: &[(&'static str, Option<ToolCaller>, Arc<SharedState>)],
    tokens_file: &Path,
    link: impl Fn(Arc<SharedState>) -> ChannelLink + Copy + Send + Sync + 'static,
) {
    let held: Arc<HashMap<String, Arc<SharedState>>> = Arc::new(
        servers
            .iter()
            .map(|(id, _, state)| ((*id).to_string(), Arc::clone(state)))
            .collect(),
    );
    let mut connectors = Connectors::new();
    for (id, _, _) in servers {
        let held = Arc::clone(&held);
        connectors = connectors.with(
            uniji_config::BackendKind::named(id),
            move |declared: Declared| {
                let link: Box<dyn Link> = Box::new(link(Arc::clone(&held[&declared.id.0])));
                async move { Ok(link) }
            },
        );
    }
    let declared: Vec<Declared> = servers
        .iter()
        .map(|(id, _, _)| Declared {
            id: (*id).into(),
            backend: serde_json::from_value(serde_json::json!({"kind": id, "address": id}))
                .expect("a server table"),
            credential: uniji_config::Credential::default(),
        })
        .collect();
    let tool_callers: Vec<_> = servers
        .iter()
        .filter_map(|(id, caller, _)| {
            caller.map(|caller| (uniji_config::BackendKind::named(id), caller))
        })
        .collect();
    relay_servers(
        hub,
        Relays::new(Arc::new(connectors), declared),
        &tool_callers,
        tokens_file,
    );
}

/// Relays `relays` from `hub` as a daemon does, the kinds `tool_callers` names getting the
/// session tools. What it keeps goes in `tokens_file` and beside it.
pub fn relay_servers(
    hub: &Arc<SharedState>,
    relays: Relays,
    tool_callers: &[(uniji_config::BackendKind, ToolCaller)],
    tokens_file: &Path,
) {
    let callers =
        crate::relay_callers::RelayCallers::keep(tokens_file, relays.declared(), tool_callers);
    hub.relays.relay(relays);
    hub.relays
        .serve_tools(callers, hub.extensions.session_tokens());
    hub.relays
        .keep_attention(tokens_file.with_file_name("relayed-attention.json"));
    crate::relayed_attention::follow(hub);
}

/// A client link to `server`'s protocol, carried in memory.
pub(super) fn in_memory(server: Arc<SharedState>) -> ChannelLink {
    let (client_side, server_side) = ChannelLink::pair();
    let (ours, theirs) = tokio::io::duplex(1 << 20);
    let (read, write) = tokio::io::split(theirs);
    tokio::spawn(crate::ipc::serve_connection(
        crate::transport::ByteLines::new(read),
        crate::transport::ByteSink(write),
        server,
    ));
    let (from_server, mut to_server) = tokio::io::split(ours);
    let (mut sink, mut source) = Link::split(Box::new(server_side));
    tokio::spawn(async move {
        while let Incoming::Line(line) = source.next_incoming().await {
            if to_server
                .write_all(format!("{line}\n").as_bytes())
                .await
                .is_err()
            {
                return;
            }
        }
    });
    tokio::spawn(async move {
        let mut lines = tokio::io::BufReader::new(from_server).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if sink.send_line(&line).await.is_err() {
                return;
            }
        }
    });
    client_side
}

/// How long a late answer takes: past the ten seconds a call on a relayed server waits.
pub const LATE: Duration = Duration::from_secs(15);

/// How long a server whose lists are slow takes to open: past a connection's first list, and
/// inside the ten seconds the next one waits.
pub const SLOW: Duration = Duration::from_secs(5);

/// What the link to a relayed daemon changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Altered {
    /// Its rows carry no `settings`.
    RowsWithoutSettings,
    /// It refuses every `_sh.uniji/session/open`.
    OpensRefused,
    /// It never answers an `_sh.uniji/session/open`.
    OpensUnanswered,
    /// It refuses every `session/prompt`.
    PromptsRefused,
    /// It answers `session/prompt` only once [`LATE`] has passed.
    PromptsLate,
    /// It refuses every `session/prompt`, once [`LATE`] has passed.
    PromptsRefusedLate,
    /// It never answers a `session/resume`.
    ResumesUnanswered,
    /// It answers `session/resume` only once [`LATE`] has passed.
    ResumesLate,
    /// Its first list is partial and empty, and the whole one asked for next never comes.
    ListedInPart,
    /// It answers no `session/list` until [`SLOW`] has passed since its link opened.
    ListsSlow,
    /// It never answers a `session/list`.
    ListsUnanswered,
    /// Its link opens, and it answers nothing, the handshake included.
    Silent,
    /// It does not serve `session/archive`.
    NoArchive,
    /// Its rows are bots' chats, whose archive it refuses.
    BotRows,
    /// It takes a `session/set_config_option` only once a person confirms it.
    SetsUnconfirmed,
}

impl Altered {
    fn refusal(self, method: &Value) -> Option<RpcError> {
        match self {
            Self::OpensRefused if method == OPEN_SESSION => {
                Some(RpcError::internal_error("the open is refused"))
            }
            Self::SetsUnconfirmed if method == SET_CONFIG_OPTION => {
                Some(RpcError::option_unconfirmed("it costs more", None, "yes"))
            }
            Self::PromptsRefused | Self::PromptsRefusedLate if method == PROMPT => {
                Some(RpcError::internal_error("the prompt is refused"))
            }
            _ => None,
        }
    }

    fn drops(self, method: &Value) -> bool {
        match self {
            Self::OpensUnanswered => method == OPEN_SESSION,
            Self::ResumesUnanswered => method == RESUME,
            Self::ListsUnanswered => method == LIST_SESSIONS,
            Self::Silent => true,
            _ => false,
        }
    }

    fn is_late(self, method: &Value) -> bool {
        match self {
            Self::PromptsLate | Self::PromptsRefusedLate => method == PROMPT,
            Self::ResumesLate => method == RESUME,
            _ => false,
        }
    }
}

fn altered_link(server: Arc<SharedState>, altered: Altered) -> ChannelLink {
    let (client_side, near) = ChannelLink::pair();
    let (mut to_client, mut from_client) = Link::split(Box::new(near));
    let (mut to_server, mut from_server) = Link::split(Box::new(in_memory(server)));
    let (answers, mut answered) = tokio::sync::mpsc::unbounded_channel::<String>();
    let open = tokio::time::Instant::now() + SLOW;
    tokio::spawn(async move {
        while let Incoming::Line(line) = from_client.next_incoming().await {
            let request: Value = serde_json::from_str(&line).unwrap_or_default();
            if altered.is_late(&request["method"]) {
                tokio::time::sleep(LATE).await;
            }
            if altered == Altered::ListsSlow && request["method"] == LIST_SESSIONS {
                tokio::time::sleep_until(open).await;
            }
            if altered == Altered::ListedInPart {
                if !rereads(&request) && to_server.send_line(&line).await.is_err() {
                    return;
                }
            } else if let Some(refusal) = altered.refusal(&request["method"]) {
                let refused = json!({"jsonrpc": "2.0", "id": request["id"],
                    "error": refusal});
                let _ = answers.send(refused.to_string());
            } else if altered.drops(&request["method"]) {
            } else if to_server.send_line(&line).await.is_err() {
                return;
            }
        }
    });
    tokio::spawn(async move {
        loop {
            let line = tokio::select! {
                Some(answer) = answered.recv() => answer,
                incoming = from_server.next_incoming() => match incoming {
                    Incoming::Line(line) if altered == Altered::RowsWithoutSettings => {
                        without_settings(&line)
                    }
                    Incoming::Line(line) if altered == Altered::ListedInPart => {
                        listed_in_part(&line)
                    }
                    Incoming::Line(line) if altered == Altered::NoArchive => {
                        without_archive(&line)
                    }
                    Incoming::Line(line) if altered == Altered::BotRows => as_bots(&line),
                    Incoming::Line(line) => line,
                    _ => return,
                },
            };
            if to_client.send_line(&line).await.is_err() {
                return;
            }
        }
    });
    client_side
}

fn rereads(request: &Value) -> bool {
    request["method"] == LIST_SESSIONS
        && serde_json::from_value::<ListSessionsRequest>(request["params"].clone())
            .is_ok_and(|asked| asked.uniji().rereads())
}

fn listed_in_part(line: &str) -> String {
    let mut answer: Value = serde_json::from_str(line).unwrap_or_default();
    if !answer["result"]["sessions"].is_array() {
        return line.to_string();
    }
    let Ok(mut listed) = serde_json::from_value::<ListSessionsResponse>(answer["result"].take())
    else {
        return line.to_string();
    };
    listed.sessions.clear();
    answer["result"] = serde_json::to_value(listed.with_partial(true)).unwrap_or_default();
    answer.to_string()
}

fn without_archive(line: &str) -> String {
    let Ok(mut answer) = serde_json::from_str::<Value>(line) else {
        return line.to_string();
    };
    let session = answer.pointer_mut("/result/capabilities/session");
    if let Some(Value::Object(session)) = session {
        session.remove("archive");
    }
    answer.to_string()
}

fn as_bots(line: &str) -> String {
    fn mark(value: &mut Value) {
        match value {
            Value::Object(members) => {
                if let Some(meta) = members.get_mut("_meta").and_then(Value::as_object_mut)
                    && meta.contains_key("sh.uniji/session")
                {
                    meta.insert(uniji_server::bot::BOT_KEY.to_string(), json!({}));
                }
                members.values_mut().for_each(mark);
            }
            Value::Array(items) => items.iter_mut().for_each(mark),
            _ => {}
        }
    }
    let Ok(mut value) = serde_json::from_str(line) else {
        return line.to_string();
    };
    mark(&mut value);
    value.to_string()
}

fn without_settings(line: &str) -> String {
    fn strip(value: &mut Value) {
        match value {
            Value::Object(members) => {
                members.remove("settings");
                members.values_mut().for_each(strip);
            }
            Value::Array(items) => items.iter_mut().for_each(strip),
            _ => {}
        }
    }
    let Ok(mut value) = serde_json::from_str(line) else {
        return line.to_string();
    };
    strip(&mut value);
    value.to_string()
}
