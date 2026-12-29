//! The plugin's connection: ends an archived session's ownership while the daemon runs, publishes
//! where the pull requests stand, answers their controls, and objects to an archive that would
//! leave one open.

use std::collections::{BTreeSet, HashSet};
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::net::UnixStream;
use tokio::time::{Instant, MissedTickBehavior};
use uniji_cli::session::is_archived;
use uniji_client::daemon::Connection;
use uniji_client::{DaemonWriter, UnixLink};
use uniji_config::{HookEvent, Instance, OnFailure};
use uniji_plugins::wire::method::{
    CONTROL_INVOKED, HOOK_EVENT, PUBLISH_ITEMS, REGISTER_HOOKS, REQUEST_ATTENTION,
};
use uniji_plugins::wire::{
    AnsweredHook, ControlInvokedResponse, HookEventAnswer, HookEventDecision, HookEventRequest,
    HookEventResponse, PublishItemsRequest, PublishItemsResponse, PublishedItem,
    RegisterHooksRequest, RequestAttentionRequest,
};
use uniji_protocol::daemon::{Profile, initialize_as};
use uniji_protocol::envelope::{Envelope, RequestId, ResponsePayload, RpcError};
use uniji_protocol::event::Event;
use uniji_protocol::initialize::{Implementation, InitializeRequest};
use uniji_protocol::meta;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsRequestExt as _, ListSessionsResponse, SessionArchiveFilter,
    SessionId, SessionInfo,
};

use crate::files::Files;
use crate::guard;
use crate::log::Log;
use crate::manifest::NAME;
use crate::owners::{Held, Owners};

/// JSON-RPC's code for an error of the server's own. The daemon passes on the message alone.
const REFUSED: i64 = -32000;
const AFTER_A_REFUSAL: Duration = Duration::from_secs(30);
/// How long an archive waits for the answer, in seconds.
const ANSWERS_WITHIN: u64 = 5;

/// Releases what the sessions of `held` own that `every` shows archived or, being deleted, no
/// longer has. `held` is read before `every`, or a session started in between would seem deleted.
pub(crate) fn settle(owners: &Owners, held: &Held, every: &[SessionInfo]) -> Result<()> {
    let live: HashSet<&str> = every
        .iter()
        .filter(|session| !is_archived(session))
        .map(|session| session.id.as_str())
        .collect();
    let ended: Vec<&str> = held
        .values()
        .map(String::as_str)
        .filter(|session| !live.contains(session))
        .collect();
    Ok(owners.release_sessions(&ended)?)
}

/// Files `session` under *Needs you*, for `reason`.
pub(crate) async fn request_attention(socket: &Path, session: &str, reason: &str) -> Result<()> {
    let stream = UnixStream::connect(socket)
        .await
        .with_context(|| format!("connecting to the Uniji daemon at {}", socket.display()))?;
    let mut connection =
        uniji_client::handshake_with(UnixLink::new(stream), initialize(None)).await?;
    let asked = serde_json::to_value(RequestAttentionRequest {
        session_id: session.to_string(),
        reason: reason.to_string(),
    })?;
    let (sent, _) = connection
        .writer
        .send_method(REQUEST_ATTENTION, asked)
        .await?;
    while let Some(line) = connection.lines.next_line().await? {
        if let Ok(Envelope::Response {
            id: Some(id),
            payload,
        }) = serde_json::from_str(&line)
            && id == sent
        {
            return match payload {
                ResponsePayload::Result(_) => Ok(()),
                refused => bail!("the daemon refused the request: {refused:?}"),
            };
        }
    }
    bail!("the daemon closed the connection before it answered")
}

/// Follows the daemon of `instance` until the connection ends: releases what each session owns once
/// it is archived or deleted, those that ended while nothing followed included, publishes the pull
/// requests' states as they change, looking every `look`, answers their controls, and objects to
/// archiving a session that has one open. `token` is the one the daemon started the plugin with.
///
/// # Errors
///
/// When the daemon cannot be reached or refuses the connection, or the record cannot be written.
pub async fn follow(instance: &Instance, token: Option<&str>, look: Duration) -> Result<()> {
    let socket = instance.socket();
    let stream = UnixStream::connect(&socket)
        .await
        .with_context(|| format!("connecting to the Uniji daemon at {}", socket.display()))?;
    let connection = uniji_client::handshake_with(UnixLink::new(stream), initialize(token)).await?;
    let Connection {
        mut writer,
        mut lines,
        initialized,
    } = connection;
    let files = Files::at(&crate::files(instance));
    let every = ListSessionsRequest::default()
        .archived_if_served(SessionArchiveFilter::Include, &initialized.capabilities);
    let held = files.owners.all()?;
    let registered = register(&mut writer).await?;
    let (listing, _) = writer.send(ClientRequest::ListSessions(every)).await?;
    let mut publisher = Publisher::new(files.clone());
    let mut is_settled = false;
    let mut looks = tokio::time::interval(look);
    looks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        let line = tokio::select! {
            line = lines.next_line() => line?,
            _ = looks.tick(), if is_settled => {
                publisher.publish(&mut writer).await?;
                continue;
            }
        };
        let Some(line) = line else {
            return Ok(());
        };
        match serde_json::from_str(&line) {
            Ok(Envelope::Response {
                id: Some(id),
                payload,
            }) if id == listing => match payload {
                ResponsePayload::Result(listed) => {
                    let listed: ListSessionsResponse = serde_json::from_value(listed)
                        .context("reading the daemon's session list")?;
                    settle(&files.owners, &held, &listed.sessions)?;
                    is_settled = true;
                }
                refused => bail!("the daemon refused its session list: {refused:?}"),
            },
            Ok(Envelope::Response {
                id: Some(id),
                payload: ResponsePayload::Error(refused),
            }) if id == registered => {
                eprintln!("uniji-github: the daemon refused the archive check: {refused:?}");
            }
            Ok(Envelope::Response {
                id: Some(id),
                payload,
            }) => publisher.answered(&id, payload),
            Ok(Envelope::Request { id, method, params }) if method == HOOK_EVENT => {
                writer.reply(&asked_of(&files, id, params)?).await?;
            }
            Ok(Envelope::Request { id, method, params }) if method == CONTROL_INVOKED => {
                let asked = serde_json::from_value(params.unwrap_or_default());
                let done = match asked {
                    Ok(asked) => files.used(&asked),
                    Err(_) => Err("The plugin has no such control.".to_string()),
                };
                writer.reply(&answer(id, done)?).await?;
                publisher.publish(&mut writer).await?;
            }
            Ok(Envelope::Notification {
                method,
                params: Some(params),
            }) => match Event::from_notification(&method, params) {
                Some(Ok(Event::SessionChanged(changed))) => {
                    if is_archived(&changed.session) {
                        files.owners.release_sessions(&[&changed.session.id])?;
                    }
                    publisher.unknown.remove(&changed.session.id);
                }
                Some(Ok(Event::SessionDeleted(deleted))) => {
                    files.owners.release_sessions(&[&deleted.session_id])?;
                }
                _ => {}
            },
            _ => {}
        }
    }
}

/// Asks to be asked before a session is archived. A plugin that fails or is slow holds no archive.
async fn register(to: &mut DaemonWriter) -> Result<RequestId> {
    let request = RegisterHooksRequest {
        plugin: NAME.to_string(),
        hooks: vec![AnsweredHook {
            event: HookEvent::PreArchive,
            tool: None,
            source: None,
            timeout: Some(ANSWERS_WITHIN),
            on_failure: Some(OnFailure::Allow),
        }],
    };
    let params = serde_json::to_value(request)?;
    Ok(to.send_method(REGISTER_HOOKS, params).await?.0)
}

/// The reply to a `hook_event` request.
fn asked_of(files: &Files, id: RequestId, params: Option<serde_json::Value>) -> Result<Envelope> {
    let asked = serde_json::from_value(params.unwrap_or_default());
    let Ok(HookEventRequest::PreArchive(archive)) = asked else {
        let why = "The plugin answers no such event.";
        return Ok(Envelope::error(id, RpcError::new(REFUSED, why)));
    };
    Ok(match guard::objection(files, &archive) {
        Ok(objection) => {
            let answer = objection.map(|reason| HookEventAnswer {
                decision: Some(HookEventDecision::Deny),
                reason: Some(reason),
                ..HookEventAnswer::default()
            });
            Envelope::result(id, serde_json::to_value(HookEventResponse(answer))?)
        }
        Err(error) => Envelope::error(id, RpcError::new(REFUSED, error.to_string())),
    })
}

fn answer(id: RequestId, done: Result<(), String>) -> Result<Envelope> {
    Ok(match done {
        Ok(()) => Envelope::result(id, serde_json::to_value(ControlInvokedResponse {})?),
        Err(why) => Envelope::error(id, RpcError::new(REFUSED, why)),
    })
}

/// Keeps what this connection published the same as what the files say.
struct Publisher {
    files: Files,
    published: Vec<PublishedItem>,
    /// The last publication, until it is answered.
    asked: Option<RequestId>,
    /// The sessions the daemon said it does not hold.
    unknown: BTreeSet<SessionId>,
    not_before: Instant,
    log: Log,
}

impl Publisher {
    fn new(files: Files) -> Self {
        Self {
            files,
            published: Vec::new(),
            asked: None,
            unknown: BTreeSet::new(),
            not_before: Instant::now(),
            log: Log::default(),
        }
    }

    async fn publish(&mut self, to: &mut DaemonWriter) -> Result<()> {
        if Instant::now() < self.not_before {
            return Ok(());
        }
        let mut items = match self.files.items() {
            Ok(items) => items,
            Err(error) => {
                self.log.say(&error.to_string());
                return Ok(());
            }
        };
        items.retain(|item| !self.unknown.contains(&item.session_id));
        if items == self.published {
            return Ok(());
        }
        let request = PublishItemsRequest {
            plugin: NAME.to_string(),
            items: items.clone(),
        };
        let params = serde_json::to_value(request)?;
        let (id, _) = to.send_method(PUBLISH_ITEMS, params).await?;
        self.asked = Some(id);
        self.published = items;
        Ok(())
    }

    fn answered(&mut self, id: &RequestId, payload: ResponsePayload) {
        if self.asked.as_ref() != Some(id) {
            return;
        }
        self.asked = None;
        match payload {
            ResponsePayload::Result(taken) => {
                let taken: PublishItemsResponse = serde_json::from_value(taken).unwrap_or_default();
                self.unknown.extend(taken.unknown_sessions);
            }
            refused => {
                self.log.say(&format!(
                    "the daemon refused the pull requests' states: {refused:?}"
                ));
                self.published.clear();
                self.not_before = Instant::now() + AFTER_A_REFUSAL;
            }
        }
    }
}

fn initialize(token: Option<&str>) -> InitializeRequest {
    let client = Implementation::new("uniji-github", env!("CARGO_PKG_VERSION"));
    let mut request = initialize_as(client, Profile::Trusted);
    if let Some(token) = token
        && let Some(members) = request
            .meta
            .as_mut()
            .and_then(|held| held.get_mut(meta::key::INITIALIZE))
            .and_then(serde_json::Value::as_object_mut)
    {
        members.insert(uniji_plugins::TOKEN_MEMBER.to_string(), token.into());
    }
    request
}
