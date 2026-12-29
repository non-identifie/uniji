//! One paired Orca host: the session list its status stream keeps, the sessions followed, and
//! the writes sent to them.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use base64::Engine as _;
use serde_json::{Value, json};
use tokio::sync::{Notify, OnceCell, broadcast, mpsc};
use tokio::task::JoinSet;
use uniji_protocol::envelope::{RpcError, TooLarge, TooLargeOf};
use uniji_protocol::event::Event;
use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
use uniji_protocol::initialize::UpstreamCapability;
use uniji_protocol::prompt::{
    CancelSessionNotification, ContentBlock, PromptDelivery, PromptRequest, PromptResponse,
    file_path, media_id, upload_id,
};
use uniji_protocol::session::{
    ForkHistory, ListSessionsRequest, ListSessionsRequestExt as _, ListSessionsResponse,
    NewSessionRequest, NewSessionResponse, OpenSessionRequest, PageRequest, ResumeSessionRequest,
    ResumeSessionResponse,
};
use uniji_server::backend::{Emitted, History, Reply, Withdraw, Withdrawal};
use uniji_server::file_links::{content_link, host_media_name, linked_host_file};
use uniji_server::held::{PromptFile, PromptFiles};
use uniji_server::list_feed::ListFeed;
use uniji_server::prompt_text::text_with_uploads;
use uniji_server::snapshot::SnapshotHold;
use uniji_server::submissions::Submissions;
use uniji_server::title::PersonTitles;
use uniji_server::upload::{MAX_UPLOAD, check_image_type, extension_for, mime_for};

use crate::bots;
use crate::client::{ConnectError, RequestError, bounded};
use crate::client_events;
use crate::files::{self, Linking, Workspaces};
use crate::follow::{self, Live};
use crate::fork::{self, FORK};
use crate::link::{Link, LinkError};
use crate::list::{Sessions, is_rows_snapshot, publish};
use crate::marks;
use crate::media::{self, Media};
use crate::pairing::Pairing;
use crate::quiet;
use crate::tabs;
use crate::write;

/// `AGENT_SESSION_ATTACHMENT_MAX_BYTES`.
const MAX_ATTACHMENT: u64 = 50 * 1024 * 1024;
/// `AGENT_SESSION_ATTACHMENT_CHUNK_BASE64_CHARS`: whole base64 groups of 384 KiB.
const CHUNK_CHARS: usize = 384 * 1024 / 3 * 4;
const RELIST_CEILING: Duration = Duration::from_secs(5);
/// The app gives a handshake 10 seconds, and `initialize` waits on this read.
const AGENTS_WAIT: Duration = Duration::from_secs(8);
/// What `agentSession.subscribeStatus` refuses with until a chat starts on the host: Orca builds
/// its chat host for the first `create`, never for the status stream. Orca 1.4.318 sends it as the
/// message of a `runtime_error`.
const NO_CHAT_HOST: &str = "structured_agent_session_unsupported";
/// How long connecting waits on the first census of tabs.
const TABS_WAIT: Duration = Duration::from_secs(8);
/// How long a message Orca handed the agent waits to reach the journal.
const RECORD_WAIT: Duration = Duration::from_secs(10);

/// A prompt Orca holds as a queued card until a turn takes it, oldest first.
#[derive(Debug)]
struct Waiting {
    operation: String,
    cancelled: Arc<Notify>,
    /// Its card is gone with its chat, so it has only to be answered.
    withdrawn: Arc<Notify>,
}

/// How many closes of a chat began, and how many of those are over.
#[derive(Debug, Default, Clone, Copy)]
struct Closes {
    begun: u64,
    over: u64,
}

/// A close of a chat, over once dropped.
pub(crate) struct Closing<'a> {
    hub: &'a Hub,
    id: &'a str,
}

impl Drop for Closing<'_> {
    fn drop(&mut self) {
        if let Some(closes) = locked(&self.hub.closes).get_mut(self.id) {
            closes.over += 1;
        }
    }
}

/// What `uniji-server` serves the Uniji protocol from, for one paired Orca host.
#[derive(Debug)]
pub struct Hub {
    pub(crate) link: Arc<Link>,
    pub(crate) media: Media,
    pub(crate) sessions: Arc<ListFeed<Sessions>>,
    created: Mutex<HashSet<String>>,
    /// Wakes a session list waiting for the host's first chat.
    relist: Arc<Notify>,
    offered: Mutex<Vec<String>>,
    followed: Mutex<HashMap<String, Arc<OnceCell<Arc<Live>>>>>,
    waiting: Mutex<HashMap<String, VecDeque<Waiting>>>,
    closes: Mutex<HashMap<String, Closes>>,
    upstream: UpstreamCapability,
    /// The host's own capability names, read once at connect.
    offers: HashSet<String>,
    /// The host's home, read once at connect.
    pub(crate) home: Option<String>,
    pub(crate) events: broadcast::Sender<Emitted>,
    pub(crate) submissions: Submissions<Withdraw>,
    pub(crate) titles: PersonTitles,
    /// Aborted with the hub: a quiet stream would outlive it, socket and all.
    _followers: JoinSet<()>,
}

pub(crate) fn locked<T>(held: &Mutex<T>) -> MutexGuard<'_, T> {
    held.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Why a write was not taken: no answer to it, or Orca's `refusal`.
#[derive(Debug)]
pub(crate) enum Unwritten {
    Link(LinkError),
    Refused(Value),
}

pub(crate) fn refused_write(method: &str, refusal: &Value) -> RpcError {
    failure(format!(
        "Orca refused {method}: {} {}",
        refusal["code"].as_str().unwrap_or("unknown"),
        refusal["message"].as_str().unwrap_or_default()
    ))
}

pub(crate) fn failure(error: impl std::fmt::Display) -> RpcError {
    RpcError::agent_failed(error.to_string(), None)
}

pub(crate) fn encoded<T: serde::Serialize>(value: &T) -> Reply {
    serde_json::to_value(value).map_err(|error| RpcError::internal_error(error.to_string()))
}

impl Hub {
    /// Connects to the host `pairing` names, checks it is one this crate speaks, and returns once
    /// the host has sent its rows, following them from then on, across reconnects. A host that has
    /// never held a chat lists none until one starts.
    ///
    /// # Errors
    ///
    /// [`ConnectError`] naming the step that failed.
    pub async fn connect(pairing: &Pairing) -> Result<Arc<Self>, ConnectError> {
        let (link, status) = Box::pin(Link::open(pairing)).await?;
        let link = Arc::new(link);
        let mut stream = subscribe_status(&link)
            .await
            .map_err(|error| ConnectError::Protocol(error.to_string()))?;
        let mut sessions = bounded("the session list", until_rows(&mut stream))
            .await??
            .unwrap_or_default();
        if let Some(listed) = Box::pin(read_workspaces(&link)).await {
            sessions.place(&listed);
        }
        if let Some(roster) = Box::pin(bots::read(&link)).await {
            sessions.set_bots(roster);
        }
        if let Some(marks) = Box::pin(marks::read(&link)).await {
            sessions.set_marks(marks);
        }
        let tabs = Box::pin(first_tabs(&link, &mut sessions)).await;
        Box::pin(quiet::settle(&link, &mut sessions)).await;
        let woken = sessions.woken();
        let home = files::home(&link).await;
        let events = broadcast::channel(1024).0;
        let sessions = Arc::new(ListFeed::new(sessions, events.clone()));
        let (touch_tx, touch_rx) = mpsc::unbounded_channel();
        let relist = Arc::new(Notify::new());
        tokio::spawn(follow_rows(
            Arc::clone(&link),
            Arc::downgrade(&sessions),
            stream,
            touch_tx,
            Arc::clone(&relist),
        ));
        let mut followers = JoinSet::new();
        followers.spawn(client_events::follow(
            Arc::clone(&link),
            Arc::downgrade(&sessions),
        ));
        followers.spawn(tabs::follow(
            Arc::clone(&link),
            Arc::downgrade(&sessions),
            tabs,
        ));
        followers.spawn(quiet::follow(
            Arc::clone(&link),
            Arc::downgrade(&sessions),
            woken,
        ));
        let left = events.subscribe();
        let hub = Arc::new(Self {
            link,
            media: Media::default(),
            sessions,
            created: Mutex::new(HashSet::new()),
            relist,
            offered: Mutex::new(Vec::new()),
            followed: Mutex::new(HashMap::new()),
            waiting: Mutex::new(HashMap::new()),
            closes: Mutex::default(),
            upstream: UpstreamCapability {
                name: "orca".into(),
                version: status["appVersion"].as_str().map(ToString::to_string),
                hostname: status["machineName"].as_str().map(ToString::to_string),
            },
            offers: status["capabilities"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|name| name.as_str().map(ToString::to_string))
                .collect(),
            home,
            events,
            submissions: Submissions::remembering(),
            titles: PersonTitles::default(),
            _followers: followers,
        });
        tokio::spawn(forget_left(Arc::downgrade(&hub), left));
        tokio::spawn(reread_touched_options(Arc::downgrade(&hub), touch_rx));
        Ok(hub)
    }

    pub(crate) fn offers(&self, capability: &str) -> bool {
        self.offers.contains(capability)
    }

    pub(crate) fn upstream(&self) -> &UpstreamCapability {
        &self.upstream
    }

    pub(crate) fn events(&self) -> broadcast::Receiver<Emitted> {
        self.events.subscribe()
    }

    /// The agents a chat can start on, read again from the host. A read that fails keeps the last
    /// one, or before any the agents that have a chat.
    pub(crate) async fn agents(&self) -> Vec<String> {
        match tokio::time::timeout(AGENTS_WAIT, read_agents(&self.link)).await {
            Ok(Ok((offered, mut forks))) => {
                if !self.offers(FORK) {
                    forks.clear();
                }
                publish(&self.sessions, |rows| rows.set_forks(forks));
                locked(&self.offered).clone_from(&offered);
                return offered;
            }
            Ok(Err(error)) => tracing::warn!(%error, "reading Orca's agents"),
            Err(_) => tracing::warn!("Orca did not list its agents within {AGENTS_WAIT:?}"),
        }
        let held = locked(&self.offered).clone();
        if held.is_empty() {
            self.sessions.lock().agents().into_iter().collect()
        } else {
            held
        }
    }

    /// The first agent advertised, which a request naming none runs on.
    pub(crate) async fn default_agent(&self) -> String {
        let held = locked(&self.offered).first().cloned();
        match held {
            Some(agent) => Some(agent),
            None => self.agents().await.into_iter().next(),
        }
        .unwrap_or_else(|| "claude".to_string())
    }

    pub(crate) fn default_cwd(&self) -> Option<String> {
        let sessions = self.sessions.lock();
        let workspace = sessions.latest_workspace()?;
        workspace.to_str().map(ToString::to_string)
    }

    pub(crate) fn known(&self, session_id: &str) -> Result<(), RpcError> {
        if self.sessions.lock().contains(session_id) || locked(&self.created).contains(session_id) {
            Ok(())
        } else {
            Err(RpcError::unknown_session(session_id))
        }
    }

    pub(crate) fn list_sessions(&self, params: &ListSessionsRequest) -> Reply {
        uniji_server::check_list_sessions(params)?;
        let (sessions, seq) = {
            let held = self.sessions.lock();
            (held.summaries(), held.seq())
        };
        let mut sessions: Vec<_> = sessions.into_iter().filter(params.admits()).collect();
        uniji_server::most_recent_first(&mut sessions);
        encoded(&ListSessionsResponse::new(sessions, seq))
    }

    pub(crate) fn followed_lives(&self) -> Vec<Arc<Live>> {
        locked(&self.followed)
            .values()
            .filter_map(|cell| cell.get().cloned())
            .collect()
    }

    pub(crate) fn followed_live(&self, session_id: &str) -> Option<Arc<Live>> {
        locked(&self.followed)
            .get(session_id)
            .and_then(|cell| cell.get().cloned())
    }

    pub(crate) async fn live(&self, session_id: &str) -> Result<Arc<Live>, RpcError> {
        self.known(session_id)?;
        let cell = Arc::clone(
            locked(&self.followed)
                .entry(session_id.to_string())
                .or_default(),
        );
        let live = cell
            .get_or_try_init(|| {
                Box::pin(async {
                    let around = follow::Around {
                        media: self.media.clone(),
                        linking: Linking {
                            link: Arc::clone(&self.link),
                            sessions: Arc::clone(&self.sessions),
                            home: self.home.as_deref().map(PathBuf::from),
                        },
                    };
                    let live = follow::open(&self.link, &self.events, session_id, around).await?;
                    self.refresh_options(&live).await;
                    Ok::<_, String>(live)
                })
            })
            .await
            .map_err(failure)?;
        Ok(Arc::clone(live))
    }

    pub(crate) async fn open_session(
        &self,
        params: OpenSessionRequest,
        hold: &SnapshotHold,
    ) -> Reply {
        uniji_server::page::refuse_empty(params.limit)?;
        let live = self.live(&params.session_id).await?;
        let transcript = live.transcript.lock().await;
        hold.begin();
        let mut opened = transcript.opened(
            params.session_id,
            params.limit,
            live.pending(),
            live.waits.blocking(),
        );
        opened
            .prompt_suggestions
            .clone_from(&transcript.own.suggestions);
        encoded(&opened)
    }

    /// Follows the session, which makes its updates reach the resuming connection; Orca has no
    /// archive to bring a session back from. The Orca backend page § Sessions
    pub(crate) async fn resume(&self, params: ResumeSessionRequest) -> Reply {
        let id = params.session_id;
        let live = self.live(&id).await?;
        self.set_starting(&id, &params.config_options).await?;
        let transcript = live.transcript.lock().await;
        encoded(
            &ResumeSessionResponse::new()
                .config_options(uniji_server::model_config::present(
                    &transcript.config_options,
                ))
                .available_commands(transcript.commands.clone()),
        )
    }

    pub(crate) async fn page(&self, params: PageRequest, hold: &SnapshotHold) -> Reply {
        uniji_server::page::refuse_empty(Some(params.limit))?;
        let live = self.live(&params.session_id).await?;
        let transcript = live.transcript.lock().await;
        hold.begin();
        encoded(&transcript.paged(params.session_id, params.before, params.limit))
    }

    pub(crate) async fn current_state(&self, session_id: &str) -> Result<History, RpcError> {
        let live = self.live(session_id).await?;
        let transcript = live.transcript.lock().await;
        let usage = self.sessions.lock().usage(session_id);
        Ok((
            transcript.current_state(session_id, live.waits.blocking(), usage.as_ref()),
            0,
        ))
    }

    async fn write(
        &self,
        method: &str,
        session_id: &str,
        fence: Option<u64>,
        operation: &str,
        fields: Value,
    ) -> Result<Value, RpcError> {
        self.write_as(method, method, session_id, fence, operation, fields)
            .await
    }

    /// A write whose fingerprint names `fingerprinted`, as `agentSession.respondTo:<kind>` does.
    pub(crate) async fn write_as(
        &self,
        method: &str,
        fingerprinted: &str,
        session_id: &str,
        fence: Option<u64>,
        operation: &str,
        fields: Value,
    ) -> Result<Value, RpcError> {
        self.try_write(method, fingerprinted, session_id, fence, operation, fields)
            .await
            .map_err(|unwritten| match unwritten {
                Unwritten::Link(error) => request_failure(session_id, &error),
                Unwritten::Refused(refusal) => refused_write(method, &refusal),
            })
    }

    pub(crate) async fn try_write(
        &self,
        method: &str,
        fingerprinted: &str,
        session_id: &str,
        fence: Option<u64>,
        operation: &str,
        fields: Value,
    ) -> Result<Value, Unwritten> {
        let params = write::params(fingerprinted, session_id, fence, operation, fields);
        let mut result = self
            .link
            .request(method, &params)
            .await
            .map_err(Unwritten::Link)?;
        if result["ok"] == true {
            return Ok(result);
        }
        Err(Unwritten::Refused(result["refusal"].take()))
    }

    pub(crate) async fn prompt(
        &self,
        params: PromptRequest,
        delivery: Option<PromptDelivery>,
        mut withdrawal: Withdrawal,
    ) -> Reply {
        let id = params.session_id.0.to_string();
        uniji_protocol::prompt::check_prompt(&params.prompt, &crate::list::prompt_capabilities())?;
        let live = self.live(&id).await?;
        let steer = delivery == Some(PromptDelivery::Steer);
        if steer && live.transcript.lock().await.running && !self.sessions.lock().takes_steer(&id) {
            return Err(RpcError::steering_unsupported(&id));
        }
        let files = self.media.uploads().prompt_files(&id, &params.prompt)?;
        let uploads = files.ids();
        let blocks = self.message_blocks(&id, &params.prompt, files).await?;
        let item = self
            .deliver(&live, blocks, &uploads, steer, &mut withdrawal)
            .await?;
        encoded(&PromptResponse::new(item))
    }

    /// Sends `blocks`, which carry `uploads`, as a message, answering its item once Orca handed it
    /// to the agent and the journal holds it.
    pub(crate) async fn deliver(
        &self,
        live: &Live,
        blocks: Vec<Value>,
        uploads: &[String],
        steer: bool,
        withdrawal: &mut Withdrawal,
    ) -> Result<String, RpcError> {
        if blocks.is_empty() {
            return Err(RpcError::invalid_params(
                "Orca takes a message with text, a link or an image",
            ));
        }
        let id = &live.id;
        let fence = live.position().fence;
        let operation = write::operation_id();
        let fields = json!({
            "body": {"kind": "message", "role": "user", "blocks": blocks},
            "delivery": "queue-if-active",
        });
        let closes = self.closes(id);
        let sent = self
            .write("agentSession.send", id, fence, &operation, fields)
            .await?;
        if let Some(fence) = sent["fence"].as_u64() {
            live.position().fence = Some(fence);
        }
        let operation = sent["value"]["clientMessageId"]
            .as_str()
            .unwrap_or(&operation)
            .to_string();
        let message = if sent["value"]["queued"].is_object() {
            self.queued(live, operation, steer, closes, withdrawal)
                .await?
        } else {
            operation
        };
        self.media.uploads().sent(uploads);
        let item = submitted_item(&message);
        let mut events = self.events.subscribe();
        if tokio::time::timeout(RECORD_WAIT, recorded(live, &mut events, &item))
            .await
            .is_err()
        {
            tracing::warn!(session = %id, "Orca never journaled the message");
        }
        Ok(item)
    }

    /// The message `prompt` goes as, its images and `files` first stored on the host for
    /// `session_id`. The Orca backend page § Writes
    pub(crate) async fn message_blocks(
        &self,
        session_id: &str,
        prompt: &[ContentBlock],
        mut files: PromptFiles,
    ) -> Result<Vec<Value>, RpcError> {
        let mut images = Vec::new();
        let mut lines = HashMap::new();
        for block in prompt {
            match block {
                ContentBlock::Image(image) => {
                    let mime_type = image.mime_type.to_string();
                    let name = format!("image.{}", extension_for(&mime_type));
                    images.push(self.store(session_id, &name, &image.data).await?);
                }
                ContentBlock::ResourceLink(link) => {
                    let Some(upload) = upload_id(&link.uri) else {
                        continue;
                    };
                    let Some(PromptFile {
                        mime_type,
                        base64: data,
                    }) = files.take(upload)
                    else {
                        continue;
                    };
                    if check_image_type(&link.name, &mime_type).is_ok() {
                        // Orca previews a stored file by its extension.
                        let mut name = link.name.clone();
                        if !mime_for(Path::new(&name)).starts_with("image/") {
                            name = format!("{name}.{}", extension_for(&mime_type));
                        }
                        images.push(self.store(session_id, &name, &data).await?);
                    } else {
                        let path = self.store(session_id, &link.name, &data).await?;
                        // Orca's claim on a file named in text ends at whitespace unless quoted.
                        let path = if path.contains(char::is_whitespace) {
                            format!("\"{path}\"")
                        } else {
                            path
                        };
                        lines.insert(upload.to_string(), format!("{}: {path}", link.name));
                    }
                }
                _ => {}
            }
        }
        let text = text_with_uploads(prompt, |link| {
            upload_id(&link.uri).and_then(|upload| lines.get(upload).cloned())
        });
        let text = text.trim_end();
        let text = (!text.is_empty()).then(|| json!({"type": "text", "text": text}));
        let images = images
            .into_iter()
            .map(|path| json!({"type": "image-ref", "path": path}));
        Ok(text.into_iter().chain(images).collect())
    }

    /// The `clientMessageId` Orca hands the agent the queued `card` as, once it has.
    async fn queued(
        &self,
        live: &Live,
        card: String,
        steer: bool,
        closes: Closes,
        withdrawal: &mut Withdrawal,
    ) -> Result<String, RpcError> {
        if steer
            && !self.closed_since(&live.id, closes)
            && let Some(message) = self.steer_card(live, &card).await?
        {
            return Ok(message);
        }
        let cancelled = Arc::new(Notify::new());
        let withdrawn = Arc::new(Notify::new());
        locked(&self.waiting)
            .entry(live.id.clone())
            .or_default()
            .push_back(Waiting {
                operation: card.clone(),
                cancelled: Arc::clone(&cancelled),
                withdrawn: Arc::clone(&withdrawn),
            });
        // This lets the session's next request run, so it follows the steer's second write, and
        // the card's registration, which a close reads.
        if let Some(queued) = withdrawal.queued() {
            let _ = queued.send(());
        }
        // A chat that left the list, or was closing, while the card was being sent had no prompt
        // to withdraw.
        if self.known(&live.id).is_err() || self.closed_since(&live.id, closes) {
            self.withdraw_waiting(live).await;
        }
        let handed = tokio::select! {
            biased;
            () = withdrawn.notified() => Err(withdrawn_before_handed()),
            handed = self.until_handed(live, &card, &cancelled, withdrawal) => handed,
        };
        if let Some(waiting) = locked(&self.waiting).get_mut(&live.id) {
            waiting.retain(|waiting| waiting.operation != card);
        }
        handed
    }

    /// Moves `card` into the running turn, answering the message it went as, or `None` while
    /// Orca still holds it or once its queue took it first. A card that cannot join is deleted,
    /// so nothing is sent twice.
    async fn steer_card(&self, live: &Live, card: &str) -> Result<Option<String>, RpcError> {
        let refused = if self.sessions.lock().takes_steer(&live.id) {
            let fence = live.position().fence;
            let steered = self
                .write(
                    "agentSession.queuedMessageSend",
                    &live.id,
                    fence,
                    &write::operation_id(),
                    json!({"messageId": card}),
                )
                .await;
            match steered {
                Ok(steered) => {
                    let value = &steered["value"];
                    return Ok(value["submission"]
                        .is_object()
                        .then(|| value["clientMessageId"].as_str().map(ToString::to_string))
                        .flatten());
                }
                Err(refused) => refused,
            }
        } else {
            RpcError::steering_unsupported(&live.id)
        };
        match self.delete_card(live, card).await {
            Ok(deleted) if deleted["value"]["disposition"] == "dispatched" => Ok(None),
            Ok(_) => Err(refused),
            Err(error) => Err(RpcError::unanswered(format!(
                "{}; and the card could not be deleted: {}",
                refused.message, error.message
            ))),
        }
    }

    async fn delete_card(&self, live: &Live, card: &str) -> Result<Value, RpcError> {
        let fence = live.position().fence;
        self.write(
            "agentSession.queuedMessageDelete",
            &live.id,
            fence,
            &write::operation_id(),
            json!({"messageId": card}),
        )
        .await
    }

    /// Orca pauses its queue after a Stop, a failure or a restart, holding the cards in it.
    async fn resume_queue(&self, live: &Live) {
        let fence = live.position().fence;
        if let Err(error) = self
            .write(
                "agentSession.queuedMessagesResume",
                &live.id,
                fence,
                &write::operation_id(),
                json!({}),
            )
            .await
        {
            tracing::warn!(session = %live.id, error = %error.message, "resuming Orca's queue");
        }
    }

    /// Waits for Orca to hand `card` to the agent, resuming a queue paused over it, and deleting
    /// it when the client withdraws it or a cancel finds no turn running.
    async fn until_handed(
        &self,
        live: &Live,
        card: &str,
        cancelled: &Notify,
        withdrawal: &mut Withdrawal,
    ) -> Result<String, RpcError> {
        let mut queue = live.queue.subscribe();
        loop {
            let (handed, held) = {
                let queue = queue.borrow_and_update();
                (queue.handed.get(card).cloned(), queue.held.contains(card))
            };
            if let Some(message) = handed {
                return Ok(message);
            }
            if held {
                // Orca pauses the queue of a chat it closes, which a resume would reopen.
                if !self.closed_in_orca(&live.id).await {
                    self.resume_queue(live).await;
                } else if self.delete_card(live, card).await.map_err(|error| {
                    RpcError::unanswered(format!(
                        "Orca closed the chat and kept its card: {}",
                        error.message
                    ))
                })?["value"]["disposition"]
                    != "dispatched"
                {
                    return Err(withdrawn_before_handed());
                }
            }
            tokio::select! {
                _ = queue.changed() => continue,
                () = withdrawal.requested() => {}
                () = cancelled.notified() => {}
            }
            if self.delete_card(live, card).await?["value"]["deleted"] == true {
                return Err(withdrawn_before_handed());
            }
        }
    }

    /// Asked of Orca itself: the tab stream may not have caught up with the journal's.
    async fn closed_in_orca(&self, session_id: &str) -> bool {
        match self
            .link
            .request("session.tabs.listAll", &Value::Null)
            .await
        {
            Ok(census) => self.sessions.lock().has_no_tab_in(session_id, &census),
            Err(error) => {
                tracing::debug!(%error, "reading Orca's tabs");
                false
            }
        }
    }

    /// Deletes the cards waiting on `live`'s chat and answers their prompts as cancelled, so a
    /// chat being closed or gone sends none of them. One Orca already handed over is left.
    pub(crate) async fn withdraw_waiting(&self, live: &Live) {
        let waiting: Vec<(String, Arc<Notify>)> = locked(&self.waiting)
            .get(&live.id)
            .into_iter()
            .flatten()
            .map(|prompt| (prompt.operation.clone(), Arc::clone(&prompt.withdrawn)))
            .collect();
        for (card, withdrawn) in waiting {
            let gone = match self.delete_card(live, &card).await {
                Ok(deleted) => deleted["value"]["disposition"] != "dispatched",
                // A card that could not be deleted may still be sent while its chat stands.
                Err(_) => self.known(&live.id).is_err(),
            };
            if gone {
                withdrawn.notify_one();
            }
        }
    }

    /// Has a prompt sent before the close is over withdrawn once Orca queues it. Taken before the
    /// waiting prompts are read, so each is seen by one or the other.
    pub(crate) fn closing<'a>(&'a self, id: &'a str) -> Closing<'a> {
        locked(&self.closes)
            .entry(id.to_string())
            .or_default()
            .begun += 1;
        Closing { hub: self, id }
    }

    fn closes(&self, id: &str) -> Closes {
        locked(&self.closes).get(id).copied().unwrap_or_default()
    }

    /// Whether a close ran at any time since `earlier` was read.
    fn closed_since(&self, id: &str, earlier: Closes) -> bool {
        self.closes(id).begun > earlier.over
    }

    /// Whether a prompt sent here still waits on its card.
    pub(crate) fn has_waiting(&self, session_id: &str) -> bool {
        let waiting = locked(&self.waiting);
        waiting
            .get(session_id)
            .is_some_and(|cards| !cards.is_empty())
    }

    /// Drops what is held for chats that left the list.
    pub(crate) async fn forget(&self, ids: Vec<String>) {
        for id in ids {
            if self.sessions.lock().contains(&id) {
                continue;
            }
            locked(&self.created).remove(&id);
            self.media.forget_session(&id);
            if let Some(live) = self.followed_live(&id) {
                self.withdraw_waiting(&live).await;
            }
            // It may have been listed again while its cards were being deleted.
            if !self.sessions.lock().contains(&id) {
                locked(&self.followed).remove(&id);
                self.sessions.lock().drop_readings(&id);
            }
        }
    }

    fn followed_ids(&self) -> Vec<String> {
        locked(&self.followed).keys().cloned().collect()
    }

    /// Stores a file in the chat's attachments on the host, answering its path there.
    async fn store(&self, session_id: &str, name: &str, data: &str) -> Result<String, RpcError> {
        let size = uniji_server::upload::decoded_size(data);
        if size > MAX_ATTACHMENT {
            return Err(RpcError::too_large(
                &TooLarge {
                    what: TooLargeOf::Upload,
                    limit: MAX_ATTACHMENT,
                    size: Some(size),
                    name: Some(name.to_string()),
                },
                format!("{name} is {size} bytes, over the {MAX_ATTACHMENT} Orca takes"),
            ));
        }
        if base64::engine::general_purpose::STANDARD
            .decode(data)
            .is_err()
        {
            return Err(RpcError::invalid_params(format!(
                "{name}'s data is not base64"
            )));
        }
        let started = self
            .attachment(
                session_id,
                "agentSessionAttachment.uploadStart",
                json!({"sessionId": session_id, "name": name, "byteLength": size}),
            )
            .await?;
        let upload_id = started["uploadId"]
            .as_str()
            .ok_or_else(|| failure("Orca started an upload without naming it"))?
            .to_string();
        let mut chars = 0;
        loop {
            let end = (chars + CHUNK_CHARS).min(data.len());
            let appended = self
                .attachment(
                    session_id,
                    "agentSessionAttachment.uploadAppend",
                    json!({"uploadId": upload_id, "offset": chars / 4 * 3,
                        "contentBase64": &data[chars..end]}),
                )
                .await;
            if let Err(error) = appended {
                let abort = json!({"uploadId": upload_id});
                let _ = self
                    .attachment(session_id, "agentSessionAttachment.uploadAbort", abort)
                    .await;
                return Err(error);
            }
            chars = end;
            if chars >= data.len() {
                break;
            }
        }
        let committed = self
            .attachment(
                session_id,
                "agentSessionAttachment.uploadCommit",
                json!({"uploadId": upload_id}),
            )
            .await?;
        committed["path"]
            .as_str()
            .map(ToString::to_string)
            .ok_or_else(|| failure("Orca kept the upload without naming its path"))
    }

    async fn attachment(&self, session_id: &str, method: &str, params: Value) -> Reply {
        self.link
            .request(method, &params)
            .await
            .map_err(|error| request_failure(session_id, &error))
    }

    pub(crate) fn upload(&self, params: UploadFileRequest) -> Reply {
        self.media.uploads().upload(params, MAX_UPLOAD)
    }

    /// Refuses `action` on a bot's home chat.
    pub(crate) fn refuse_on_bot(&self, session_id: &str, action: &str) -> Result<(), RpcError> {
        if self.sessions.lock().bots().is_home(session_id) {
            return Err(uniji_server::bot::session_is_bot(action));
        }
        Ok(())
    }

    /// The picture of a bot the host listed with an upload.
    async fn avatar(&self, bot: &str, params: &FetchFileRequest) -> Reply {
        let uri = params.uri.as_str();
        let not_found = || RpcError::resource_not_found(uri);
        if !self.sessions.lock().bots().has_upload(bot) {
            return Err(not_found());
        }
        let read = self
            .link
            .request("bots.avatar.read", &json!({"botId": bot}))
            .await
            .map_err(failure)?;
        let bytes = read["png"]
            .as_str()
            .and_then(|png| base64::engine::general_purpose::STANDARD.decode(png).ok())
            .ok_or_else(not_found)?;
        uniji_server::fetch::linked(uri, bytes, "image/png".into(), params.preview, &[]).await
    }

    /// An upload is answered from what is held, a bot's avatar from the host's roster, a
    /// `uniji://file/` path from a workspace holding it, and a link to a file on the host only in
    /// the session whose transcript holds it.
    pub(crate) async fn fetch(&self, params: FetchFileRequest) -> Reply {
        let uri = params.uri.as_str();
        if let Some(bot) = uniji_server::bot::avatar_bot(uri) {
            return self.avatar(bot, &params).await;
        }
        if let Some(path) = file_path(uri) {
            return self.fetch_path(&params, &path).await;
        }
        let Some(id) = media_id(uri) else {
            return self.media.uploads().fetch(&params, MAX_UPLOAD);
        };
        let not_found = || RpcError::resource_not_found(uri);
        let session = params.session_id.as_deref().ok_or_else(not_found)?;
        self.known(session).map_err(|_| not_found())?;
        let live = self.live(session).await?;
        let linked = linked_host_file(live.transcript.lock().await.entries(), uri);
        if let Some((path, mime_type)) = linked {
            return self.fetch_named(&params, &path, mime_type).await;
        }
        let path = {
            let transcript = live.transcript.lock().await;
            content_link(transcript.entries(), uri)
                .and_then(|_| host_media_name(id))
                .ok_or_else(not_found)?
        };
        let workspace = self.sessions.lock().workspace(session);
        let max = match params.preview {
            Some(_) => MAX_ATTACHMENT,
            None => MAX_UPLOAD,
        };
        let (bytes, mime_type) =
            match media::read(&self.link, workspace.as_deref(), &path, uri, max).await {
                Err(error) if params.preview.is_some() && error.reason() == Some("tooLarge") => {
                    return Err(RpcError::no_preview(error.message));
                }
                read => read?,
            };
        uniji_server::fetch::linked(uri, bytes, mime_type, params.preview, &[]).await
    }

    pub(crate) async fn cancel(&self, params: CancelSessionNotification) -> Reply {
        let id = params.session_id.0.to_string();
        let live = self.live(&id).await?;
        let turn = {
            let transcript = live.transcript.lock().await;
            if !transcript.running {
                let first = locked(&self.waiting)
                    .get_mut(&id)
                    .and_then(VecDeque::pop_front);
                return match first {
                    Some(waiting) => {
                        waiting.cancelled.notify_one();
                        Ok(json!({}))
                    }
                    None => Err(RpcError::no_turn_running(&id)),
                };
            }
            transcript.own.running_turn.clone()
        };
        let fields = match turn.filter(|turn| !turn.is_empty()) {
            Some(turn) => json!({"turnId": turn}),
            None => json!({}),
        };
        let fence = live.position().fence;
        self.write(
            "agentSession.cancel",
            &id,
            fence,
            &write::operation_id(),
            fields,
        )
        .await?;
        Ok(json!({}))
    }

    pub(crate) async fn new_session(&self, params: NewSessionRequest) -> Reply {
        let cwd = params
            .cwd
            .clone()
            .or_else(|| self.default_cwd().map(PathBuf::from));
        let cwd = cwd.as_deref().ok_or_else(|| {
            RpcError::invalid_params("Orca makes a session in a workspace: name its cwd")
        })?;
        uniji_server::check_cwd(cwd)?;
        let agent = match params.uniji().adapter {
            Some(agent) => agent,
            None => self.default_agent().await,
        };
        let made = match params.uniji().worktree {
            Some(_) => {
                self.refuse_unoffered(&agent).await?;
                Some(self.cut_worktree(cwd, &agent).await?)
            }
            None => None,
        };
        let worktree = match &made {
            Some(made) => format!("path:{}", made.path),
            None => self.selector(cwd).await,
        };
        let id = match self.create_chat(&worktree, &agent).await {
            Ok(id) => id,
            Err(refused) => {
                return Err(match made {
                    Some(made) => made.left_behind(refused),
                    None => self.create_refusal(cwd, refused).await,
                });
            }
        };
        if made.is_some() {
            publish(&self.sessions, |rows| rows.manage(&id));
        }
        if let Err(refused) = self.set_starting(&id, &params.config_options).await {
            return Err(match made {
                Some(made) => made.left_behind(refused),
                None => refused,
            });
        }
        encoded(&NewSessionResponse::new(id))
    }

    /// Asked before a worktree is made, which a chat on an unknown agent would leave behind.
    async fn refuse_unoffered(&self, agent: &str) -> Result<(), RpcError> {
        let offered = self.agents().await;
        if offered.is_empty() || offered.iter().any(|name| name == agent) {
            return Ok(());
        }
        let message = format!("{agent} is not one of Orca's agents");
        Err(RpcError::unknown_agent(agent, message, Some(&offered)))
    }

    async fn create_chat(&self, worktree: &str, agent: &str) -> Result<String, RpcError> {
        let id = write::session_id();
        let created = self
            .write(
                "agentSession.create",
                &id,
                None,
                &write::operation_id(),
                json!({"worktree": worktree, "agent": agent}),
            )
            .await?;
        Ok(self.take_created(&created, id))
    }

    /// The id of the chat a `create` made, `minted` unless Orca names another, known from now on.
    pub(crate) fn take_created(&self, created: &Value, minted: String) -> String {
        let named = created["value"]["sessionId"].as_str();
        let id = named.map_or(minted, ToString::to_string);
        locked(&self.created).insert(id.clone());
        self.relist.notify_one();
        id
    }

    /// Orca's `path:` selector never matches a folder workspace, so one is named by its id.
    pub(crate) async fn selector(&self, cwd: &Path) -> String {
        let known = Workspaces::read(&self.link).await;
        match known.as_ref().and_then(|known| known.folder_at(cwd)) {
            Some(id) => format!("id:{id}"),
            None => format!("path:{}", cwd.display()),
        }
    }

    /// Orca refuses a folder it does not know as it refuses any start that failed, so the folder
    /// is looked up to say which it was.
    async fn create_refusal(&self, cwd: &Path, refused: RpcError) -> RpcError {
        match Workspaces::read(&self.link).await {
            Some(known) if !known.is_root(cwd) => RpcError::cwd_unavailable(
                cwd.display(),
                format!(
                    "Orca knows no workspace at {}: add the folder in Orca, then start the chat",
                    cwd.display()
                ),
                Some(&refused.message),
            ),
            _ => refused,
        }
    }
}

/// Resolves once the fold holds `item`, rechecking on each event the hub emits.
async fn recorded(live: &Live, events: &mut broadcast::Receiver<Emitted>, item: &str) {
    loop {
        if live.transcript.lock().await.own.holds(item) {
            return;
        }
        if let Err(broadcast::error::RecvError::Closed) = events.recv().await {
            std::future::pending::<()>().await;
        }
    }
}

/// The journal key of a message Orca minted before the provider echoed it.
/// `AgentJournalItemIdentity`'s `orca` arm, as a live send on Orca 1.4.312 gave it.
fn submitted_item(client_message_id: &str) -> String {
    format!("orca:{client_message_id}")
}

fn withdrawn_before_handed() -> RpcError {
    RpcError::request_cancelled("withdrawn before Orca handed it to the agent")
}

pub(crate) fn request_failure(session_id: &str, error: &LinkError) -> RpcError {
    match error {
        LinkError::Refused(RequestError { code, .. }) if code == "session_not_found" => {
            RpcError::unknown_session(session_id)
        }
        _ => failure(error),
    }
}

/// The agents a chat can start on, and the history a fork of each carries.
async fn read_agents(
    link: &Link,
) -> Result<(Vec<String>, HashMap<String, ForkHistory>), LinkError> {
    let empty = json!({});
    let (registered, installed) = tokio::try_join!(
        link.request("agentSession.agents", &empty),
        link.request("preflight.installedAgents", &empty),
    )?;
    Ok((
        crate::list::offered(&registered, &installed),
        fork::histories(&registered),
    ))
}

async fn subscribe_status(link: &Link) -> Result<mpsc::UnboundedReceiver<Value>, LinkError> {
    link.connection()
        .await?
        .subscribe("agentSession.subscribeStatus", &Value::Null)
        .map_err(LinkError::Refused)
}

/// The stream of tabs, once its census is in `sessions`, or no census from a host that has none
/// to give.
async fn first_tabs(
    link: &Link,
    sessions: &mut Sessions,
) -> Option<mpsc::UnboundedReceiver<Value>> {
    let mut stream = tabs::subscribe(link)
        .await
        .inspect_err(|error| tracing::debug!(%error, "following Orca's tabs"))
        .ok()?;
    match tokio::time::timeout(TABS_WAIT, stream.recv()).await {
        Ok(Some(frame)) if frame["ok"] == true => sessions.take_tabs(&frame["result"]),
        Ok(_) => return None,
        Err(_) => tracing::warn!("Orca did not list its tabs within {TABS_WAIT:?}"),
    }
    Some(stream)
}

async fn forget_left(hub: std::sync::Weak<Hub>, mut events: broadcast::Receiver<Emitted>) {
    loop {
        let heard = events.recv().await;
        let Some(hub) = hub.upgrade() else {
            return;
        };
        let left = match heard {
            Ok((Event::SessionDeleted(deleted), _)) => vec![deleted.session_id],
            Ok(_) => continue,
            Err(broadcast::error::RecvError::Lagged(_)) => hub.followed_ids(),
            Err(broadcast::error::RecvError::Closed) => return,
        };
        hub.forget(left).await;
    }
}

async fn follow_rows(
    link: Arc<Link>,
    sessions: std::sync::Weak<ListFeed<Sessions>>,
    mut stream: mpsc::UnboundedReceiver<Value>,
    touched: mpsc::UnboundedSender<String>,
    relist: Arc<Notify>,
) {
    let mut wait = Duration::from_millis(50);
    loop {
        while let Some(frame) = stream.recv().await {
            let Some(sessions) = sessions.upgrade() else {
                return;
            };
            if frame["ok"] != true {
                let refused = list_refusal(&frame);
                tracing::warn!("Orca ended the session list: {refused}");
                break;
            }
            wait = Duration::from_millis(50);
            let listed = if sessions.lock().brings_unplaced(&frame["result"]) {
                read_workspaces(&link).await
            } else {
                None
            };
            if let Some(id) = status_row_id(&frame["result"]) {
                let _ = touched.send(id);
            }
            publish(&sessions, |rows| {
                if let Some(listed) = &listed {
                    rows.place(listed);
                }
                rows.apply(&frame["result"]);
            });
        }
        loop {
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                () = relist.notified() => {}
            }
            wait = (wait * 2).min(RELIST_CEILING);
            if sessions.strong_count() == 0 {
                return;
            }
            let resumed = match subscribe_status(&link).await {
                Ok(mut resumed) => bounded("the session list", until_rows(&mut resumed))
                    .await
                    .map(|rows| rows.map(|rows| (rows, resumed))),
                Err(error) => {
                    tracing::debug!(%error, "following Orca's session list again");
                    continue;
                }
            };
            match resumed {
                Ok(Ok((None, _))) => tracing::debug!("no chat has started on the Orca host"),
                Ok(Ok((Some(rows), resumed))) => {
                    let Some(sessions) = sessions.upgrade() else {
                        return;
                    };
                    for id in rows.ids() {
                        let _ = touched.send(id);
                    }
                    let listed = read_workspaces(&link).await;
                    publish(&sessions, |held| {
                        if let Some(listed) = &listed {
                            held.place(listed);
                        }
                        held.replace(rows);
                    });
                    stream = resumed;
                    break;
                }
                Ok(Err(error)) | Err(error) => {
                    tracing::debug!(%error, "following Orca's session list again");
                }
            }
        }
    }
}

/// Orca's rows name a workspace by id and carry no directory, which `worktree.ps` gives. It caps
/// its rows and says so with `truncated`, so the whole listing is asked for again by `totalCount`.
pub(crate) async fn read_workspaces(link: &Link) -> Option<Value> {
    let mut listed = ps(link, &json!({})).await?;
    if listed["truncated"] == true
        && let Some(total) = listed["totalCount"].as_u64()
    {
        listed = ps(link, &json!({"limit": total})).await.unwrap_or(listed);
    }
    Some(listed)
}

async fn ps(link: &Link, params: &Value) -> Option<Value> {
    link.request("worktree.ps", params)
        .await
        .inspect_err(|error| tracing::debug!(%error, "reading Orca's workspaces"))
        .ok()
}

fn status_row_id(event: &Value) -> Option<String> {
    (event["type"] == "status")
        .then(|| {
            event["session"]["sessionId"]
                .as_str()
                .map(ToString::to_string)
        })
        .flatten()
}

/// Orca publishes a status row when a chat's option is picked in its own window and streams no
/// event naming the option, so a row for a followed chat is the cue to read its options again.
async fn reread_touched_options(
    hub: std::sync::Weak<Hub>,
    mut touches: mpsc::UnboundedReceiver<String>,
) {
    while let Some(first) = touches.recv().await {
        let mut ids = HashSet::from([first]);
        while let Ok(id) = touches.try_recv() {
            ids.insert(id);
        }
        let Some(hub) = hub.upgrade() else {
            return;
        };
        for id in ids {
            if let Some(live) = hub.followed_live(&id) {
                hub.refresh_options(&live).await;
            }
        }
    }
}

fn list_refusal(frame: &Value) -> RequestError {
    RequestError::from_reply("agentSession.subscribeStatus", frame)
}

/// The host's rows, or `None` from a host that has no chat to list yet.
async fn until_rows(
    stream: &mut mpsc::UnboundedReceiver<Value>,
) -> Result<Option<Sessions>, ConnectError> {
    let mut sessions = Sessions::default();
    loop {
        let frame = stream
            .recv()
            .await
            .ok_or_else(|| ConnectError::Protocol("the session list closed at once".into()))?;
        if frame["ok"] != true {
            let refused = list_refusal(&frame);
            if refused.code == NO_CHAT_HOST || refused.message == NO_CHAT_HOST {
                return Ok(None);
            }
            return Err(ConnectError::Protocol(refused.to_string()));
        }
        sessions.apply(&frame["result"]);
        if is_rows_snapshot(&frame["result"]) {
            return Ok(Some(sessions));
        }
    }
}
