//! One followed session: its journal folded into a transcript, kept current by
//! `agentSession.subscribe` and resumed from its cursor across a dropped socket.
//! The Orca backend page § Transcript

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use futures::StreamExt as _;
use serde_json::{Value, json};
use tokio::sync::{broadcast, mpsc, watch};
use uniji_protocol::elicitation::CreateElicitationResponse;
use uniji_protocol::entry::{EntryBody, EntryId, v2};
use uniji_protocol::event::Event;
use uniji_protocol::file_link::{message_links, set_message_links};
use uniji_protocol::prompt::{
    PromptSuggestion, SessionPromptSuggestionsUpdateNotification, StateUpdateNotification,
    TurnState,
};
use uniji_protocol::session::SessionUsageChangedNotification;
use uniji_server::asks::{AskScope, Request as _};
use uniji_server::backend::Emitted;
use uniji_server::file_links::{KeptLinks, Named};
use uniji_server::list_feed::ListFeed;
use uniji_server::questions::Pending;
use uniji_server::sink::{SessionChange, TranscriptSink as _};
use uniji_server::suggestions;
use uniji_server::sync::locked;
use uniji_server::transcript::{Sink, Transcript, end_turn, transcript_replaced};
use uniji_server::{elicitation, permission, question_id};

use crate::asks::{self, Asked, Questioning, Resolution, Waiting, Waits};
use crate::calls::{self, Calls};
use crate::commands;
use crate::context;
use crate::files::Linking;
use crate::journal::{self, Mapped};
use crate::link::Link;
use crate::list::{Sessions, publish, publish_in};
use crate::media::Media;

/// How many `agentSession.history` pages an open or a reset reads past the one it was sent.
const OLDER_PAGES: usize = 25;
/// `AGENT_SESSION_HISTORY_MAX_LIMIT`.
pub(crate) const HISTORY_LIMIT: u64 = 200;
const RESUBSCRIBE_CEILING: Duration = Duration::from_secs(5);
/// How many shortened items are read whole at once.
const DETAIL_READS: usize = 8;

/// What the fold remembers of the journal beside the transcript.
#[derive(Debug, Default)]
pub(crate) struct Fold {
    /// The entries each item holds, a shell call's terminal before the call.
    entries: HashMap<String, Vec<EntryId>>,
    /// Where each root message sits, by its item.
    said: HashMap<String, Said>,
    /// The prompt that opened each turn, by the turn's item.
    openers: HashMap<String, String>,
    /// The sequence of the row a fork shows after what it inherited, which no rewind goes behind.
    inherited: u64,
    /// The chat this one was forked from.
    original: Option<String>,
    pub(crate) calls: Calls,
    ended: HashSet<String>,
    /// The running turn's Orca `turnId`, which a cancel names.
    pub(crate) running_turn: Option<String>,
    /// A turn whose record ended, by its `itemId` and stop reason, closed once the output
    /// written after its record is folded.
    pending_end: Option<(String, String)>,
    pub(crate) waits: Arc<Waits>,
    raised: HashSet<String>,
    /// Each sub-agent's label by its `agentId`, as the root's rows name them.
    subagents: HashMap<String, String>,
    /// Whether the last state sent was `requires_action`.
    blocked: bool,
    media: Media,
    /// `None` in a fold that links nothing.
    linking: Option<Linking>,
    /// Carried across a rebuild, since the journal has none.
    links: KeptLinks,
    /// The notice each item last gave. A reset rebuilds it from the page, without saying any.
    noticed: HashMap<String, String>,
    pub(crate) context: context::Facts,
    /// The agent's predicted next prompt, none while a turn runs.
    pub(crate) suggestions: Vec<PromptSuggestion>,
}

#[derive(Debug)]
struct Said {
    sequence: u64,
    turn: Option<String>,
    /// Orca sent it or cannot place it, so no rewind goes before it.
    fixed: bool,
}

/// What a followed session's fold reaches beyond its journal.
#[derive(Debug)]
pub(crate) struct Around {
    pub(crate) media: Media,
    pub(crate) linking: Linking,
}

/// A rebuilt journal can have lost its oldest turns, so an entry is known by its item.
impl Named for Fold {
    fn name_of(&self, entry: EntryId) -> Option<String> {
        self.entries
            .iter()
            .find(|(_, ids)| ids.contains(&entry))
            .map(|(item_id, _)| item_id.clone())
    }
}

impl Fold {
    pub(crate) fn holds(&self, item_id: &str) -> bool {
        self.entries.contains_key(item_id)
    }

    /// The turn Orca counts the message `item_id` in, by its item.
    pub(crate) fn turn_of(&self, item_id: &str) -> Option<&str> {
        self.said.get(item_id)?.turn.as_deref()
    }

    /// Whether the user message `item_id` joined a turn another prompt opened.
    pub(crate) fn is_steered(&self, item_id: &str) -> bool {
        self.turn_of(item_id).is_some_and(|turn| {
            self.openers
                .get(turn)
                .is_none_or(|opener| opener != item_id)
        })
    }

    /// Whether Orca can rewind before the user message `item_id`.
    /// `agent-session-rewind-targets.ts`
    pub(crate) fn is_rewind_target(&self, item_id: &str) -> bool {
        let said = self.said.get(item_id);
        said.is_some_and(|said| !said.fixed && said.sequence > self.inherited)
            && self.said_since_clear(item_id)
            && !self.is_steered(item_id)
    }

    /// Takes what a root row says beside its entry: where it sits, and the context it states.
    fn place(&mut self, item: &Value) {
        self.subagents.extend(journal::subagents(item));
        let (sequence, _) = journal::position(item);
        let body = &item["body"];
        if !body["contextClear"].is_null() {
            self.context.clear(sequence);
        }
        if body["presentation"] == "forked-from" {
            self.inherited = self.inherited.max(sequence);
            self.original = forked_from(item);
        }
        let Some(item_id) = item["itemId"].as_str() else {
            return;
        };
        let usage = &body["contextUsage"];
        self.context.merge_row(item_id, sequence, usage);
        if let Some(opener) = body["userItemId"].as_str() {
            let openers = &mut self.openers;
            openers.insert(item_id.to_string(), opener.to_string());
        }
        if body["kind"] == "message" {
            let turn = item["turnScope"]["turnItemId"].as_str();
            let turn = turn.map(ToString::to_string);
            let fixed =
                body["origin"] == "automation-run" || item["turnScope"]["kind"] == "unknown";
            let said = Said {
                sequence,
                turn,
                fixed,
            };
            self.said.insert(item_id.to_string(), said);
        }
    }

    fn is_inherited(&self, item_id: &str) -> bool {
        let said = self.said.get(item_id);
        said.is_some_and(|said| said.sequence <= self.inherited)
    }

    /// The chat the message `item_id` was inherited from.
    pub(crate) fn inherited_from(&self, item_id: &str) -> Option<&str> {
        let original = self.original.as_deref()?;
        self.is_inherited(item_id).then_some(original)
    }

    pub(crate) fn has_ended(&self, turn: &str) -> bool {
        self.ended.contains(turn)
    }

    /// Whether the message `item_id` came after the newest context clear, which Orca forks
    /// nothing from before.
    pub(crate) fn said_since_clear(&self, item_id: &str) -> bool {
        let said = self.said.get(item_id);
        said.is_some_and(|said| self.context.is_since_clear(said.sequence))
    }
}

/// The chat the row `item` says its own was forked from.
fn forked_from(item: &Value) -> Option<String> {
    let body = &item["body"];
    let original = body["forkedFrom"]["sessionId"].as_str()?;
    (body["presentation"] == "forked-from").then(|| original.to_string())
}

/// Whose the row `item_id` is among the newest rows of a chat's journal, `items`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Provenance {
    Unseen,
    Own,
    Inherited(String),
}

pub(crate) fn provenance(items: &[Value], item_id: &str) -> Provenance {
    let Some(at) = items.iter().position(|item| item["itemId"] == item_id) else {
        return Provenance::Unseen;
    };
    let original = items[at..].iter().find_map(forked_from);
    original.map_or(Provenance::Own, Provenance::Inherited)
}

/// The queued cards as Orca last published them, and the messages it handed them to the agent as.
#[derive(Debug, Default)]
pub(crate) struct Queue {
    /// The cards a queue pause holds back.
    pub(crate) held: HashSet<String>,
    /// The `clientMessageId` of each handed-over card's submission, which is never the card's id.
    pub(crate) handed: HashMap<String, String>,
}

/// Where the journal stands: what a resubscribe resumes from, and what a write fences on.
#[derive(Debug, Default, Clone)]
pub(crate) struct Position {
    pub(crate) cursor: Option<Value>,
    pub(crate) fence: Option<u64>,
}

#[derive(Debug)]
pub(crate) struct Live {
    pub(crate) id: String,
    pub(crate) transcript: tokio::sync::Mutex<Transcript<Fold>>,
    pub(crate) waits: Arc<Waits>,
    pub(crate) queue: watch::Sender<Queue>,
    position: Mutex<Position>,
    /// The last `agentSession.options` answer. Held across a read and its publish, so a slower
    /// answer cannot overwrite a newer one.
    pub(crate) options_answer: tokio::sync::Mutex<Value>,
    follower: Mutex<Option<tokio::task::JoinHandle<()>>>,
    sessions: Arc<ListFeed<Sessions>>,
}

impl Drop for Live {
    fn drop(&mut self) {
        if let Some(follower) = self.follower.get_mut().ok().and_then(Option::take) {
            follower.abort();
        }
    }
}

impl Live {
    /// What waits on a person, as a snapshot lists it.
    pub(crate) fn pending(&self) -> Pending {
        Pending {
            permissions: self.waits.approvals.pending(&self.id),
            elicitations: self.waits.questions.pending(&self.id),
        }
    }

    pub(crate) fn position(&self) -> MutexGuard<'_, Position> {
        locked(&self.position)
    }

    /// Says on the chat's row whether its background work holds an ask.
    fn stand(&self) {
        let mut rows = self.sessions.lock();
        let behind = self.waits.behind();
        if rows.asked_behind(&self.id) != behind {
            publish_in(&mut rows, |rows| rows.set_asked_behind(&self.id, behind));
        }
    }

    /// Puts on a fork's row the last message its transcript inherited. A page that does not reach
    /// back to it leaves what an earlier one said.
    async fn mark_fork_point(&self) {
        if self.sessions.lock().fork_point(&self.id).is_some() {
            return;
        }
        let Some(point) = fork_point(&*self.transcript.lock().await) else {
            return;
        };
        let mut rows = self.sessions.lock();
        if rows.fork_point(&self.id).is_none() {
            publish_in(&mut rows, |rows| rows.set_fork_point(&self.id, point));
        }
    }

    fn sink<'a>(&'a self, events: &'a broadcast::Sender<Emitted>) -> Sink<'a, Fold> {
        Sink::now(&self.id, &self.transcript, events)
    }

    /// Takes what a frame says of the queue, waking the prompts that wait on a card.
    fn queued(&self, event: &Value) {
        let page = &event["page"];
        let cards = event
            .get("queuedMessages")
            .or_else(|| page.get("queuedMessages"));
        let handed: Vec<(String, String)> = event["batch"]["submissions"]
            .as_array()
            .or_else(|| page["submissions"].as_array())
            .into_iter()
            .flatten()
            .filter_map(|submission| {
                let card = submission["queuedMessageId"].as_str()?;
                let message = submission["clientMessageId"].as_str()?;
                Some((card.to_string(), message.to_string()))
            })
            .collect();
        if cards.is_none() && handed.is_empty() {
            return;
        }
        self.queue.send_modify(|queue| {
            queue.handed.extend(handed);
            if let Some(cards) = cards {
                queue.held = cards
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|card| card["queuePaused"] == true)
                    .filter_map(|card| card["messageId"].as_str().map(ToString::to_string))
                    .collect();
            }
        });
    }

    fn moved(&self, event: &Value, cursor: Option<&Value>) {
        let mut position = self.position();
        if let Some(cursor) = cursor.filter(|cursor| cursor.is_object()) {
            position.cursor = Some(cursor.clone());
        }
        if let Some(fence) = event["fence"].as_u64() {
            position.fence = Some(fence);
        }
    }
}

/// Subscribes to `session_id` and folds the page it is first sent, its older pages included.
///
/// # Errors
///
/// A message naming why the journal could not be read.
pub(crate) async fn open(
    link: &Arc<Link>,
    events: &broadcast::Sender<Emitted>,
    session_id: &str,
    around: Around,
) -> Result<Arc<Live>, String> {
    let sessions = Arc::clone(&around.linking.sessions);
    let mut transcript = Transcript::<Fold>::default();
    transcript.own.media = around.media;
    transcript.own.linking = Some(around.linking);
    let live = Arc::new(Live {
        id: session_id.to_string(),
        waits: Arc::clone(&transcript.own.waits),
        transcript: tokio::sync::Mutex::new(transcript),
        queue: watch::Sender::default(),
        position: Mutex::new(Position::default()),
        options_answer: tokio::sync::Mutex::new(Value::Null),
        follower: Mutex::new(None),
        sessions,
    });
    let mut stream = subscribe(link, session_id, None).await?;
    let first = tokio::time::timeout(crate::client::HANDSHAKE_TIMEOUT, stream.recv())
        .await
        .map_err(|_| "Orca sent no snapshot of the session".to_string())?
        .ok_or_else(|| "Orca ended the session's journal at once".to_string())?;
    if first["ok"] != true {
        return Err(
            crate::client::RequestError::from_reply("agentSession.subscribe", &first).to_string(),
        );
    }
    replace(link, &live, &first["result"]).await;
    beside(link, events, &live, &first["result"], &[]).await;
    let follower = tokio::spawn(follow(
        Arc::clone(link),
        events.clone(),
        Arc::downgrade(&live),
        stream,
    ));
    *locked(&live.follower) = Some(follower);
    Ok(live)
}

async fn subscribe(
    link: &Link,
    session_id: &str,
    cursor: Option<Value>,
) -> Result<mpsc::UnboundedReceiver<Value>, String> {
    let connection = link.connection().await.map_err(|error| error.to_string())?;
    let mut params = json!({"sessionId": session_id, "capabilities": {"promptSuggestions": 1}});
    if let Some(cursor) = cursor {
        params["cursor"] = cursor;
    }
    connection
        .subscribe("agentSession.subscribe", &params)
        .map_err(|error| error.to_string())
}

/// The page's items and the older pages `agentSession.history` serves behind it, bounded, until
/// `enough` holds of them.
pub(crate) async fn with_older(
    link: &Link,
    session_id: &str,
    page: &Value,
    enough: impl Fn(&[Value]) -> bool,
) -> Vec<Value> {
    let mut items: Vec<Value> = page["items"].as_array().cloned().unwrap_or_default();
    let mut oldest = page["window"]["oldest"].clone();
    let mut older = page["hasOlder"] == true;
    for _ in 0..OLDER_PAGES {
        if !older || !oldest.is_object() || enough(&items) {
            break;
        }
        let params = json!({"sessionId": session_id, "direction": "before",
            "cursor": oldest, "limit": HISTORY_LIMIT});
        let read = match link.request("agentSession.history", &params).await {
            Ok(read) if read["ok"] == true => read,
            Ok(refused) => {
                tracing::warn!(session_id, reset = %refused["reset"], "Orca would not page further back");
                break;
            }
            Err(error) => {
                tracing::warn!(session_id, %error, "could not read an earlier page from Orca");
                break;
            }
        };
        let earlier = &read["page"];
        let mut page_items = earlier["items"].as_array().cloned().unwrap_or_default();
        if page_items.is_empty() {
            break;
        }
        page_items.append(&mut items);
        items = page_items;
        oldest = earlier["window"]["oldest"].clone();
        older = earlier["hasOlder"] == true;
    }
    items
}

/// `items`, each settled one sent `shortened` read whole by `agentSession.item`. One Orca does
/// not answer for keeps the head it was sent with.
async fn whole(link: &Link, session_id: &str, items: Vec<Value>) -> Vec<Value> {
    futures::stream::iter(items)
        .map(|item| async move {
            let cut = item["shortened"] == true
                && item["body"]["state"] != "running"
                && item["body"]["resolution"]["state"] != "pending"
                && (journal::is_root(&item) || journal::is_ask(&item));
            if !cut {
                return item;
            }
            let params = json!({"sessionId": session_id, "itemId": item["itemId"]});
            match link.request("agentSession.item", &params).await {
                Ok(mut read) if read["item"].is_object() => read["item"].take(),
                Ok(_) => item,
                Err(error) => {
                    tracing::warn!(session_id, %error, "could not read an item whole from Orca");
                    item
                }
            }
        })
        .buffered(DETAIL_READS)
        .collect()
        .await
}

/// Replaces the transcript with a `snapshot` or `reset`'s page, read back to the start.
async fn replace(link: &Link, live: &Live, event: &Value) {
    let page = &event["page"];
    let items = with_older(link, &live.id, page, |_| false).await;
    let items = whole(link, &live.id, items).await;
    let prompted = {
        let mut transcript = live.transcript.lock().await;
        let prompted = newest_prompt(&transcript);
        transcript.forget_history();
        live.waits.forget_waiting();
        transcript.own = Fold {
            waits: Arc::clone(&live.waits),
            media: transcript.own.media.clone(),
            linking: transcript.own.linking.clone(),
            links: transcript.own.links.clone(),
            suggestions: std::mem::take(&mut transcript.own.suggestions),
            ..Fold::default()
        };
        transcript.running = false;
        prompted
    };
    let quiet = broadcast::channel(1).0;
    let sink = live.sink(&quiet);
    fold(&sink, &items, false).await;
    let links = {
        let mut transcript = live.transcript.lock().await;
        let cut = prompted.is_some_and(|prompt| !transcript.own.holds(&prompt));
        if transcript.running || cut {
            transcript.own.suggestions.clear();
        }
        if cut {
            transcript.own.context.cut(&[]);
        }
        transcript.own.links.clone()
    };
    links.restore(&sink).await;
    live.moved(event, page_cursor(page));
    live.queued(event);
}

/// Where a page leaves the journal: its live cursor, or its newest row when it names none.
fn page_cursor(page: &Value) -> Option<&Value> {
    page.get("liveCursor")
        .filter(|cursor| cursor.is_object())
        .or_else(|| page["window"].get("newest"))
}

/// The item of the last user message, which a rewind behind it takes away.
fn newest_prompt(transcript: &Transcript<Fold>) -> Option<String> {
    let mut entries = transcript.entries().iter().rev();
    entries.find_map(|entry| match &entry.body {
        EntryBody::UserMessage(message) => Some(message.message_id.0.to_string()),
        _ => None,
    })
}

/// The last message a fork's transcript inherited.
fn fork_point(transcript: &Transcript<Fold>) -> Option<String> {
    if transcript.own.inherited == 0 {
        return None;
    }
    let mut entries = transcript.entries().iter().rev();
    entries.find_map(|entry| {
        let id = match &entry.body {
            EntryBody::AgentMessage(message) => &message.message_id,
            body => body.prompt_message_id()?,
        };
        transcript.own.is_inherited(&id.0).then(|| id.to_string())
    })
}

async fn follow(
    link: Arc<Link>,
    events: broadcast::Sender<Emitted>,
    live: std::sync::Weak<Live>,
    mut stream: mpsc::UnboundedReceiver<Value>,
) {
    let mut wait = Duration::from_millis(50);
    loop {
        while let Some(frame) = stream.recv().await {
            let Some(live) = live.upgrade() else {
                return;
            };
            if frame["ok"] != true {
                let refused =
                    crate::client::RequestError::from_reply("agentSession.subscribe", &frame);
                tracing::warn!(session_id = %live.id, %refused, "Orca ended the session's journal");
                break;
            }
            wait = Duration::from_millis(50);
            take(&link, &events, &live, &frame["result"]).await;
        }
        loop {
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(RESUBSCRIBE_CEILING);
            let Some(live) = live.upgrade() else {
                return;
            };
            let cursor = live.position().cursor.clone();
            match subscribe(&link, &live.id, cursor).await {
                Ok(resumed) => {
                    stream = resumed;
                    break;
                }
                Err(error) => {
                    tracing::debug!(session_id = %live.id, %error, "resubscribing to an Orca session");
                }
            }
        }
    }
}

async fn take(link: &Link, events: &broadcast::Sender<Emitted>, live: &Live, event: &Value) {
    let suggested = live.transcript.lock().await.own.suggestions.clone();
    match event["type"].as_str() {
        Some("batch") => {
            let batch = &event["batch"];
            let removed: Vec<&str> = batch["removedItemIds"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            let items = batch["items"].as_array().cloned().unwrap_or_default();
            forget_cut(live, &removed, &items).await;
            let cut = remove(&live.sink(events), &removed).await;
            let items = whole(link, &live.id, items).await;
            fold(&live.sink(events), &items, true).await;
            live.moved(event, batch.get("cursor"));
            live.queued(event);
            if cut {
                announce_replaced(events, &live.id);
            }
        }
        Some("snapshot") => {
            let page = &event["page"];
            let items = page["items"].as_array().cloned().unwrap_or_default();
            let items = whole(link, &live.id, items).await;
            fold(&live.sink(events), &items, true).await;
            live.moved(event, page_cursor(page));
            live.queued(event);
        }
        Some("reset") => {
            tracing::info!(session_id = %live.id, reason = %event["reset"], "Orca reset the session's journal");
            replace(link, live, event).await;
            announce_replaced(events, &live.id);
        }
        _ => {}
    }
    beside(link, events, live, event, &suggested).await;
}

/// Takes what a frame says beside the journal. `suggested` is what clients were last told.
async fn beside(
    link: &Link,
    events: &broadcast::Sender<Emitted>,
    live: &Live,
    event: &Value,
    suggested: &[PromptSuggestion],
) {
    live.stand();
    live.mark_fork_point().await;
    offer(link, events, live, event).await;
    let suggestions = {
        let mut transcript = live.transcript.lock().await;
        if let Some(usage) = event.get("contextUsage") {
            transcript.own.context.set_live(usage);
        }
        if let Some(predicted) = event.get("promptSuggestion") {
            let last = suggestions::last_prompt(transcript.entries());
            let text = predicted["text"].as_str();
            transcript.own.suggestions = suggestions::fresh(text, last.as_deref());
        }
        transcript.own.suggestions.clone()
    };
    measure(events, live).await;
    if suggestions != suggested {
        let _ = events.send((
            Event::SessionPromptSuggestionsUpdate(SessionPromptSuggestionsUpdateNotification {
                session_id: live.id.clone(),
                suggestions,
            }),
            None,
        ));
    }
}

/// Publishes the context window's reading when it moved, or its loss to a rewind.
pub(crate) async fn measure(events: &broadcast::Sender<Emitted>, live: &Live) {
    let (reading, cut) = {
        let mut transcript = live.transcript.lock().await;
        let context = &mut transcript.own.context;
        (context.reading(), context.take_cut())
    };
    let Some((used, size, at)) = reading else {
        if cut {
            publish(&live.sessions, |rows| rows.forget_usage(&live.id));
        }
        return;
    };
    let mut rows = live.sessions.lock();
    let held = rows.usage(&live.id);
    let Some(usage) = uniji_server::usage::changed(held.as_ref(), used, size, None, at) else {
        return;
    };
    let changed = SessionUsageChangedNotification {
        session_id: live.id.clone(),
        usage: usage.clone(),
    };
    let _ = events.send((Event::SessionUsageChanged(changed), None));
    publish_in(&mut rows, |rows| rows.measure(&live.id, usage));
}

/// Publishes the commands a frame carries, or that it says to read again, when they changed.
async fn offer(link: &Link, events: &broadcast::Sender<Emitted>, live: &Live, event: &Value) {
    let listed = if let Some(listed) = event.get("commands") {
        listed.clone()
    } else if event["commandsChanged"] == true {
        let params = json!({"sessionId": live.id});
        match link.request("agentSession.commands", &params).await {
            Ok(mut read) => match read.get_mut("commands") {
                Some(listed) => listed.take(),
                None => return,
            },
            Err(error) => {
                tracing::warn!(session_id = %live.id, %error, "could not read the commands from Orca");
                return;
            }
        }
    } else {
        return;
    };
    let agent = live.sessions.lock().agent(&live.id);
    let commands = commands::read(&listed, &agent);
    if live.transcript.lock().await.commands != commands {
        let update = v2::AvailableCommandsUpdate::new(commands);
        let sink = live.sink(events);
        sink.change_session(SessionChange::Commands(update)).await;
    }
}

pub(crate) fn announce_replaced(events: &broadcast::Sender<Emitted>, session_id: &str) {
    let _ = events.send((transcript_replaced(session_id), None));
}

/// Drops the suggestion and the context facts of a turn a rewind cut. A prompt removed for its own
/// echo comes back in the same batch, and cut nothing.
async fn forget_cut(live: &Live, removed: &[&str], items: &[Value]) {
    let echoed = items
        .iter()
        .any(|item| journal::is_root(item) && item["body"]["role"] == "user");
    let mut transcript = live.transcript.lock().await;
    let cut = newest_prompt(&transcript).is_some_and(|prompt| removed.contains(&prompt.as_str()));
    if cut && !echoed {
        transcript.own.suggestions.clear();
        transcript.own.context.cut(removed);
    }
}

/// Drops what the journal removed, answering whether an entry went. The protocol removes no single
/// entry, so a client is then to be told to read the transcript again.
async fn remove(sink: &Sink<'_, Fold>, item_ids: &[&str]) -> bool {
    let mut gone = false;
    for &item_id in item_ids {
        let (waits, entry_ids) = {
            let mut transcript = sink.transcript.lock().await;
            let fold = &mut transcript.own;
            fold.raised.remove(item_id);
            fold.ended.remove(item_id);
            fold.noticed.remove(item_id);
            fold.said.remove(item_id);
            fold.openers.remove(item_id);
            (Arc::clone(&fold.waits), fold.entries.remove(item_id))
        };
        settle(sink, &waits, item_id, None).await;
        for entry_id in entry_ids.into_iter().flatten() {
            gone |= sink.transcript.lock().await.remove(entry_id);
        }
        gone |= calls::forget(sink, item_id).await;
    }
    if gone {
        restate(sink).await;
    }
    gone
}

/// Folds items, oldest first, recording a new item and replacing a revised one in place.
pub(crate) async fn fold(sink: &Sink<'_, Fold>, items: &[Value], live: bool) {
    let mut items: Vec<&Value> = items
        .iter()
        .filter(|item| journal::is_root(item) || journal::is_ask(item))
        .collect();
    items.sort_by_key(|item| journal::position(item));
    {
        let mut transcript = sink.transcript.lock().await;
        for item in items.iter().filter(|item| journal::is_root(item)) {
            transcript.own.place(item);
        }
    }
    for item in items {
        let Some(item_id) = item["itemId"].as_str() else {
            continue;
        };
        if journal::is_ask(item) {
            fold_ask(sink, item, item_id).await;
            continue;
        }
        let media = sink.transcript.lock().await.own.media.clone();
        let mapped = journal::map(item, &|block| media.image(sink.session_id, block));
        match mapped {
            Mapped::Entry(body) => {
                if matches!(*body, EntryBody::UserMessage(_)) {
                    close_ended(sink, live).await;
                }
                put(sink, item_id, vec![*body]).await;
            }
            Mapped::Call(call) => calls::fold_call(sink, item_id, *call).await,
            Mapped::Diff { owner, edit } => calls::fold_diff(sink, item_id, owner, *edit).await,
            Mapped::Plan(plan) => {
                calls::fold_plan(sink, item_id, journal::position(item), plan).await;
            }
            Mapped::TurnRunning(turn_id) => {
                close_ended(sink, live).await;
                let opened = {
                    let mut transcript = sink.transcript.lock().await;
                    if transcript.own.ended.contains(item_id) {
                        continue;
                    }
                    transcript.own.running_turn = Some(turn_id);
                    if live {
                        transcript.own.suggestions.clear();
                    }
                    !std::mem::replace(&mut transcript.running, true)
                };
                if opened && live {
                    announce_state(sink, TurnState::Running);
                }
            }
            Mapped::TurnEnded(stop_reason) => {
                let first = sink
                    .transcript
                    .lock()
                    .await
                    .own
                    .ended
                    .insert(item_id.to_string());
                if first {
                    close_ended(sink, live).await;
                    sink.transcript.lock().await.own.pending_end =
                        Some((item_id.to_string(), stop_reason));
                }
            }
            Mapped::Notice(notice) => say(sink, item_id, *notice).await,
            Mapped::Skipped => {}
        }
    }
    close_ended(sink, live).await;
}

/// Says `notice` unless `item_id` last gave the same one.
async fn say(sink: &Sink<'_, Fold>, item_id: &str, notice: v2::Notice) {
    let said = {
        let mut transcript = sink.transcript.lock().await;
        let noticed = &mut transcript.own.noticed;
        noticed.insert(item_id.to_string(), notice.title.clone())
    };
    if said.as_ref() != Some(&notice.title) {
        sink.change_session(SessionChange::Notice(notice)).await;
    }
}

/// Records that Orca asked what this build cannot raise, since a notice would be missed by whoever
/// opens the chat later. A revision that can be read is still raised.
async fn tell_unreadable(sink: &Sink<'_, Fold>, item: &Value, item_id: &str) {
    if !sink.transcript.lock().await.own.holds(item_id) {
        tracing::warn!(
            session_id = sink.session_id,
            item_id,
            kind = item["body"]["kind"].as_str(),
            "Orca asked something this build cannot read"
        );
    }
    let told = EntryBody::Error(asks::unreadable(item));
    put(sink, item_id, vec![told]).await;
}

async fn fold_ask(sink: &Sink<'_, Fold>, item: &Value, item_id: &str) {
    let revision = item["revision"].as_u64().unwrap_or(1);
    let state = asks::resolution(item);
    let (waits, raised) = {
        let transcript = sink.transcript.lock().await;
        let own = &transcript.own;
        (Arc::clone(&own.waits), own.raised.contains(item_id))
    };
    if !raised {
        let body = &item["body"];
        let asked = if body["kind"] == "approval" {
            asks::approval(sink.session_id, item_id, body)
        } else {
            asks::question(sink.session_id, item_id, body)
        };
        let Some(mut asked) = asked else {
            tell_unreadable(sink, item, item_id).await;
            return;
        };
        let mut transcript = sink.transcript.lock().await;
        transcript.own.raised.insert(item_id.to_string());
        drop(transcript);
        {
            let transcript = sink.transcript.lock().await;
            let sub_agent = item["agentId"]
                .as_str()
                .and_then(|agent| transcript.own.subagents.get(agent));
            if let Some(name) = sub_agent {
                asked.asked_by(name);
            }
        }
        if state == Resolution::Pending {
            raise(sink, &waits, item_id, revision, asked).await;
        } else {
            record_settled(sink, &waits, &asked, item).await;
        }
        hold_newest(sink, item_id.to_string()).await;
    } else if state == Resolution::Pending {
        waits.revise(&question_id::of(sink.session_id, item_id), revision);
        return;
    } else {
        settle(sink, &waits, item_id, Some(item)).await;
    }
    restate(sink).await;
}

/// Records an ask first seen already settled, which waits on nobody.
async fn record_settled(sink: &Sink<'_, Fold>, waits: &Waits, asked: &Asked, item: &Value) {
    match asked {
        Asked::Approval(asked) => {
            let mut turn = uniji_server::fold::TurnState::default();
            permission::raise(sink, sink.events, asked, &mut turn, || {}).await;
            let outcome = asks::outcome(item);
            let approvals = &waits.approvals;
            approvals.resolved_unheld(asked, sink.events, &outcome);
            asked.decide(sink, &outcome).await;
        }
        Asked::Question(Questioning { asked, fields }) => {
            elicitation::raise(sink, sink.events, asked, || {}).await;
            let response = asks::response(fields, item);
            let questions = &waits.questions;
            questions.resolved_unheld(asked, sink.events, &response);
            asked.decide(sink, &response).await;
        }
    }
}

async fn raise(sink: &Sink<'_, Fold>, waits: &Waits, item_id: &str, revision: u64, asked: Asked) {
    let scope = AskScope::arriving(sink.transcript.lock().await.running);
    let item_id = item_id.to_string();
    match asked {
        Asked::Approval(asked) => {
            let held = Waiting {
                item_id,
                revision,
                asked,
            };
            let mut turn = uniji_server::fold::TurnState::default();
            let approvals = &waits.approvals;
            approvals
                .raise(sink, sink.events, &mut turn, held, scope)
                .await;
        }
        Asked::Question(asked) => {
            let held = Waiting {
                item_id,
                revision,
                asked,
            };
            waits.questions.raise(sink, sink.events, held, scope).await;
        }
    }
}

/// Records `bodies` as `item_id`'s entries, or updates in place the ones it holds.
pub(crate) async fn put(sink: &Sink<'_, Fold>, item_id: &str, bodies: Vec<EntryBody>) {
    let held = sink
        .transcript
        .lock()
        .await
        .own
        .entries
        .get(item_id)
        .cloned()
        .unwrap_or_default();
    for (at, body) in bodies.into_iter().enumerate() {
        if let Some(&entry_id) = held.get(at) {
            let body = keeping_links(sink, entry_id, body).await;
            sink.update(entry_id, body).await;
        } else {
            let entry_id = sink.record(move |_| body).await;
            let mut transcript = sink.transcript.lock().await;
            let entries = transcript.own.entries.entry(item_id.to_string());
            entries.or_default().push(entry_id);
        }
    }
}

/// `body` with the links its entry gained, which the journal's own bodies lack, while its text
/// stands.
async fn keeping_links(sink: &Sink<'_, Fold>, entry_id: EntryId, mut body: EntryBody) -> EntryBody {
    let transcript = sink.transcript.lock().await;
    let held = transcript
        .entries()
        .iter()
        .find(|entry| entry.id == entry_id);
    if let Some(held) = held {
        let links = message_links(&held.body);
        if !links.is_empty() && held.body.text() == body.text() {
            set_message_links(&mut body, &links);
        }
    }
    body
}

/// Holds the entry just recorded as `item_id`'s, for a removal to find.
async fn hold_newest(sink: &Sink<'_, Fold>, item_id: String) {
    let mut transcript = sink.transcript.lock().await;
    if let Some(entry_id) = transcript.entries().last().map(|entry| entry.id) {
        transcript
            .own
            .entries
            .entry(item_id)
            .or_default()
            .push(entry_id);
    }
}

fn announce_state(sink: &Sink<'_, Fold>, state: TurnState) {
    let _ = sink.events.send((
        Event::StateUpdate(StateUpdateNotification {
            session_id: sink.session_id.to_string(),
            state,
            stop_reason: None,
            error: None,
        }),
        None,
    ));
}

/// Sends `requires_action` once an ask blocks the running turn, and `running` once none does.
async fn restate(sink: &Sink<'_, Fold>) {
    let state = {
        let mut transcript = sink.transcript.lock().await;
        let blocked = transcript.running && transcript.own.waits.blocking();
        if blocked == transcript.own.blocked {
            return;
        }
        transcript.own.blocked = blocked;
        if blocked {
            TurnState::RequiresAction
        } else {
            TurnState::Running
        }
    };
    announce_state(sink, state);
}

/// Settles the ask `item_id` raised, if it still waits, as its `item` reads now; cancelled once
/// the journal has no such item.
async fn settle(sink: &Sink<'_, Fold>, waits: &Waits, item_id: &str, item: Option<&Value>) {
    let id = question_id::of(sink.session_id, item_id);
    let approval = waits.approvals.resolve(&id, sink.events, |_| {
        item.map_or_else(permission::cancelled, asks::outcome)
    });
    if let Some((held, outcome)) = approval {
        held.asked.decide(sink, &outcome).await;
    }
    let question = waits.questions.resolve(&id, sink.events, |held| {
        item.map_or_else(elicitation::cancelled, |item| {
            asks::response(&held.asked.fields, item)
        })
    });
    if let Some((held, response)) = question {
        held.asked.asked.decide(sink, &response).await;
    }
}

/// Settles the approval `id` with an answer this translator sent, if it still waits: the
/// journal's own revision may come later, or not at all.
pub(crate) async fn settle_approval(
    live: &Live,
    events: &broadcast::Sender<Emitted>,
    id: &str,
    outcome: v2::RequestPermissionOutcome,
) {
    if let Some((held, outcome)) = live.waits.approvals.resolve(id, events, |_| outcome) {
        let sink = live.sink(events);
        held.asked.decide(&sink, &outcome).await;
        restate(&sink).await;
        live.stand();
    }
}

/// [`settle_approval`], for the question `id`.
pub(crate) async fn settle_question(
    live: &Live,
    events: &broadcast::Sender<Emitted>,
    id: &str,
    response: CreateElicitationResponse,
) {
    if let Some((held, response)) = live.waits.questions.resolve(id, events, |_| response) {
        let sink = live.sink(events);
        held.asked.asked.decide(&sink, &response).await;
        restate(&sink).await;
        live.stand();
    }
}

async fn close_ended(sink: &Sink<'_, Fold>, live: bool) {
    let ended = {
        let mut transcript = sink.transcript.lock().await;
        let ended = transcript.own.pending_end.take();
        if ended.is_some() {
            // The turn's `idle` supersedes `requires_action`, and what it left blocks no other.
            transcript.own.blocked = false;
            transcript.own.waits.outlive_turn();
        }
        ended
    };
    if let Some((item_id, stop_reason)) = ended {
        if live {
            link_open_turn(sink).await;
        }
        // Named until here, so that a stop sent while the links are looked up reaches no later turn.
        sink.transcript.lock().await.own.running_turn = None;
        end_turn(sink, stop_reason, live).await;
        hold_newest(sink, item_id).await;
    }
}

/// Links the open turn before it ends. The protocol specification's *File links* page § When links
/// are written
async fn link_open_turn(sink: &Sink<'_, Fold>) {
    let (linking, links) = {
        let own = &sink.transcript.lock().await.own;
        (own.linking.clone(), own.links.clone())
    };
    if let Some(linking) = linking {
        links.link(sink, linking.lookup(sink.session_id)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Hub;
    use crate::testing::{FakeOrca, recording};

    #[test]
    fn a_page_with_a_null_live_cursor_is_left_at_its_newest_row() {
        let newest = json!({"epoch": "e", "sequence": 3});
        let page = json!({"liveCursor": null, "window": {"newest": newest}});

        assert_eq!(page_cursor(&page), Some(&newest));
    }

    #[tokio::test]
    async fn an_ask_first_seen_settled_never_waits() {
        let session = recording()["sessionFrames"][2]["sessions"][0]["sessionId"]
            .as_str()
            .expect("a recorded session")
            .to_string();
        let fake = FakeOrca::start().await;
        let pairing = crate::Pairing::parse(&fake.pairing_link()).expect("a pairing");
        let hub = Box::pin(Hub::connect(&pairing)).await.expect("connects");
        let live = hub.live(&session).await.expect("followed");
        let resolved = json!({"state": "resolved", "selectedOptionId": "yes",
            "answers": [{"questionId": "q1", "optionIds": ["yes"]}]});
        let settled = |id: &str, kind: &str| {
            json!({"itemId": id, "body": {"kind": kind, "title": "Bash", "question": "Go?",
                "options": [{"id": "yes", "label": "Yes", "intent": "allow_once"}],
                "resolution": resolved}})
        };
        let items = [settled("ap1", "approval"), settled("q1", "question")];

        let sink = live.sink(&hub.events);
        let folding = fold(&sink, &items, true);
        let watching = async {
            for _ in 0..50 {
                // Held across a yield, so the fold is seen between any two of its steps.
                let held = live.transcript.lock().await;
                tokio::task::yield_now().await;
                drop(held);
                assert_eq!(live.pending(), Pending::default());
            }
        };
        tokio::join!(watching, folding);

        let waits = &live.waits;
        let id = |item| question_id::of(&session, item);
        assert_eq!(
            waits.approvals.resolution(&id("ap1")),
            Some(permission::selected("yes"))
        );
        assert!(waits.questions.resolution(&id("q1")).is_some());
    }
}
