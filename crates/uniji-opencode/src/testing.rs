//! A fake `opencode serve` the tests dial: `/api/info`, `/api/location`, `/api/session` in pages
//! and created, `/api/project` and `/api/fs/list`, a session's messages, its prompt, commands and interrupt, its fork and revert, its waiting permissions and forms with their replies, and
//! `/api/event` as a stream the test feeds, beats, stalls and drops.

#![allow(
    clippy::expect_used,
    reason = "a fake the tests dial: a loopback port it cannot bind leaves nothing to serve"
)]

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use uniji_server::http;
use uniji_server::sync::locked;
use uniji_server::testing::{percent_decoded, read_body};

#[derive(Clone)]
enum Feed {
    Event(Value),
    Heartbeat,
    Stall,
    Drop,
}

struct Feeds(broadcast::Sender<Feed>);

impl Default for Feeds {
    fn default() -> Self {
        Self(broadcast::channel(256).0)
    }
}

#[derive(Default)]
struct Shared {
    token: Mutex<String>,
    version: Mutex<String>,
    hostname: Mutex<String>,
    message_page_size: AtomicUsize,
    pages: Mutex<Vec<Vec<Value>>>,
    location: Mutex<Option<String>>,
    projects: Mutex<Vec<Value>>,
    directories: Mutex<HashMap<String, Vec<Value>>>,
    files: Mutex<HashMap<String, Vec<u8>>>,
    learned: Mutex<HashMap<String, Value>>,
    creates: Mutex<Vec<Value>>,
    worktrees: Mutex<Vec<Value>>,
    worktree_refusal: Mutex<Option<String>>,
    removals: Mutex<Vec<Value>>,
    removal_refusal: Mutex<Option<String>>,
    creating_fails: Mutex<bool>,
    targets: Mutex<Vec<String>>,
    messages: Mutex<HashMap<String, Vec<Value>>>,
    prompts: Mutex<Vec<(String, Value)>>,
    commands: Mutex<Vec<Value>>,
    command_runs: Mutex<Vec<(String, Value)>>,
    commands_read: AtomicUsize,
    failing_command_reads: Mutex<usize>,
    interrupts: Mutex<Vec<String>>,
    inbox_cancels: Mutex<Vec<(String, String)>>,
    inbox_cancel_refusal: Mutex<Option<u16>>,
    updates: Mutex<Vec<(String, Value)>>,
    deletions: Mutex<Vec<String>>,
    prompt_refusal: Mutex<Option<u16>>,
    deletion_refusal: Mutex<Option<u16>>,
    views: Mutex<Vec<(String, Value)>>,
    permissions: Mutex<HashMap<String, Vec<Value>>>,
    forms: Mutex<HashMap<String, Vec<Value>>>,
    jobs: Mutex<HashMap<String, Vec<Value>>>,
    shell_output: Mutex<HashMap<String, String>>,
    shell_page: AtomicUsize,
    shell_secret: Mutex<Option<String>>,
    shell_removals: Mutex<Vec<String>>,
    failing_shell_reads: Mutex<usize>,
    failing_job_reads: Mutex<usize>,
    job_cancels: Mutex<Vec<String>>,
    failing_job_cancels: Mutex<usize>,
    failing_session_reads: Mutex<usize>,
    failing_later_message_pages: Mutex<usize>,
    permission_replies: Mutex<Vec<(String, String, Value)>>,
    reply_status: Mutex<Option<u16>>,
    form_replies: Mutex<Vec<(String, String, Value)>>,
    form_cancels: Mutex<Vec<(String, String)>>,
    models: Mutex<Vec<Value>>,
    default_model: Mutex<Value>,
    agents: Mutex<Vec<Value>>,
    removed_locations: Mutex<HashSet<String>>,
    failing_catalogue_reads: Mutex<usize>,
    chosen: Mutex<HashMap<String, Value>>,
    choices: Mutex<Vec<(String, String, Value)>>,
    forks: Mutex<Vec<(String, Value)>>,
    reverts: Mutex<Vec<(String, String, Value)>>,
    staged: Mutex<HashMap<String, String>>,
    busy: AtomicBool,
    lost: Mutex<Option<String>>,
    feed: Feeds,
    streams: AtomicUsize,
    message_reads: AtomicUsize,
    holding_forms: AtomicBool,
    parked_forms: AtomicUsize,
    parking_project: AtomicBool,
    holding_project: AtomicBool,
    parked_project: AtomicUsize,
    held_routes: Mutex<HashSet<String>>,
    parked_routes: Mutex<Vec<String>>,
}

fn take_failure(failing: &Mutex<usize>) -> bool {
    let mut left = locked(failing);
    let fails = *left > 0;
    *left = left.saturating_sub(1);
    fails
}

fn param<'a>(query: &'a str, name: &str) -> Option<&'a str> {
    query
        .split('&')
        .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
}

fn located(query: &str) -> Option<String> {
    param(query, "location%5Bdirectory%5D").map(percent_decoded)
}

/// A loopback `opencode serve` answering from what a test sets, for tests of this and other crates.
pub struct FakeOpenCode {
    shared: Arc<Shared>,
    address: SocketAddr,
    listening: tokio::task::JoinHandle<()>,
}

impl std::fmt::Debug for FakeOpenCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FakeOpenCode")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl Drop for FakeOpenCode {
    fn drop(&mut self) {
        self.listening.abort();
    }
}

impl FakeOpenCode {
    /// # Panics
    ///
    /// When no loopback port can be bound.
    pub async fn start(token: &str) -> Self {
        Self::start_on("127.0.0.1:0", token)
            .await
            .expect("a loopback port")
    }

    /// Serves on `bind`, or says why it cannot, as a host without IPv6 loopback cannot.
    ///
    /// # Errors
    ///
    /// When `bind` cannot be bound.
    pub async fn start_on(bind: &str, token: &str) -> std::io::Result<Self> {
        let listener = TcpListener::bind(bind).await?;
        let address = listener.local_addr()?;
        let shared = Arc::new(Shared {
            token: Mutex::new(token.to_string()),
            version: Mutex::new(crate::KNOWN_VERSION.to_string()),
            hostname: Mutex::new("localhost".to_string()),
            message_page_size: AtomicUsize::new(50),
            location: Mutex::new(Some("/Users/demo".to_string())),
            shell_page: AtomicUsize::new(64 * 1024),
            ..Shared::default()
        });
        let served = Arc::clone(&shared);
        let listening = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let served = Arc::clone(&served);
                tokio::spawn(async move { served.serve(&mut stream).await });
            }
        });
        Ok(Self {
            shared,
            address,
            listening,
        })
    }

    /// The address it serves on.
    pub fn url(&self) -> String {
        format!("http://{}", self.address)
    }

    /// What the server accepts from now on, as a rotated password would.
    pub fn set_token(&self, token: &str) {
        *locked(&self.shared.token) = token.to_string();
    }

    /// Answers `GET /api/info` with this release.
    pub fn set_version(&self, version: &str) {
        *locked(&self.shared.version) = version.to_string();
    }

    /// Answers `GET /api/info` with this host name.
    pub fn set_hostname(&self, hostname: &str) {
        *locked(&self.shared.hostname) = hostname.to_string();
    }

    /// The sessions the listing answers, one slice per page.
    pub fn set_pages(&self, pages: Vec<Vec<Value>>) {
        *locked(&self.shared.pages) = pages;
    }

    /// The directory `GET /api/location` names as the server's own, or none: the route then answers 404.
    pub fn set_location(&self, directory: Option<&str>) {
        *locked(&self.shared.location) = directory.map(ToString::to_string);
    }

    /// The rows `GET /api/project` answers, as `Project` rows.
    pub fn set_projects(&self, projects: Vec<Value>) {
        *locked(&self.shared.projects) = projects;
    }

    /// `project` is known once `directory` is listed, as 2.4.0 resolves a listed directory's
    /// project (measured 2026-11-24).
    pub fn learn_project(&self, directory: &str, project: Value) {
        locked(&self.shared.learned).insert(directory.to_string(), project);
    }

    /// What `GET /api/fs/list` answers for `directory`: entries as `{"path", "type"}` rows. A
    /// directory never set answers 404, as one that does not exist does.
    pub fn set_directory(&self, directory: &str, entries: Vec<Value>) {
        locked(&self.shared.directories).insert(directory.to_string(), entries);
    }

    /// A file `GET /api/fs/read/*` serves at its absolute `path`, only to a request located at a
    /// directory holding it, as `OpenCode` confines a read to its location.
    pub fn set_file(&self, path: &str, bytes: &[u8]) {
        locked(&self.shared.files).insert(path.to_string(), bytes.to_vec());
    }

    /// Each body `POST /api/session` took.
    pub fn creates(&self) -> Vec<Value> {
        locked(&self.shared.creates).clone()
    }

    /// Each body `POST /api/worktree` took.
    pub fn worktrees(&self) -> Vec<Value> {
        locked(&self.shared.worktrees).clone()
    }

    /// Makes `POST /api/worktree` answer 400 with this message, as a failed `git worktree add` does.
    pub fn refuse_worktrees(&self, message: &str) {
        *locked(&self.shared.worktree_refusal) = Some(message.to_string());
    }

    /// Each body `DELETE /api/worktree` took.
    pub fn removals(&self) -> Vec<Value> {
        locked(&self.shared.removals).clone()
    }

    /// Makes `DELETE /api/worktree` answer 400 with this message, as a tree holding changes does without `force`.
    pub fn refuse_removals(&self, message: &str) {
        *locked(&self.shared.removal_refusal) = Some(message.to_string());
    }

    /// Makes `POST /api/session` answer 500.
    pub fn fail_creates(&self) {
        *locked(&self.shared.creating_fails) = true;
    }

    /// Makes a session known, with the messages `GET /api/session/{id}/message` answers, oldest first.
    /// Pages a session's messages as 2.2.6 does: `cursor.next` on every page that holds one,
    /// and a cursor refused beside `order`.
    pub fn set_message_page_size(&self, size: usize) {
        self.shared
            .message_page_size
            .store(size.max(1), Ordering::Relaxed);
    }

    /// Replaces the messages a session holds.
    pub fn set_messages(&self, session_id: &str, messages: Vec<Value>) {
        locked(&self.shared.messages).insert(session_id.to_string(), messages);
    }

    /// Appends a message to a session's history.
    pub fn push_message(&self, session_id: &str, message: Value) {
        locked(&self.shared.messages)
            .entry(session_id.to_string())
            .or_default()
            .push(message);
    }

    /// Sends one event to every open `/api/event` stream.
    pub fn emit(&self, kind: &str, data: Value) {
        let mut event = json!({"id": "evt_1", "type": kind, "created": 0});
        event["data"] = data;
        let _ = self.shared.feed.0.send(Feed::Event(event));
    }

    /// Sends one event of the location `directory` to every open `/api/event` stream.
    pub fn emit_in(&self, directory: &str, kind: &str) {
        let event = json!({"id": "evt_1", "type": kind, "created": 0,
            "location": {"directory": directory}, "data": {}});
        let _ = self.shared.feed.0.send(Feed::Event(event));
    }

    /// Holds back the answers of `route`, a method and a path, until [`FakeOpenCode::release`].
    /// Each is the answer as of when its request arrived.
    pub fn hold(&self, route: &str) {
        locked(&self.shared.held_routes).insert(route.to_string());
    }

    /// Lets a held request of `route` answer.
    pub fn release(&self, route: &str) {
        locked(&self.shared.held_routes).remove(route);
    }

    /// How many answers of `route` have been held back so far.
    pub fn parked(&self, route: &str) -> usize {
        locked(&self.shared.parked_routes)
            .iter()
            .filter(|parked| *parked == route)
            .count()
    }

    /// Closes every open `/api/event` stream, as a lost connection would.
    pub fn drop_event_streams(&self) {
        let _ = self.shared.feed.0.send(Feed::Drop);
    }

    /// Sends every open `/api/event` stream the comment frame `OpenCode` sends every 15 seconds.
    pub fn heartbeat(&self) {
        let _ = self.shared.feed.0.send(Feed::Heartbeat);
    }

    /// Leaves every open `/api/event` stream connected and silent, as a half-open connection is:
    /// nothing more reaches it, and this side never closes it.
    pub fn stall_event_streams(&self) {
        let _ = self.shared.feed.0.send(Feed::Stall);
    }

    /// Parks each `GET /api/session/{id}/form` until [`FakeOpenCode::release_form_reads`], so a
    /// test can land an event between a hub's permission read and its form read.
    pub fn hold_form_reads(&self) {
        self.shared.holding_forms.store(true, Ordering::Release);
    }

    /// Lets the held reads of the question forms answer.
    pub fn release_form_reads(&self) {
        self.shared.holding_forms.store(false, Ordering::Release);
    }

    /// How many question-form reads are held.
    pub fn parked_form_reads(&self) -> usize {
        self.shared.parked_forms.load(Ordering::Acquire)
    }

    /// Parks the next `GET /api/project` alone until [`FakeOpenCode::release_project_read`], so a
    /// test can land an event between a listing's page reads and the rows it keeps.
    pub fn hold_next_project_read(&self) {
        self.shared.holding_project.store(true, Ordering::Release);
        self.shared.parking_project.store(true, Ordering::Release);
    }

    /// Lets the held project read answer.
    pub fn release_project_read(&self) {
        self.shared.holding_project.store(false, Ordering::Release);
    }

    /// How many project reads are held.
    pub fn parked_project_reads(&self) -> usize {
        self.shared.parked_project.load(Ordering::Acquire)
    }

    /// How many `/api/event` streams have been opened, including closed ones.
    pub fn event_streams(&self) -> usize {
        self.shared.streams.load(Ordering::Acquire)
    }

    /// How many pages of a session's messages have been read.
    pub fn message_reads(&self) -> usize {
        self.shared.message_reads.load(Ordering::Acquire)
    }

    /// Each prompt body the server admitted, with the session it named.
    pub fn prompts(&self) -> Vec<(String, Value)> {
        locked(&self.shared.prompts).clone()
    }

    /// The rows `GET /api/command` answers for every location, as `Command.Info` rows.
    pub fn set_commands(&self, commands: Vec<Value>) {
        *locked(&self.shared.commands) = commands;
    }

    /// How many times `GET /api/command` was read.
    pub fn commands_read(&self) -> usize {
        self.shared.commands_read.load(Ordering::Acquire)
    }

    /// Makes the next `count` reads of `GET /api/command` answer `500`.
    pub fn fail_command_reads(&self, count: usize) {
        *locked(&self.shared.failing_command_reads) = count;
    }

    /// Each body `POST /api/session/{id}/command` took, with the session it named.
    pub fn command_runs(&self) -> Vec<(String, Value)> {
        locked(&self.shared.command_runs).clone()
    }

    /// The session of each interrupt the server took.
    pub fn interrupts(&self) -> Vec<String> {
        locked(&self.shared.interrupts).clone()
    }

    /// Each body `PATCH /api/session/{id}` took, with the session it named.
    pub fn updates(&self) -> Vec<(String, Value)> {
        locked(&self.shared.updates).clone()
    }

    /// Each body `POST /api/session/{id}/view` took, with the session it named.
    pub fn views(&self) -> Vec<(String, Value)> {
        locked(&self.shared.views).clone()
    }

    /// Ends a turn of `session_id` at `idle` as another client's run would, with no request to this server.
    pub fn end_turn(&self, session_id: &str, idle: u64) {
        self.shared
            .edit(session_id, |row| row["time"]["idle"] = json!(idle));
    }

    /// The session and item of each `DELETE /api/session/{id}/inbox/{inboxID}` the server took.
    /// The test emits what the item settles as.
    pub fn inbox_cancels(&self) -> Vec<(String, String)> {
        locked(&self.shared.inbox_cancels).clone()
    }

    /// Makes every later inbox cancel answer `status`.
    pub fn refuse_inbox_cancels(&self, status: u16) {
        *locked(&self.shared.inbox_cancel_refusal) = Some(status);
    }

    /// Makes every later prompt answer `status`.
    pub fn refuse_prompts(&self, status: u16) {
        *locked(&self.shared.prompt_refusal) = Some(status);
    }

    /// Makes every later session delete answer `status`.
    pub fn refuse_deletions(&self, status: u16) {
        *locked(&self.shared.deletion_refusal) = Some(status);
    }

    /// The session of each `DELETE /api/session/{id}` the server took.
    pub fn deletions(&self) -> Vec<String> {
        locked(&self.shared.deletions).clone()
    }

    /// Retitles `session_id` as another client would, with no request to this server.
    pub fn retitle(&self, session_id: &str, title: &str) {
        self.shared
            .edit(session_id, |row| row["title"] = json!(title));
    }

    /// The permission requests `GET /api/session/{id}/permission` lists as waiting.
    pub fn set_permissions(&self, session_id: &str, requests: Vec<Value>) {
        locked(&self.shared.permissions).insert(session_id.to_string(), requests);
    }

    /// The forms `GET /api/session/{id}/form` lists as waiting.
    pub fn set_forms(&self, session_id: &str, forms: Vec<Value>) {
        locked(&self.shared.forms).insert(session_id.to_string(), forms);
    }

    /// The background jobs `GET /api/experimental/job` lists for the session. From 2.4.0, each
    /// whose status changed is sent as `experimental.job.updated`.
    pub fn set_jobs(&self, session_id: &str, jobs: Vec<Value>) {
        let before = locked(&self.shared.jobs)
            .insert(session_id.to_string(), jobs.clone())
            .unwrap_or_default();
        for job in jobs {
            let known = before.iter().find(|known| known["id"] == job["id"]);
            if known.is_none_or(|known| known["status"] != job["status"]) {
                self.shared.job_updated(&job);
            }
        }
    }

    /// Drops the session's jobs with no event, as a restarted server does with one it cannot
    /// resume: `completeBackground` in `packages/core/src/job.ts` of 2.6.7.
    pub fn forget_jobs(&self, session_id: &str) {
        locked(&self.shared.jobs).remove(session_id);
    }

    /// What `GET /api/shell/{id}/output` pages through for the shell.
    pub fn set_shell_output(&self, shell_id: &str, output: &str) {
        locked(&self.shared.shell_output).insert(shell_id.to_string(), output.to_string());
    }

    /// The most bytes one output page answers, below whatever `limit` asked for.
    pub fn set_shell_page(&self, bytes: usize) {
        self.shared.shell_page.store(bytes, Ordering::Release);
    }

    /// Leaves `secret` out of every output page, whose cursor still moves past it, as a redacted
    /// value shorter than its secret does.
    pub fn redact_shell_output(&self, secret: &str) {
        *locked(&self.shared.shell_secret) = Some(secret.to_string());
    }

    /// Makes the next `count` shell output reads answer `500`.
    pub fn fail_shell_reads(&self, count: usize) {
        *locked(&self.shared.failing_shell_reads) = count;
    }

    /// Makes the next `count` reads of the background jobs answer `500`.
    pub fn fail_job_reads(&self, count: usize) {
        *locked(&self.shared.failing_job_reads) = count;
    }

    /// Makes the next `count` job cancels answer `500`, leaving the job running.
    pub fn fail_job_cancels(&self, count: usize) {
        *locked(&self.shared.failing_job_cancels) = count;
    }

    /// Each job `POST /api/experimental/job/{id}/cancel` was asked to cancel.
    pub fn job_cancels(&self) -> Vec<String> {
        locked(&self.shared.job_cancels).clone()
    }

    /// Each shell `DELETE /api/shell/{id}` removed, with its query.
    pub fn shell_removals(&self) -> Vec<String> {
        locked(&self.shared.shell_removals).clone()
    }

    /// Makes the next `count` reads of a message page past a history's first answer `500`.
    pub fn fail_later_message_pages(&self, count: usize) {
        *locked(&self.shared.failing_later_message_pages) = count;
    }

    /// Makes the next `count` reads of a session's row answer `500`.
    pub fn fail_session_reads(&self, count: usize) {
        *locked(&self.shared.failing_session_reads) = count;
    }

    /// Makes every permission or form reply answer `status`, taking nothing.
    pub fn answer_replies_with(&self, status: u16) {
        *locked(&self.shared.reply_status) = Some(status);
    }

    /// Each permission reply the server took: the session, the request and the body.
    pub fn permission_replies(&self) -> Vec<(String, String, Value)> {
        locked(&self.shared.permission_replies).clone()
    }

    /// Each form reply the server took: the session, the form and the body.
    pub fn form_replies(&self) -> Vec<(String, String, Value)> {
        locked(&self.shared.form_replies).clone()
    }

    /// Each form the server was asked to cancel: the session and the form.
    pub fn form_cancels(&self) -> Vec<(String, String)> {
        locked(&self.shared.form_cancels).clone()
    }

    /// The rows `GET /api/model` answers, as `Model.Info` rows.
    pub fn set_models(&self, models: Vec<Value>) {
        *locked(&self.shared.models) = models;
    }

    /// The `Model.Ref` `GET /api/model/default` answers, or none: it then answers `null`.
    pub fn set_default_model(&self, model: Option<Value>) {
        *locked(&self.shared.default_model) = model.unwrap_or(Value::Null);
    }

    /// The rows `GET /api/agent` answers, as `Agent.Info` rows.
    pub fn set_agents(&self, agents: Vec<Value>) {
        *locked(&self.shared.agents) = agents;
    }

    /// Makes the model, default model and agent reads of `directory` answer 404, as a removed
    /// worktree does.
    pub fn remove_location(&self, directory: &str) {
        locked(&self.shared.removed_locations).insert(directory.to_string());
    }

    /// Answers location reads with `directory` again.
    pub fn restore_location(&self, directory: &str) {
        locked(&self.shared.removed_locations).remove(directory);
    }

    /// Makes the next `count` model, default model or agent reads answer `500`.
    pub fn fail_catalogue_reads(&self, count: usize) {
        *locked(&self.shared.failing_catalogue_reads) = count;
    }

    /// Makes `session_id` run on `model` and `agent`, as another client choosing them would.
    pub fn choose(&self, session_id: &str, model: Option<Value>, agent: Option<&str>) {
        let mut chosen = locked(&self.shared.chosen);
        let held = chosen
            .entry(session_id.to_string())
            .or_insert_with(|| json!({}));
        if let Some(model) = model {
            held["model"] = model;
        }
        if let Some(agent) = agent {
            held["agent"] = json!(agent);
        }
    }

    /// Each model or agent the server was told to run a session on: the session, `model` or
    /// `agent`, and the body.
    pub fn choices(&self) -> Vec<(String, String, Value)> {
        locked(&self.shared.choices).clone()
    }

    /// Each fork the server made: the source session and the body.
    pub fn forks(&self) -> Vec<(String, Value)> {
        locked(&self.shared.forks).clone()
    }

    /// Each revert call the server took: the session, `stage`, `commit` or `clear`, and the body.
    pub fn reverts(&self) -> Vec<(String, String, Value)> {
        locked(&self.shared.reverts).clone()
    }

    /// Makes every revert route answer `409`, as a session running a turn does.
    pub fn set_busy(&self, busy: bool) {
        self.shared.busy.store(busy, Ordering::Relaxed);
    }

    /// Makes `stage` or `commit` take effect and then answer `500`, as a lost response reads.
    pub fn lose_revert_answer(&self, action: Option<&str>) {
        *locked(&self.shared.lost) = action.map(ToString::to_string);
    }

    /// Each request target the server answered, in order.
    pub fn targets(&self) -> Vec<String> {
        locked(&self.shared.targets).clone()
    }
}

impl Shared {
    fn authorised(&self, head: &str) -> bool {
        let expected = format!(
            "Basic {}",
            STANDARD.encode(format!("opencode:{}", locked(&self.token)))
        );
        head.lines().skip(1).any(|line| {
            line.split_once(':').is_some_and(|(name, value)| {
                name.trim().eq_ignore_ascii_case("authorization") && value.trim() == expected
            })
        })
    }

    async fn serve(&self, stream: &mut tokio::net::TcpStream) {
        let Ok(Some(head)) = http::read_head(stream).await else {
            return;
        };
        let body = read_body(&head, stream).await;
        let body = String::from_utf8_lossy(&body).into_owned();
        let text = String::from_utf8_lossy(&head.into_read_bytes()).into_owned();
        if self.authorised(&text) && target_of(&text).0 == "/api/event" {
            self.stream_events(stream, &text).await;
            return;
        }
        if target_of(&text).0.ends_with("/form") {
            self.parked_forms.fetch_add(1, Ordering::AcqRel);
            while self.holding_forms.load(Ordering::Acquire) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            self.parked_forms.fetch_sub(1, Ordering::AcqRel);
        }
        if target_of(&text).0 == "/api/project"
            && self.parking_project.swap(false, Ordering::AcqRel)
        {
            self.parked_project.fetch_add(1, Ordering::AcqRel);
            while self.holding_project.load(Ordering::Acquire) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            self.parked_project.fetch_sub(1, Ordering::AcqRel);
        }
        let route = format!(
            "{} {}",
            text.split_whitespace().next().unwrap_or_default(),
            target_of(&text).0
        );
        let answer = self.answer(&text, &body);
        if locked(&self.held_routes).contains(&route) {
            locked(&self.parked_routes).push(route.clone());
            while locked(&self.held_routes).contains(&route) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
        let _ = stream.write_all(&answer).await;
    }

    async fn stream_events(&self, stream: &mut tokio::net::TcpStream, head: &str) {
        locked(&self.targets).push(target_of(head).0.to_string());
        let mut feed = self.feed.0.subscribe();
        self.streams.fetch_add(1, Ordering::AcqRel);
        let opening =
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
        if stream.write_all(opening.as_bytes()).await.is_err() {
            return;
        }
        let connected = json!({"id": "evt_0", "type": "server.connected", "data": {}});
        if stream
            .write_all(format!("data: {connected}\n\n").as_bytes())
            .await
            .is_err()
        {
            return;
        }
        loop {
            let frame = match feed.recv().await {
                Ok(Feed::Event(event)) => format!("data: {event}\n\n"),
                Ok(Feed::Heartbeat) => ": heartbeat\n\n".to_string(),
                Ok(Feed::Stall) => {
                    let _ = stream.read(&mut [0; 1]).await;
                    return;
                }
                Ok(Feed::Drop) | Err(_) => return,
            };
            if stream.write_all(frame.as_bytes()).await.is_err() {
                return;
            }
        }
    }

    fn answer(&self, head: &str, body: &str) -> Vec<u8> {
        let target = head
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .unwrap_or_default()
            .to_string();
        let method = head.split_whitespace().next().unwrap_or_default();
        locked(&self.targets).push(target.clone());
        if !self.authorised(head) {
            return json_response(401, "Unauthorized", &json!({"_tag": "UnauthorizedError"}));
        }
        let (path, query) = target.split_once('?').unwrap_or((target.as_str(), ""));
        if let Some(rest) = path.strip_prefix("/api/session/") {
            return self.session(method, rest, query, body);
        }
        if let Some(rest) = path.strip_prefix("/api/fs/read/") {
            return self.read(head, rest, query);
        }
        if let Some(rest) = path.strip_prefix("/api/shell/") {
            return self.shell(method, rest, query);
        }
        if method == "POST"
            && let Some(id) = path
                .strip_prefix("/api/experimental/job/")
                .and_then(|rest| rest.strip_suffix("/cancel"))
        {
            return self.cancel_job(&percent_decoded(id));
        }
        if matches!(path, "/api/model" | "/api/model/default" | "/api/agent")
            && let Some(refused) = self.refused_catalogue(query)
        {
            return refused;
        }
        match path {
            "/api/info" => json_response(
                200,
                "OK",
                &json!({
                    "version": *locked(&self.version),
                    "pid": 1,
                    "hostname": *locked(&self.hostname),
                    "urls": [],
                    "paths": {"tmp": "/tmp"},
                }),
            ),
            "/api/session" if method == "POST" && *locked(&self.creating_fails) => {
                json_response(500, "Internal Server Error", &json!({}))
            }
            "/api/session" if method == "POST" => self.create(body),
            "/api/session" => json_response(200, "OK", &self.page(query)),
            "/api/location" => self.location(),
            "/api/model" => json_response(200, "OK", &json!({"data": *locked(&self.models)})),
            "/api/model/default" => {
                json_response(200, "OK", &json!({"data": *locked(&self.default_model)}))
            }
            "/api/agent" => json_response(200, "OK", &json!({"data": *locked(&self.agents)})),
            "/api/command" => {
                self.commands_read.fetch_add(1, Ordering::AcqRel);
                if take_failure(&self.failing_command_reads) {
                    return json_response(500, "Internal Server Error", &json!({}));
                }
                json_response(
                    200,
                    "OK",
                    &json!({"location": {"directory": "/"}, "data": *locked(&self.commands)}),
                )
            }
            "/api/project" => json_response(200, "OK", &json!(*locked(&self.projects))),
            "/api/worktree" if method == "POST" => self.cut(body),
            "/api/worktree" if method == "DELETE" => {
                locked(&self.removals).push(serde_json::from_str(body).unwrap_or_default());
                match locked(&self.removal_refusal).as_deref() {
                    Some(message) => json_response(
                        400,
                        "Bad Request",
                        &json!({"_tag": "WorktreeError", "name": "WorktreeError", "data": {"message": message, "forceRequired": true}}),
                    ),
                    None => http::response(204, "No Content", "application/json", b""),
                }
            }
            "/api/fs/list" => self.list(query),
            "/api/experimental/job" => self.jobs(query),
            _ => json_response(404, "Not Found", &json!({})),
        }
    }

    fn read(&self, head: &str, relative: &str, query: &str) -> Vec<u8> {
        let directory = located(query).unwrap_or_default();
        let path = format!(
            "{}/{}",
            directory.trim_end_matches('/'),
            percent_decoded(relative)
        );
        let Some(bytes) = locked(&self.files).get(&path).cloned() else {
            return json_response(404, "Not Found", &json!({"_tag": "FileNotFoundError"}));
        };
        let range = head.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            let range = value.trim().strip_prefix("bytes=0-")?;
            name.trim()
                .eq_ignore_ascii_case("range")
                .then(|| range.parse::<usize>().ok())?
        });
        match range {
            Some(_) if bytes.is_empty() => http::response(
                416,
                "Range Not Satisfiable",
                "application/octet-stream",
                b"",
            ),
            Some(last) => {
                let end = bytes.len().min(last + 1);
                http::response(
                    206,
                    "Partial Content",
                    "application/octet-stream",
                    &bytes[..end],
                )
            }
            None => http::response(200, "OK", "application/octet-stream", &bytes),
        }
    }

    fn list(&self, query: &str) -> Vec<u8> {
        let directory = located(query).unwrap_or_default();
        if let Some(project) = locked(&self.learned).remove(&directory) {
            locked(&self.projects).push(project);
        }
        match locked(&self.directories).get(&directory) {
            Some(entries) => json_response(
                200,
                "OK",
                &json!({"location": {"directory": directory}, "data": entries}),
            ),
            None => json_response(
                404,
                "Not Found",
                &json!({"_tag": "FileNotFoundError", "path": directory, "message": "Directory not found"}),
            ),
        }
    }

    fn job_updated(&self, job: &Value) {
        if crate::client::sends_job_events(Some(&locked(&self.version))) {
            let _ = self.feed.0.send(Feed::Event(json!({
                "id": "evt_1", "type": "experimental.job.updated", "created": 0,
                "data": {"info": job},
            })));
        }
    }

    fn jobs(&self, query: &str) -> Vec<u8> {
        if take_failure(&self.failing_job_reads) {
            return json_response(500, "Internal Server Error", &json!({}));
        }
        let session = param(query, "sessionID").map(percent_decoded);
        let status = param(query, "status").map(percent_decoded);
        let jobs: Vec<Value> = locked(&self.jobs)
            .iter()
            .filter(|(id, _)| session.as_ref().is_none_or(|session| session == *id))
            .flat_map(|(_, jobs)| jobs.iter().cloned())
            .filter(|job| {
                status
                    .as_ref()
                    .is_none_or(|status| job["status"] == *status)
            })
            .collect();
        json_response(200, "OK", &json!({"data": jobs}))
    }

    /// Answers `204` for a job that already ended or was never held, as 2.6.7 does.
    fn cancel_job(&self, id: &str) -> Vec<u8> {
        if !crate::client::cancels_jobs(Some(&locked(&self.version))) {
            return json_response(404, "Not Found", &json!({}));
        }
        locked(&self.job_cancels).push(id.to_string());
        if take_failure(&self.failing_job_cancels) {
            return json_response(500, "Internal Server Error", &json!({}));
        }
        for job in locked(&self.jobs).values_mut().flatten() {
            if job["id"] == id && job["status"] == "running" {
                job["status"] = json!("cancelled");
                self.job_updated(job);
            }
        }
        no_content()
    }

    /// Pages a shell's output by byte cursor as 2.2.6 does, and removes a shell by ending its job
    /// `cancelled`.
    fn shell(&self, method: &str, rest: &str, query: &str) -> Vec<u8> {
        let (id, action) = rest.split_once('/').unwrap_or((rest, ""));
        let id = percent_decoded(id);
        if method == "DELETE" && action.is_empty() {
            locked(&self.shell_removals).push(format!("{id}?{query}"));
            for job in locked(&self.jobs).values_mut().flatten() {
                if job["shellID"] == id.as_str() {
                    job["status"] = json!("cancelled");
                    self.job_updated(job);
                }
            }
            return no_content();
        }
        if take_failure(&self.failing_shell_reads) {
            return json_response(500, "Internal Server Error", &json!({}));
        }
        let Some(output) = locked(&self.shell_output).get(&id).cloned() else {
            return json_response(404, "Not Found", &json!({"_tag": "ShellNotFoundError"}));
        };
        let number = |name: &str| param(query, name)?.parse::<usize>().ok();
        let size = output.len();
        let start = number("cursor").unwrap_or(0).min(size);
        let limit = number("limit")
            .unwrap_or(64 * 1024)
            .min(self.shell_page.load(Ordering::Acquire));
        let end = (start + limit).min(size);
        let page = match locked(&self.shell_secret).as_deref() {
            Some(secret) => output[start..end].replace(secret, ""),
            None => output[start..end].to_string(),
        };
        json_response(
            200,
            "OK",
            &json!({"location": {"directory": "/"}, "data": {
                "output": page, "cursor": end, "size": size, "truncated": false,
            }}),
        )
    }

    /// Cuts a worktree as 2.2.6 does: answers its directory, under the server's data directory.
    fn cut(&self, body: &str) -> Vec<u8> {
        let sent: Value = serde_json::from_str(body).unwrap_or_default();
        let mut cut = locked(&self.worktrees);
        if let Some(message) = locked(&self.worktree_refusal).as_deref() {
            return json_response(
                400,
                "Bad Request",
                &json!({"_tag": "WorktreeError", "name": "WorktreeError", "data": {"message": message}}),
            );
        }
        cut.push(sent);
        json_response(
            200,
            "OK",
            &json!({"directory": format!("/data/worktree/prj_1/wt_{}", cut.len())}),
        )
    }

    fn refused_catalogue(&self, query: &str) -> Option<Vec<u8>> {
        if take_failure(&self.failing_catalogue_reads) {
            return Some(json_response(500, "Internal Server Error", &json!({})));
        }
        let directory = located(query)?;
        locked(&self.removed_locations)
            .contains(&directory)
            .then(|| json_response(404, "Not Found", &json!({})))
    }

    fn location(&self) -> Vec<u8> {
        match locked(&self.location).as_deref() {
            Some(directory) => json_response(
                200,
                "OK",
                &json!({"directory": directory, "project": {"id": "prj_1", "directory": directory, "canonical": directory}}),
            ),
            None => json_response(404, "Not Found", &json!({"_tag": "LocationNotFoundError"})),
        }
    }

    /// Makes a session as 2.2.6 does: known at once, with no messages, and listed.
    fn create(&self, body: &str) -> Vec<u8> {
        let sent: Value = serde_json::from_str(body).unwrap_or_default();
        let mut creates = locked(&self.creates);
        creates.push(sent.clone());
        let id = format!("ses_new_{}", creates.len());
        let directory = sent["location"]["directory"]
            .as_str()
            .map(ToString::to_string)
            .or_else(|| locked(&self.location).clone());
        let mut info = json!({"id": id, "title": "", "time": {"created": 1, "updated": 1}});
        if let Some(directory) = directory {
            info["location"] = json!({"directory": directory});
        }
        if let Some(title) = sent["title"].as_str() {
            info["title"] = json!(title);
        }
        for key in ["model", "agent"] {
            if !sent[key].is_null() {
                info[key] = sent[key].clone();
                self.remember(&id, key, &sent[key]);
            }
        }
        locked(&self.messages).insert(id, Vec::new());
        let mut pages = locked(&self.pages);
        match pages.last_mut() {
            Some(last) => last.push(info.clone()),
            None => pages.push(vec![info.clone()]),
        }
        json_response(200, "OK", &json!({"data": info}))
    }

    fn remember(&self, id: &str, key: &str, value: &Value) {
        locked(&self.chosen)
            .entry(id.to_string())
            .or_insert_with(|| json!({}))[key] = value.clone();
    }

    /// The cursor is the index of the next page's first message.
    fn messages_page(&self, id: &str, query: &str) -> Vec<u8> {
        self.message_reads.fetch_add(1, Ordering::AcqRel);
        let cursor = param(query, "cursor");
        if cursor.is_some() && param(query, "order").is_some() {
            return json_response(
                400,
                "Bad Request",
                &json!({"_tag": "InvalidCursorError", "message": "Cursor cannot be combined with order"}),
            );
        }
        if cursor.is_some() && take_failure(&self.failing_later_message_pages) {
            return json_response(500, "Internal Server Error", &json!({}));
        }
        let start = cursor.and_then(|at| at.parse::<usize>().ok()).unwrap_or(0);
        let size = self.message_page_size.load(Ordering::Relaxed);
        let all = locked(&self.messages).get(id).cloned().unwrap_or_default();
        let page: Vec<Value> = all.iter().skip(start).take(size).cloned().collect();
        let next = (!page.is_empty()).then(|| (start + page.len()).to_string());
        json_response(
            200,
            "OK",
            &json!({"data": page, "cursor": {"previous": null, "next": next}}),
        )
    }

    fn session(&self, method: &str, rest: &str, query: &str, body: &str) -> Vec<u8> {
        let (id, action) = rest.split_once('/').unwrap_or((rest, ""));
        let known = locked(&self.messages).contains_key(id) || self.listed(id);
        if !known {
            return json_response(404, "Not Found", &json!({"_tag": "SessionNotFoundError"}));
        }
        match (method, action) {
            ("GET", "") if take_failure(&self.failing_session_reads) => {
                json_response(500, "Internal Server Error", &json!({}))
            }
            ("GET", "") => {
                let mut info = self.row(id).unwrap_or_else(
                    || json!({"id": id, "title": "", "time": {"created": 1, "updated": 1}}),
                );
                self.with_chosen(&mut info);
                json_response(200, "OK", &json!({"data": info}))
            }
            ("POST", "model" | "agent") => {
                let sent: Value = serde_json::from_str(body).unwrap_or_default();
                self.remember(id, action, &sent[action]);
                locked(&self.choices).push((id.to_string(), action.to_string(), sent));
                no_content()
            }
            ("POST", "fork") => self.fork(id, body),
            ("PATCH", "") => {
                let sent: Value = serde_json::from_str(body).unwrap_or_default();
                self.edit(id, |row| {
                    if let Some(title) = sent["title"].as_str() {
                        row["title"] = json!(title);
                    }
                    match sent["archived"].as_bool() {
                        Some(true) if row["time"]["archived"].is_null() => {
                            row["time"]["archived"] = json!(1_762_800_000_000_u64);
                        }
                        Some(false) => {
                            if let Some(time) = row["time"].as_object_mut() {
                                time.remove("archived");
                            }
                        }
                        _ => {}
                    }
                });
                locked(&self.updates).push((id.to_string(), sent));
                no_content()
            }
            ("POST", "view") => {
                let sent: Value = serde_json::from_str(body).unwrap_or_default();
                let idle = sent["idle"].as_u64().unwrap_or_default();
                self.edit(id, |row| {
                    let viewed = row["time"]["viewed"].as_u64().unwrap_or_default();
                    row["time"]["viewed"] = json!(viewed.max(idle));
                });
                locked(&self.views).push((id.to_string(), sent));
                no_content()
            }
            ("DELETE", "") => {
                if let Some(status) = *locked(&self.deletion_refusal) {
                    return json_response(status, "Refused", &json!({}));
                }
                for page in locked(&self.pages).iter_mut() {
                    page.retain(|row| row["id"] != id);
                }
                locked(&self.messages).remove(id);
                locked(&self.deletions).push(id.to_string());
                no_content()
            }
            ("GET", "message") => self.messages_page(id, query),
            ("POST", "prompt") => {
                if let Some(status) = *locked(&self.prompt_refusal) {
                    return json_response(status, "Refused", &json!({}));
                }
                let mut prompts = locked(&self.prompts);
                let sent: Value = serde_json::from_str(body).unwrap_or_default();
                let message = format!("msg_sent_{}", prompts.len() + 1);
                prompts.push((id.to_string(), sent.clone()));
                json_response(
                    200,
                    "OK",
                    &json!({"data": {"id": message, "sessionID": id, "type": "user", "payload": sent, "delivery": sent["delivery"].as_str().unwrap_or("steer")}}),
                )
            }
            ("POST", "command") => self.run_command(id, body),
            ("POST", "interrupt") => {
                locked(&self.interrupts).push(id.to_string());
                json_response(200, "OK", &json!({}))
            }
            ("GET", "permission") => json_response(
                200,
                "OK",
                &json!({"data": locked(&self.permissions).get(id).cloned().unwrap_or_default()}),
            ),
            ("GET", "form") => json_response(
                200,
                "OK",
                &json!({"data": locked(&self.forms).get(id).cloned().unwrap_or_default()}),
            ),
            _ => self.settling(method, id, action, body),
        }
    }

    /// Runs a listed command as 2.3.0 does, answering 204; one not listed answers 404.
    fn run_command(&self, id: &str, body: &str) -> Vec<u8> {
        let sent: Value = serde_json::from_str(body).unwrap_or_default();
        let listed = locked(&self.commands)
            .iter()
            .any(|command| command["name"] == sent["name"]);
        if !listed {
            return json_response(
                404,
                "Not Found",
                &json!({"_tag": "CommandNotFoundError", "command": sent["name"]}),
            );
        }
        locked(&self.command_runs).push((id.to_string(), sent));
        no_content()
    }

    fn listed(&self, id: &str) -> bool {
        self.row(id).is_some()
    }

    fn row(&self, id: &str) -> Option<Value> {
        locked(&self.pages)
            .iter()
            .flatten()
            .find(|row| row["id"] == id)
            .cloned()
    }

    fn edit(&self, id: &str, change: impl FnOnce(&mut Value)) {
        let mut pages = locked(&self.pages);
        if let Some(row) = pages.iter_mut().flatten().find(|row| row["id"] == id) {
            change(row);
        }
    }

    fn settling(&self, method: &str, id: &str, action: &str, body: &str) -> Vec<u8> {
        let sent: Value = serde_json::from_str(body).unwrap_or_default();
        let segments: Vec<&str> = action.split('/').collect();
        if let ("POST", ["permission" | "form", _, "reply"], Some(status)) =
            (method, segments.as_slice(), *locked(&self.reply_status))
        {
            return json_response(status, "Refused", &json!({}));
        }
        match (method, segments.as_slice()) {
            ("POST", ["permission", request, "reply"]) => {
                locked(&self.permissions)
                    .entry(id.to_string())
                    .or_default()
                    .retain(|waiting| waiting["id"] != *request);
                locked(&self.permission_replies).push((
                    id.to_string(),
                    (*request).to_string(),
                    sent,
                ));
                no_content()
            }
            ("POST", ["form", form, "reply"]) => {
                locked(&self.forms)
                    .entry(id.to_string())
                    .or_default()
                    .retain(|waiting| waiting["id"] != *form);
                locked(&self.form_replies).push((id.to_string(), (*form).to_string(), sent));
                no_content()
            }
            ("POST", ["revert", "stage"]) => self.revert(id, "stage", &sent),
            ("POST", ["revert", "commit"]) => self.revert(id, "commit", &sent),
            ("DELETE", ["inbox", item]) => {
                locked(&self.inbox_cancels).push((id.to_string(), (*item).to_string()));
                match *locked(&self.inbox_cancel_refusal) {
                    Some(status) => json_response(status, "Refused", &json!({})),
                    None => no_content(),
                }
            }
            ("DELETE", ["revert"]) => self.revert(id, "clear", &sent),
            ("DELETE", ["form", form]) => {
                locked(&self.forms)
                    .entry(id.to_string())
                    .or_default()
                    .retain(|waiting| waiting["id"] != *form);
                locked(&self.form_cancels).push((id.to_string(), (*form).to_string()));
                no_content()
            }
            _ => json_response(404, "Not Found", &json!({})),
        }
    }

    /// Forks as 2.2.6 does: a new session holding the messages before `before`, or all of them.
    fn fork(&self, parent: &str, body: &str) -> Vec<u8> {
        let sent: Value = serde_json::from_str(body).unwrap_or_default();
        locked(&self.forks).push((parent.to_string(), sent.clone()));
        let mut messages = locked(&self.messages);
        let held = messages.get(parent).cloned().unwrap_or_default();
        let kept = match sent["before"].as_str() {
            Some(before) => match held.iter().position(|message| message["id"] == before) {
                Some(at) => held[..at].to_vec(),
                None => {
                    return json_response(
                        404,
                        "Not Found",
                        &json!({"_tag": "MessageNotFoundError", "messageID": before}),
                    );
                }
            },
            None => held,
        };
        let id = format!("ses_fork_{}", locked(&self.forks).len());
        messages.insert(id.clone(), kept);
        drop(messages);
        let mut info = json!({"id": id, "title": "Fork", "time": {"created": 1, "updated": 1}});
        info["location"] = json!({"directory": "/Users/demo"});
        info["fork"] = json!({"sessionID": parent, "boundary": sent["before"].as_str().map_or_else(
            || json!({"type": "through", "messageID": "msg_last"}),
            |before| json!({"type": "before", "messageID": before}),
        )});
        let mut pages = locked(&self.pages);
        match pages.last_mut() {
            Some(last) => last.push(info.clone()),
            None => pages.push(vec![info.clone()]),
        }
        json_response(200, "OK", &json!({"data": info}))
    }

    /// Stages, commits and clears a revert: a commit deletes the staged message and all after it.
    fn revert(&self, id: &str, action: &str, sent: &Value) -> Vec<u8> {
        let answer = self.revert_effect(id, action, sent);
        if locked(&self.lost).as_deref() == Some(action) {
            return json_response(
                500,
                "Internal Server Error",
                &json!({"_tag": "UnknownError"}),
            );
        }
        answer
    }

    fn revert_effect(&self, id: &str, action: &str, sent: &Value) -> Vec<u8> {
        locked(&self.reverts).push((id.to_string(), action.to_string(), sent.clone()));
        if self.busy.load(Ordering::Relaxed) {
            return json_response(409, "Conflict", &json!({"_tag": "SessionBusyError"}));
        }
        match action {
            "stage" => {
                let Some(message) = sent["messageID"].as_str() else {
                    return json_response(400, "Bad Request", &json!({}));
                };
                let held = locked(&self.messages);
                if !held
                    .get(id)
                    .is_some_and(|all| all.iter().any(|m| m["id"] == message))
                {
                    return json_response(
                        404,
                        "Not Found",
                        &json!({"_tag": "MessageNotFoundError", "messageID": message}),
                    );
                }
                locked(&self.staged).insert(id.to_string(), message.to_string());
                json_response(
                    200,
                    "OK",
                    &json!({"data": {"messageID": message, "files": []}}),
                )
            }
            "commit" => {
                if let Some(message) = locked(&self.staged).remove(id)
                    && let Some(all) = locked(&self.messages).get_mut(id)
                    && let Some(at) = all.iter().position(|m| m["id"] == message)
                {
                    all.truncate(at);
                }
                no_content()
            }
            _ => {
                locked(&self.staged).remove(id);
                no_content()
            }
        }
    }

    /// A row carries the `model` and `agent` a session was last told to run on.
    fn with_chosen(&self, row: &mut Value) {
        let Some(id) = row["id"].as_str() else { return };
        if let Some(chosen) = locked(&self.chosen).get(id) {
            for key in ["model", "agent"] {
                if !chosen[key].is_null() {
                    row[key] = chosen[key].clone();
                }
            }
        }
    }

    fn page(&self, query: &str) -> Value {
        let pages = locked(&self.pages);
        let at = param(query, "cursor")
            .and_then(|cursor| cursor.strip_prefix("page")?.parse::<usize>().ok())
            .unwrap_or(0);
        let next = (at + 1 < pages.len()).then(|| format!("page{}", at + 1));
        let mut rows = pages.get(at).cloned().unwrap_or_default();
        for row in &mut rows {
            self.with_chosen(row);
        }
        json!({
            "data": rows,
            "cursor": {"previous": null, "next": next},
        })
    }
}

fn target_of(head: &str) -> (&str, &str) {
    let target = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or_default();
    target.split_once('?').unwrap_or((target, ""))
}

fn no_content() -> Vec<u8> {
    http::response(204, "No Content", "application/json", &[])
}

fn json_response(status: u16, reason: &str, body: &Value) -> Vec<u8> {
    http::response(
        status,
        reason,
        "application/json",
        body.to_string().as_bytes(),
    )
}
