//! A fake Hermes dashboard the tests dial: the login routes, and a socket that
//! answers each request with what the recorded tape answered the same method.

#![allow(
    clippy::expect_used,
    reason = "a fake the tests dial: a tape or a loopback port it cannot read leaves nothing to serve"
)]

use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use anyhow::Result;
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message;
use uniji_protocol::session::SessionMark;
use uniji_server::http::{self, RequestHead};

use crate::list;

/// A request off the socket: its head as text, and its body.
#[derive(Debug)]
pub struct Request {
    /// The request line and headers, as received.
    pub head: String,
    /// What followed the head, as many bytes as `content-length` named.
    pub body: Vec<u8>,
}

impl Request {
    /// The value of header `name`, matched without case.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.head.lines().skip(1).find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.trim().eq_ignore_ascii_case(name).then(|| value.trim())
        })
    }

    /// The request line's method and target.
    pub fn method_and_target(&self) -> (&str, &str) {
        let mut parts = self
            .head
            .lines()
            .next()
            .unwrap_or_default()
            .split_whitespace();
        (
            parts.next().unwrap_or_default(),
            parts.next().unwrap_or_default(),
        )
    }
}

/// Reads one request off `stream`, or `None` once it closes before sending one.
///
/// # Errors
///
/// When the stream fails mid-request.
pub async fn read_request(stream: &mut TcpStream) -> Result<Option<Request>> {
    let Some(head) = http::read_head(stream).await? else {
        return Ok(None);
    };
    finish_request(head, stream).await.map(Some)
}

async fn finish_request(head: RequestHead, stream: &mut TcpStream) -> Result<Request> {
    let read = head.into_read_bytes();
    let end = read
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map_or(read.len(), |at| at + 4);
    let mut request = Request {
        head: String::from_utf8_lossy(&read[..end]).into_owned(),
        body: read[end..].to_vec(),
    };
    let wanted: usize = request
        .header("content-length")
        .and_then(|length| length.parse().ok())
        .unwrap_or(0);
    while request.body.len() < wanted {
        let mut chunk = [0u8; 1024];
        let count = stream.read(&mut chunk).await?;
        if count == 0 {
            break;
        }
        request.body.extend_from_slice(&chunk[..count]);
    }
    Ok(request)
}

/// What the tape answered one request: every frame Hermes sent after it, up to
/// the next request, the answer among them.
#[derive(Clone)]
struct Exchange {
    id: Value,
    frames: Vec<Value>,
}

/// What one request is answered with, in place of the tape.
/// `Err` holds the whole `error` object.
type Answer = Result<Value, Value>;

/// An answer, and the frames sent down the socket just ahead of it.
struct Behind {
    frames: Vec<Value>,
    answer: Answer,
}

#[derive(Default)]
struct Shared {
    username: String,
    password: String,
    version: Mutex<Option<String>>,
    exchanges: Mutex<HashMap<String, VecDeque<Exchange>>>,
    answers: Mutex<HashMap<String, VecDeque<Behind>>>,
    requests: Mutex<Vec<Value>>,
    tickets: Mutex<HashSet<String>>,
    socket: Mutex<Option<mpsc::UnboundedSender<Value>>>,
    replies: Mutex<Vec<Value>>,
    /// Each reply the translator sent, with the number of the socket it came on.
    replied: Mutex<Vec<(u64, Value)>>,
    sockets: AtomicU64,
    open_sockets: AtomicU64,
    /// The number of the socket that reads and answers nothing, as one suspension killed.
    silenced: AtomicU64,
    delayed: watch::Sender<HashSet<String>>,
    stored: Mutex<Vec<Value>>,
    reads: Mutex<Vec<String>>,
    list_reads: Mutex<Vec<String>>,
    archives_refused: Mutex<HashSet<String>>,
    listed: Mutex<Vec<Value>>,
    listing_refused: AtomicBool,
    listing_shapeless: AtomicBool,
    down: AtomicBool,
    rows: Mutex<HashMap<String, Value>>,
    patches: Mutex<Vec<Value>>,
    conflicts: Mutex<u64>,
    stale_generations: Mutex<u64>,
    issued: AtomicU64,
    logins: AtomicU64,
    held: watch::Sender<bool>,
    reads_held: watch::Sender<bool>,
    row_reads_held: watch::Sender<bool>,
    row_reads: Mutex<Vec<String>>,
    companion: Mutex<Option<String>>,
    profile_companions: Mutex<HashMap<String, String>>,
    companion_refusal: Mutex<Option<String>>,
    companion_calls: Mutex<Vec<(String, Value)>>,
    disk: Mutex<Disk>,
}

/// What the dashboard's `/api/fs` routes serve: absent until a default directory is set, as on a
/// Hermes before 0.21.6.
#[derive(Default)]
struct Disk {
    default_cwd: Option<String>,
    files: HashMap<String, FakeFile>,
    directories: HashSet<String>,
    /// Symbolic links, by where each sits, to what it points at.
    links: HashMap<String, String>,
    repositories: HashSet<String>,
    reads: Vec<String>,
}

struct FakeFile {
    bytes: Vec<u8>,
    binary: bool,
    /// What Hermes reports as its size, when not its bytes' length.
    size: Option<u64>,
}

impl FakeFile {
    fn size(&self) -> u64 {
        self.size
            .unwrap_or_else(|| u64::try_from(self.bytes.len()).unwrap_or(u64::MAX))
    }
}

/// Hermes `hermes_cli/web_routers/files.py`, `_FS_TEXT_PREVIEW_MAX_BYTES`
const READ_TEXT_MAX: usize = 512 * 1024;
/// Hermes `hermes_constants.py`, `WEBAPP_ATTACHMENT_MAX_BYTES`
const DATA_URL_MAX: u64 = 16 * 1024 * 1024;

impl Disk {
    fn add_parents(&mut self, path: &str) {
        let mut at = std::path::Path::new(path);
        while let Some(parent) = at.parent() {
            self.directories
                .insert(parent.to_string_lossy().into_owned());
            at = parent;
        }
    }

    fn put(&mut self, path: &str, file: FakeFile) {
        self.add_parents(path);
        self.files.insert(path.to_string(), file);
    }

    /// `path` with every link along it followed, as Hermes' `Path.resolve` reads it.
    fn resolved(&self, path: &str) -> String {
        let mut path = path.to_string();
        for _ in 0..8 {
            let followed = std::path::Path::new(&path).ancestors().find_map(|at| {
                let at = at.to_string_lossy();
                let target = self.links.get(at.as_ref())?;
                Some(format!("{target}{}", &path[at.len()..]))
            });
            match followed {
                Some(next) => path = next,
                None => break,
            }
        }
        path
    }

    fn below<'a>(&'a self, directory: &'a str) -> impl Iterator<Item = (&'a String, bool)> + 'a {
        let child = move |candidate: &&String| {
            std::path::Path::new(candidate.as_str()).parent()
                == Some(std::path::Path::new(directory))
                && candidate.as_str() != directory
        };
        self.directories
            .iter()
            .filter(child)
            .map(|candidate| (candidate, true))
            .chain(
                self.files
                    .keys()
                    .filter(child)
                    .map(|candidate| (candidate, false)),
            )
            .chain(
                self.links
                    .keys()
                    .filter(child)
                    .map(|candidate| (candidate, false)),
            )
    }
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A loopback Hermes dashboard: its login routes, REST routes and gateway socket.
pub struct FakeHermes {
    shared: Arc<Shared>,
    address: SocketAddr,
}

impl std::fmt::Debug for FakeHermes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FakeHermes")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl FakeHermes {
    /// # Panics
    ///
    /// When no loopback port can be bound.
    pub async fn start(username: &str, password: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port");
        let address = listener.local_addr().expect("bound");
        let shared = Arc::new(Shared {
            username: username.into(),
            password: password.into(),
            version: Mutex::new(Some(crate::version::MINIMUM_VERSION.into())),
            held: watch::channel(false).0,
            reads_held: watch::channel(false).0,
            row_reads_held: watch::channel(false).0,
            rows: Mutex::default(),
            patches: Mutex::default(),
            conflicts: Mutex::default(),
            stale_generations: Mutex::default(),
            delayed: watch::channel(HashSet::new()).0,
            ..Shared::default()
        });
        let serving = Arc::clone(&shared);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(connection(stream, Arc::clone(&serving)));
            }
        });
        Self { shared, address }
    }

    /// The dashboard's origin.
    pub fn url(&self) -> String {
        format!("http://{}", self.address)
    }

    /// Answers each request with what the tape answered the same method, in
    /// the tape's order. The last answer to a method is repeated.
    ///
    /// # Panics
    ///
    /// On a tape line that is not JSON.
    pub fn play(&self, tape: &str) {
        let mut exchanges = locked(&self.shared.exchanges);
        let mut current: Option<(String, Exchange)> = None;
        let mut finish = |current: &mut Option<(String, Exchange)>| {
            if let Some((method, exchange)) = current.take() {
                exchanges.entry(method).or_default().push_back(exchange);
            }
        };
        for line in tape.lines().skip(1) {
            let line: Value = serde_json::from_str(line).expect("a tape line");
            let frame = line["frame"].clone();
            match line["dir"].as_str() {
                Some("out") if frame.get("method").is_none() => {}
                Some("out") => {
                    finish(&mut current);
                    if let Some(method) = frame["method"].as_str() {
                        current = Some((
                            method.to_string(),
                            Exchange {
                                id: frame["id"].clone(),
                                frames: Vec::new(),
                            },
                        ));
                    }
                }
                _ if frame["params"]["type"] == "gateway.ready" => finish(&mut current),
                _ => {
                    if let Some((_, exchange)) = current.as_mut() {
                        exchange.frames.push(frame);
                    }
                }
            }
        }
        finish(&mut current);
    }

    /// Drops the next `count` answers the tape holds for `method`.
    pub fn skip(&self, method: &str, count: usize) {
        if let Some(queue) = locked(&self.shared.exchanges).get_mut(method) {
            for _ in 0..count.min(queue.len().saturating_sub(1)) {
                queue.pop_front();
            }
        }
    }

    /// Answers the next request for `method` with this, and replays nothing.
    pub fn answer_next(&self, method: &str, answer: Result<Value, (i64, &str)>) {
        self.answer_next_behind(method, Vec::new(), answer);
    }

    /// Answers the next request for `method` with this, sending `frames` just ahead of the answer.
    pub fn answer_next_behind(
        &self,
        method: &str,
        frames: Vec<Value>,
        answer: Result<Value, (i64, &str)>,
    ) {
        locked(&self.shared.answers)
            .entry(method.to_string())
            .or_default()
            .push_back(Behind {
                frames,
                answer: answer.map_err(|(code, message)| json!({"code": code, "message": message})),
            });
    }

    /// Answers the next request for `method` with this `error` object, `data` and all.
    pub fn answer_next_error(&self, method: &str, error: Value) {
        locked(&self.shared.answers)
            .entry(method.to_string())
            .or_default()
            .push_back(Behind {
                frames: Vec::new(),
                answer: Err(error),
            });
    }

    /// Every request the translator sent, pings aside, in arrival order.
    pub fn requests(&self) -> Vec<Value> {
        locked(&self.shared.requests).clone()
    }

    /// Leaves the translator's current socket open but answering nothing, pings included;
    /// the next socket answers again.
    pub fn silence(&self) {
        let current = self.shared.sockets.load(Ordering::Acquire);
        self.shared.silenced.store(current, Ordering::Release);
    }

    /// Closes the translator's current socket from this side.
    pub fn drop_connections(&self) {
        self.push(Value::Null);
    }

    /// What `/api/status` answers as `version`, the floor until set; `None` leaves it out.
    pub fn set_version(&self, version: Option<&str>) {
        *locked(&self.shared.version) = version.map(ToString::to_string);
    }

    /// How many times the translator has logged in.
    pub fn logins(&self) -> u64 {
        self.shared.logins.load(Ordering::Acquire)
    }

    /// How many of the translator's sockets are still being read from this side.
    pub fn open_sockets(&self) -> u64 {
        self.shared.open_sockets.load(Ordering::Acquire)
    }

    /// How many socket tickets the translator has been issued.
    pub fn tickets(&self) -> u64 {
        self.shared.issued.load(Ordering::Relaxed)
    }

    /// Sends a frame down the translator's current socket.
    pub fn push(&self, frame: Value) {
        if let Some(socket) = locked(&self.shared.socket).as_ref() {
            let _ = socket.send(frame);
        }
    }

    /// Sends the translator a request of Hermes' own and waits for its answer.
    ///
    /// # Panics
    ///
    /// When nothing answers within five seconds.
    pub async fn ask(&self, id: &str, method: &str, params: Value) -> Value {
        self.push(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let answer = locked(&self.shared.replies)
                    .iter()
                    .find(|reply| reply["id"] == id)
                    .cloned();
                if let Some(answer) = answer {
                    return answer;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the translator answers")
    }

    /// Serves these as every session's latest stored messages over REST; with
    /// none stored, the read answers 404.
    pub fn store(&self, rows: Vec<Value>) {
        *locked(&self.shared.stored) = rows;
    }

    /// Serves these as the dashboard's `GET /api/sessions` rows, paged as it pages them. A row
    /// naming a `profile` is answered in that profile alone.
    pub fn list_rest(&self, rows: Vec<Value>) {
        *locked(&self.shared.listed) = rows;
    }

    /// Every `GET /api/sessions` page asked for, by its query.
    pub fn list_reads(&self) -> Vec<String> {
        locked(&self.shared.list_reads).clone()
    }

    /// Answers every page of `profile`'s archived sessions 500.
    pub fn refuse_archive_of(&self, profile: &str) {
        locked(&self.shared.archives_refused).insert(profile.to_string());
    }

    /// Stops the dashboard answering while `down`: the current socket closes and every new
    /// connection is closed unanswered, as a stopped server's port would refuse it.
    pub fn set_down(&self, down: bool) {
        self.shared.down.store(down, Ordering::Release);
        if down {
            self.drop_connections();
        }
    }

    /// Answers every `GET /api/sessions` page 500 while `refused`.
    pub fn refuse_list_rest(&self, refused: bool) {
        self.shared
            .listing_refused
            .store(refused, Ordering::Release);
    }

    /// Answers every `GET /api/sessions` page `200 {}`, with no `sessions` array, while `shapeless`.
    pub fn shapeless_list_rest(&self, shapeless: bool) {
        self.shared
            .listing_shapeless
            .store(shapeless, Ordering::Release);
    }

    /// Installs the push plugin at `version`, or removes it: its routes then answer 404.
    pub fn set_companion(&self, version: Option<&str>) {
        *locked(&self.shared.companion) = version.map(ToString::to_string);
    }

    /// Installs the push plugin at `version` in the named profile, whose routes take `?profile=`.
    pub fn set_companion_in(&self, profile: &str, version: &str) {
        locked(&self.shared.profile_companions).insert(profile.to_string(), version.to_string());
    }

    /// The plugin's next `POST` answers `400 { detail }`.
    pub fn refuse_companion(&self, detail: &str) {
        *locked(&self.shared.companion_refusal) = Some(detail.to_string());
    }

    /// Each signed-in call to the plugin's routes while installed: the route, with a named
    /// profile's `?profile=`, and its body.
    pub fn companion_calls(&self) -> Vec<(String, Value)> {
        locked(&self.shared.companion_calls).clone()
    }

    /// Serves this as `GET /api/sessions/{id}`, the row a write is fenced against.
    pub fn session_row(&self, row: Value) {
        let id = row["id"].as_str().unwrap_or_default().to_string();
        locked(&self.shared.rows).insert(id, row);
    }

    /// Answers the next `count` writes with `revision_conflict`.
    pub fn conflict_next(&self, count: u64) {
        *locked(&self.shared.conflicts) = count;
    }

    /// Answers the next `count` writes with `stale_generation`, as after a compression.
    pub fn stale_generation_next(&self, count: u64) {
        *locked(&self.shared.stale_generations) = count;
    }

    /// Every `PATCH /api/sessions/{id}` body, conflicted ones included.
    pub fn patches(&self) -> Vec<Value> {
        locked(&self.shared.patches).clone()
    }

    /// Every REST read of stored messages the translator made, by target.
    pub fn reads(&self) -> Vec<String> {
        locked(&self.shared.reads).clone()
    }

    /// Withholds the events that follow an answer until [`Self::release_events`].
    pub fn hold_events(&self) {
        self.shared.held.send_replace(true);
    }

    /// Lets the held events through.
    pub fn release_events(&self) {
        self.shared.held.send_replace(false);
    }

    /// Withholds every answer to `method`, and the frames behind it, until [`Self::release`];
    /// the socket's other requests are answered meanwhile.
    pub fn delay(&self, method: &str) {
        self.shared.delayed.send_modify(|delayed| {
            delayed.insert(method.to_string());
        });
    }

    /// Answers the requests of `method` that [`Self::delay`] withheld.
    pub fn release(&self, method: &str) {
        self.shared.delayed.send_modify(|delayed| {
            delayed.remove(method);
        });
    }

    /// Every reply the translator sent to a request of Hermes' own, with the number of
    /// the socket it came on: the first socket is 1.
    pub fn replies(&self) -> Vec<(u64, Value)> {
        locked(&self.shared.replied).clone()
    }

    /// Serves the `/api/fs` routes with `cwd` as the default directory; read as the translator
    /// connects. The directory itself need not exist.
    pub fn set_default_cwd(&self, cwd: &str) {
        locked(&self.shared.disk).default_cwd = Some(cwd.to_string());
    }

    /// A text file `GET /api/fs/read-text` reads, its directories listed by `GET /api/fs/list`.
    pub fn put_file(&self, path: &str, text: &str) {
        self.put_bytes(path, text.as_bytes());
    }

    /// A file of these bytes, which Hermes' heuristic does not call binary.
    pub fn put_bytes(&self, path: &str, bytes: &[u8]) {
        let file = FakeFile {
            bytes: bytes.to_vec(),
            binary: false,
            size: None,
        };
        locked(&self.shared.disk).put(path, file);
    }

    /// A file `GET /api/fs/read-text` answers `binary: true` for.
    pub fn put_binary(&self, path: &str, bytes: &[u8]) {
        let file = FakeFile {
            bytes: bytes.to_vec(),
            binary: true,
            size: None,
        };
        locked(&self.shared.disk).put(path, file);
    }

    /// A text file Hermes reports as `size` bytes long.
    pub fn put_sized(&self, path: &str, text: &str, size: u64) {
        let file = FakeFile {
            bytes: text.as_bytes().to_vec(),
            binary: false,
            size: Some(size),
        };
        locked(&self.shared.disk).put(path, file);
    }

    /// A directory at `path`, and every parent of it.
    pub fn put_directory(&self, path: &str) {
        let mut files = locked(&self.shared.disk);
        files.add_parents(path);
        files.directories.insert(path.to_string());
    }

    /// A symbolic link at `path` to `target`, which Hermes lists as no directory and follows.
    pub fn put_link(&self, path: &str, target: &str) {
        let mut files = locked(&self.shared.disk);
        files.add_parents(path);
        files.links.insert(path.to_string(), target.to_string());
    }

    /// Removes the file at `path`.
    pub fn remove_file(&self, path: &str) {
        locked(&self.shared.disk).files.remove(path);
    }

    /// A directory holding `.git`, which `GET /api/fs/git-root` answers for every path below it.
    pub fn put_repository(&self, path: &str) {
        self.put_directory(path);
        locked(&self.shared.disk)
            .repositories
            .insert(path.to_string());
    }

    /// Each path `GET /api/fs/read-text` was asked for.
    pub fn file_reads(&self) -> Vec<String> {
        locked(&self.shared.disk).reads.clone()
    }

    /// Leaves every REST read of the stored messages unanswered until [`Self::release_reads`].
    pub fn hold_reads(&self) {
        self.shared.reads_held.send_replace(true);
    }

    /// The session of each `GET /api/sessions/{id}` so far.
    pub fn row_reads(&self) -> Vec<String> {
        locked(&self.shared.row_reads).clone()
    }

    /// Leaves every `GET /api/sessions/{id}` unanswered while `held`.
    pub fn hold_row_reads(&self, held: bool) {
        self.shared.row_reads_held.send_replace(held);
    }

    /// Answers the REST reads that [`Self::hold_reads`] withheld.
    pub fn release_reads(&self) {
        self.shared.reads_held.send_replace(false);
    }
}

async fn connection(mut stream: TcpStream, shared: Arc<Shared>) {
    if shared.down.load(Ordering::Acquire) {
        return;
    }
    let Ok(Some(head)) = http::read_head(&mut stream).await else {
        return;
    };
    let Some((method, target)) = head
        .method_and_target()
        .map(|(method, target)| (method.to_string(), target.to_string()))
    else {
        return;
    };
    if head.is_websocket_upgrade() {
        let ticket = target
            .split_once("ticket=")
            .map(|(_, ticket)| ticket.to_string());
        if !ticket.is_some_and(|ticket| locked(&shared.tickets).remove(&ticket)) {
            let _ = stream
                .write_all(&http::status_response(401, "Unauthorized"))
                .await;
            return;
        }
        let stream = http::Replay::new(head.into_read_bytes(), stream);
        if let Ok(socket) = tokio_tungstenite::accept_async(stream).await {
            serve_socket(socket, shared).await;
        }
        return;
    }
    let Ok(request) = finish_request(head, &mut stream).await else {
        return;
    };
    let body: Value = serde_json::from_slice(&request.body).unwrap_or(Value::Null);
    let answer = match (method.as_str(), target.as_str()) {
        ("GET", "/api/status") => status(&shared),
        ("POST", "/auth/password-login") => login(&shared, &body),
        ("POST", "/api/auth/ws-ticket") => ticket(&shared, &request),
        ("GET", target) if target.starts_with("/api/sessions?") => sessions(&shared, &request),
        ("PATCH", target) if target.starts_with("/api/sessions/") => {
            patch_row(&shared, &request, target, &body)
        }
        ("GET", target)
            if target.starts_with("/api/sessions/") && !target.contains("/messages") =>
        {
            let answer = read_row(&shared, &request, target);
            locked(&shared.row_reads).push(row_id(target).to_string());
            let _ = shared
                .row_reads_held
                .subscribe()
                .wait_for(|held| !*held)
                .await;
            answer
        }
        ("GET", target) if target.starts_with("/api/sessions/") => {
            let answer = messages(&shared, &request);
            let _ = shared.reads_held.subscribe().wait_for(|held| !*held).await;
            answer
        }
        ("GET", target) if target.starts_with("/api/fs/") => files(&shared, &request, target),
        (_, target) if target.starts_with(COMPANION) => {
            companion(&shared, &request, &method, target, body)
        }
        _ => http::status_response(404, "Not Found"),
    };
    let _ = stream.write_all(&answer).await;
}

fn status(shared: &Shared) -> Vec<u8> {
    let body = match locked(&shared.version).as_deref() {
        Some(version) => json!({"ok": true, "version": version}),
        None => json!({"ok": true}),
    };
    http::response(200, "OK", "application/json", body.to_string().as_bytes())
}

fn login(shared: &Shared, body: &Value) -> Vec<u8> {
    if body["provider"] != "basic"
        || body["username"] != shared.username.as_str()
        || body["password"] != shared.password.as_str()
    {
        return http::status_response(401, "Unauthorized");
    }
    shared.logins.fetch_add(1, Ordering::AcqRel);
    let mut out = String::from("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n");
    out.push_str("Set-Cookie: hermes_session_rt=refresh; Path=/; HttpOnly\r\n");
    out.push_str("Set-Cookie: hermes_session_at=access; Path=/; HttpOnly\r\n\r\n{}");
    out.into_bytes()
}

const COMPANION: &str = "/api/plugins/uniji/";

fn companion(
    shared: &Shared,
    request: &Request,
    method: &str,
    target: &str,
    body: Value,
) -> Vec<u8> {
    if !signed_in(request) {
        return http::status_response(401, "Unauthorized");
    }
    let route = target.trim_start_matches(COMPANION).to_string();
    let (path, profile) = match route.split_once("?profile=") {
        Some((path, profile)) => (path, Some(profile)),
        None => (route.as_str(), None),
    };
    let installed = match profile {
        Some(profile) => locked(&shared.profile_companions).get(profile).cloned(),
        None => locked(&shared.companion).clone(),
    };
    let Some(version) = installed else {
        let body = json!({"detail": "Plugin not found"}).to_string();
        return http::response(404, "Not Found", "application/json", body.as_bytes());
    };
    let events = body["events"].clone();
    locked(&shared.companion_calls).push((route.clone(), body));
    let answer = match (method, path) {
        ("GET", "version") => json!({"version": version}),
        ("POST", "push/register" | "presence") => {
            if let Some(detail) = locked(&shared.companion_refusal).take() {
                let body = json!({"detail": detail}).to_string();
                return http::response(400, "Bad Request", "application/json", body.as_bytes());
            }
            match path {
                "push/register" => json!({"events": events}),
                _ => json!({}),
            }
        }
        _ => return http::status_response(404, "Not Found"),
    };
    http::response(200, "OK", "application/json", answer.to_string().as_bytes())
}

fn files(shared: &Shared, request: &Request, target: &str) -> Vec<u8> {
    if !signed_in(request) {
        return http::status_response(401, "Unauthorized");
    }
    let (route, query) = target.split_once('?').unwrap_or((target, ""));
    let asked = query
        .split('&')
        .find_map(|pair| pair.strip_prefix("path="))
        .map(percent_decoded)
        .unwrap_or_default();
    let mut files = locked(&shared.disk);
    let Some(default_cwd) = files.default_cwd.clone() else {
        return http::status_response(404, "Not Found");
    };
    let path = files.resolved(&asked);
    let answer = match route {
        "/api/fs/default-cwd" => json!({"cwd": default_cwd, "branch": null}),
        "/api/fs/list" if files.directories.contains(&path) => {
            let mut entries: Vec<Value> = files
                .below(&path)
                .map(|(candidate, is_directory)| {
                    let name = std::path::Path::new(candidate)
                        .file_name()
                        .map(|name| name.to_string_lossy().into_owned())
                        .unwrap_or_default();
                    json!({"name": name, "path": candidate, "isDirectory": is_directory})
                })
                .collect();
            entries.sort_by_key(|entry| entry["path"].as_str().map(ToString::to_string));
            json!({"entries": entries})
        }
        "/api/fs/list" => json!({"entries": [], "error": "ENOENT"}),
        "/api/fs/read-text" => {
            files.reads.push(asked.clone());
            let Some(file) = files.files.get(&path) else {
                return http::status_response(404, "Not Found");
            };
            let head = &file.bytes[..file.bytes.len().min(READ_TEXT_MAX)];
            json!({
                "binary": file.binary,
                "byteSize": file.size(),
                "language": "text",
                "mimeType": "text/plain",
                "path": path,
                "text": String::from_utf8_lossy(head),
                "truncated": file.size() > READ_TEXT_MAX as u64,
            })
        }
        "/api/fs/read-data-url" => {
            let Some(file) = files.files.get(&path) else {
                return http::status_response(404, "Not Found");
            };
            if file.size() > DATA_URL_MAX {
                return http::status_response(413, "Payload Too Large");
            }
            let encoded = data_encoding::BASE64.encode(&file.bytes);
            json!({"dataUrl": format!("data:text/plain;base64,{encoded}")})
        }
        "/api/fs/git-root" => {
            let root = std::path::Path::new(&path)
                .ancestors()
                .map(|at| at.to_string_lossy().into_owned())
                .find(|at| files.repositories.contains(at));
            json!({"root": root})
        }
        _ => return http::status_response(404, "Not Found"),
    };
    http::response(200, "OK", "application/json", answer.to_string().as_bytes())
}

fn percent_decoded(encoded: &str) -> String {
    let bytes = encoded.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        let hex = bytes
            .get(at + 1..at + 3)
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        match (bytes[at], hex) {
            (b'%', Some(byte)) => {
                decoded.push(byte);
                at += 3;
            }
            (byte, _) => {
                decoded.push(byte);
                at += 1;
            }
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

fn signed_in(request: &Request) -> bool {
    request
        .header("cookie")
        .is_some_and(|cookie| cookie.contains("hermes_session_at=access"))
}

fn row_id(target: &str) -> &str {
    target
        .trim_start_matches("/api/sessions/")
        .split('?')
        .next()
        .unwrap_or_default()
}

fn read_row(shared: &Shared, request: &Request, target: &str) -> Vec<u8> {
    if !signed_in(request) {
        return http::status_response(401, "Unauthorized");
    }
    locked(&shared.reads).push(target.to_string());
    let query = target.split_once('?').map_or("", |(_, query)| query);
    let profile = query_value(query, "profile").unwrap_or("default");
    let rows = locked(&shared.rows);
    match rows
        .get(row_id(target))
        .filter(|row| in_profile(row, profile))
    {
        Some(row) => http::response(200, "OK", "application/json", row.to_string().as_bytes()),
        None => http::status_response(404, "Not Found"),
    }
}

fn patch_row(shared: &Shared, request: &Request, target: &str, body: &Value) -> Vec<u8> {
    if !signed_in(request) {
        return http::status_response(401, "Unauthorized");
    }
    locked(&shared.patches).push(body.clone());
    let conflict = json!({"detail": "revision_conflict"}).to_string();
    if take_one(&shared.conflicts) {
        return http::response(409, "Conflict", "application/json", conflict.as_bytes());
    }
    if take_one(&shared.stale_generations) {
        let stale = json!({"detail": "stale_generation"}).to_string();
        return http::response(409, "Conflict", "application/json", stale.as_bytes());
    }
    let mut rows = locked(&shared.rows);
    let Some(row) = rows.get_mut(row_id(target)) else {
        return http::status_response(404, "Not Found");
    };
    if body["expected_revision"] != row["runtime_revision"] {
        return http::response(409, "Conflict", "application/json", conflict.as_bytes());
    }
    if let Some(pinned) = body.get("pinned") {
        row["pinned"] = pinned.clone();
    }
    if body["unread"] == false {
        row["last_read_at"] = json!(4_000_000_000.0);
    }
    row["runtime_revision"] = json!(row["runtime_revision"].as_u64().unwrap_or_default() + 1);
    http::response(200, "OK", "application/json", b"{\"ok\":true}")
}

fn take_one(left: &Mutex<u64>) -> bool {
    let mut left = locked(left);
    let taken = *left > 0;
    *left = left.saturating_sub(1);
    taken
}

fn messages(shared: &Shared, request: &Request) -> Vec<u8> {
    if !signed_in(request) {
        return http::status_response(401, "Unauthorized");
    }
    locked(&shared.reads).push(request.method_and_target().1.to_string());
    let stored = locked(&shared.stored).clone();
    if stored.is_empty() {
        return http::status_response(404, "Not Found");
    }
    let body = json!({"messages": stored});
    http::response(200, "OK", "application/json", body.to_string().as_bytes())
}

fn query_value<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(name, _)| *name == key)
        .map(|(_, value)| value)
}

fn in_profile(row: &Value, profile: &str) -> bool {
    row["profile"].as_str().is_none_or(|own| own == profile)
}

fn sessions(shared: &Shared, request: &Request) -> Vec<u8> {
    if !signed_in(request) {
        return http::status_response(401, "Unauthorized");
    }
    let query = request
        .method_and_target()
        .1
        .split_once('?')
        .map_or("", |(_, query)| query);
    let number = |key: &str, default: usize| {
        query_value(query, key)
            .and_then(|value| value.parse().ok())
            .unwrap_or(default)
    };
    locked(&shared.list_reads).push(query.to_string());
    if shared.listing_refused.load(Ordering::Acquire) {
        return http::status_response(500, "Internal Server Error");
    }
    if shared.listing_shapeless.load(Ordering::Acquire) {
        return http::response(200, "OK", "application/json", b"{}");
    }
    let profile = query_value(query, "profile").unwrap_or("default");
    let only_archived = query_value(query, "archived") == Some("only");
    if only_archived && locked(&shared.archives_refused).contains(profile) {
        return http::status_response(500, "Internal Server Error");
    }
    let held: Vec<Value> = locked(&shared.listed)
        .iter()
        .filter(|row| in_profile(row, profile))
        .cloned()
        .collect();
    let listed: Vec<&Value> = held
        .iter()
        .filter(|row| list::is_archived(row) == only_archived)
        .collect();
    let mut page: Vec<&Value> = listed
        .iter()
        .skip(number("offset", 0))
        .take(number("limit", 20))
        .copied()
        .collect();
    // Hermes backfills every pin into every page, whatever the filter.
    let pins = held
        .iter()
        .filter(|row| list::mark(row) == SessionMark::Pinned && !page.contains(row));
    page.extend(pins.collect::<Vec<_>>());
    let body = json!({"sessions": page, "total": listed.len()});
    http::response(200, "OK", "application/json", body.to_string().as_bytes())
}

fn ticket(shared: &Shared, request: &Request) -> Vec<u8> {
    if !signed_in(request) {
        return http::status_response(401, "Unauthorized");
    }
    let ticket = format!(
        "ticket-{}",
        shared.issued.fetch_add(1, Ordering::Relaxed) + 1
    );
    locked(&shared.tickets).insert(ticket.clone());
    http::response(
        200,
        "OK",
        "application/json",
        json!({"ticket": ticket, "ttl_seconds": 30})
            .to_string()
            .as_bytes(),
    )
}

struct OpenSocket(Arc<Shared>);

impl OpenSocket {
    fn count(shared: Arc<Shared>) -> Self {
        shared.open_sockets.fetch_add(1, Ordering::AcqRel);
        Self(shared)
    }
}

impl Drop for OpenSocket {
    fn drop(&mut self) {
        self.0.open_sockets.fetch_sub(1, Ordering::AcqRel);
    }
}

async fn serve_socket(
    socket: tokio_tungstenite::WebSocketStream<http::Replay<TcpStream>>,
    shared: Arc<Shared>,
) {
    let _open = OpenSocket::count(Arc::clone(&shared));
    let (mut sink, mut stream) = socket.split();
    let (outbound, mut queued) = mpsc::unbounded_channel::<Value>();
    tokio::spawn(async move {
        while let Some(frame) = queued.recv().await {
            if frame.is_null() {
                let _ = sink.close().await;
                return;
            }
            if sink.send(Message::text(frame.to_string())).await.is_err() {
                return;
            }
        }
    });
    *locked(&shared.socket) = Some(outbound.clone());
    let socket = shared.sockets.fetch_add(1, Ordering::AcqRel) + 1;
    let _ = outbound.send(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "gateway.ready", "payload": {}
    }}));
    while let Some(Ok(message)) = stream.next().await {
        let Message::Text(text) = message else {
            continue;
        };
        if shared.silenced.load(Ordering::Acquire) == socket {
            continue;
        }
        let Ok(request) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        let Some(method) = request["method"].as_str() else {
            locked(&shared.replied).push((socket, request.clone()));
            locked(&shared.replies).push(request);
            continue;
        };
        if method == "gateway.ping" {
            let _ = outbound
                .send(json!({"jsonrpc": "2.0", "id": request["id"], "result": {"ok": true}}));
            continue;
        }
        let answer = locked(&shared.answers)
            .get_mut(method)
            .and_then(VecDeque::pop_front);
        if let Some(Behind { mut frames, answer }) = answer {
            locked(&shared.requests).push(request.clone());
            frames.push(match answer {
                Ok(result) => json!({"jsonrpc": "2.0", "id": request["id"], "result": result}),
                Err(error) => json!({"jsonrpc": "2.0", "id": request["id"], "error": error}),
            });
            answer_when_released(&shared, &outbound, method, frames, Vec::new());
            continue;
        }
        let exchange = {
            let mut exchanges = locked(&shared.exchanges);
            let queue = exchanges.get_mut(method);
            match queue {
                Some(queue) if queue.len() > 1 => queue.pop_front(),
                Some(queue) => queue.front().cloned(),
                None => None,
            }
        };
        let id = request["id"].clone();
        locked(&shared.requests).push(request.clone());
        let Some(exchange) = exchange else {
            let _ = outbound.send(json!({"jsonrpc": "2.0", "id": id, "error": {
                "code": -32601, "message": format!("the tape holds no {method}")
            }}));
            continue;
        };
        let mut answered = false;
        let (mut now, mut after) = (Vec::new(), Vec::new());
        for mut frame in exchange.frames {
            let is_answer = frame["id"] == exchange.id && frame.get("method").is_none();
            if is_answer {
                frame["id"] = id.clone();
                answered = true;
            }
            if answered && !is_answer {
                after.push(frame);
            } else {
                now.push(frame);
            }
        }
        answer_when_released(&shared, &outbound, method, now, after);
    }
}

/// Sends an answer and the events behind it, at once or once [`FakeHermes::release`] lets
/// `method` through.
fn answer_when_released(
    shared: &Arc<Shared>,
    outbound: &mpsc::UnboundedSender<Value>,
    method: &str,
    answer: Vec<Value>,
    after: Vec<Value>,
) {
    if !shared.delayed.borrow().contains(method) {
        send_all(outbound, answer);
        deliver(shared, outbound, after);
        return;
    }
    let mut delayed = shared.delayed.subscribe();
    let (shared, outbound, method) = (Arc::clone(shared), outbound.clone(), method.to_string());
    tokio::spawn(async move {
        if delayed
            .wait_for(|delayed| !delayed.contains(&method))
            .await
            .is_err()
        {
            return;
        }
        send_all(&outbound, answer);
        deliver(&shared, &outbound, after);
    });
}

/// Sends the events behind an answer, once nothing holds them back.
fn deliver(shared: &Arc<Shared>, outbound: &mpsc::UnboundedSender<Value>, frames: Vec<Value>) {
    if frames.is_empty() {
        return;
    }
    if !*shared.held.borrow() {
        send_all(outbound, frames);
        return;
    }
    let mut held = shared.held.subscribe();
    let outbound = outbound.clone();
    tokio::spawn(async move {
        if held.wait_for(|held| !*held).await.is_err() {
            return;
        }
        send_all(&outbound, frames);
    });
}

fn send_all(outbound: &mpsc::UnboundedSender<Value>, frames: Vec<Value>) {
    for frame in frames {
        let _ = outbound.send(frame);
    }
}
