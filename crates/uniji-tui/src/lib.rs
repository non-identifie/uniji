//! The Uniji terminal client: a full-screen shell over the Uniji protocol.
//!
//! [`run`] takes the terminal, reaches the instance's own daemon and the
//! [`Backends`] the configuration file declares, and draws until the person
//! leaves. The parts under it stand alone: a [`Shell`] is the
//! state a key changes and a frame draws, [`sessions`] files what the merge
//! reads into the sections of the session list, [`new_session`] is the picker a
//! session's choices are made in, [`transcript::Level`] is how much of each
//! turn the open session's transcript shows, a [`Draft`] is the prompt the
//! composer holds, a [`Reply`] is how a question on the ask card is answered,
//! [`keymap::KEYMAP`] is the one table of chords,
//! [`Capabilities`] is what the terminal answered when asked what it can do,
//! [`Marks`] is the set of marks a row leads with, and a [`Ring`] is what a
//! session that starts to need its reader raises while the terminal's
//! [`Focus`] is elsewhere. The accounts the backends report, and the open
//! session's background work, are each read in a view the palette opens.
//!
//! It draws and nothing else: reaching a daemon and merging backends is
//! `uniji-client`'s, running agents `uniji-daemon`'s, and the command line that
//! opens it `uniji-cli`'s. A [`Shell`] holds no terminal and no connection, so it
//! draws into any Ratatui backend.
//!
//! # Example
//!
//! A [`Shell`] draws into any Ratatui backend, here a buffer of cells:
//!
//! ```
//! use ratatui::Terminal;
//! use ratatui::backend::TestBackend;
//! use uniji_tui::keymap::Action;
//! use uniji_tui::{Capabilities, Shell};
//!
//! let mut shell = Shell::new();
//! shell.run(Action::Palette);
//!
//! let mut terminal = Terminal::new(TestBackend::new(80, 24))?;
//! terminal.draw(|frame| shell.draw(frame, Capabilities::FLOOR))?;
//! let drawn = terminal.backend().to_string();
//! assert!(drawn.contains("Quit"));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! # Stability
//!
//! The Rust API carries no stability promise: a release may change a type, a
//! function or a module. The keymap is provisional.

mod asks;
mod background;
mod calls;
mod capabilities;
mod commands;
mod composer;
mod controls;
mod draw;
mod editor;
pub mod keymap;
mod landing;
mod markdown;
mod marks;
pub mod new_session;
mod page;
mod pager;
mod palette;
mod panes;
mod reading;
pub mod sessions;
mod shell;
mod stage;
mod terminal;
mod text;
mod theme;
mod told;
pub mod transcript;
mod usage;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use crossterm::event::{Event, EventStream, KeyEvent, MouseEventKind};
use futures::StreamExt as _;
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::mpsc;

use uniji_client::backends::{Connectors, Declarations};
use uniji_client::daemon::{Connection, LocalDaemon, Wanted};
use uniji_client::merge::{BackendId, ListState, Merge, Opened, Reach, Refusal, SessionKey};
use uniji_config::{Instance, Notifications};
use uniji_protocol::directory::{DirectoryEntry, DirectoryListing, ListDirectoryRequest};
use uniji_protocol::elicitation::RespondElicitationRequest;
use uniji_protocol::permission::RespondPermissionRequest;
use uniji_protocol::prompt::{
    CancelSessionNotification, ContentBlock, PromptRequest, PromptRequestExt as _,
};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ArchiveSessionRequest, DeleteSessionRequest, ForkSessionRequest, ForkSessionResponse,
    MarkReadRequest, NewSessionResponse, RewindMode, RewindRequest, SetSessionTitleRequest,
    UnarchiveSessionRequest,
};
use uniji_protocol::session_options::SetSessionConfigOptionRequest;

pub use asks::Reply;
pub use capabilities::{Capabilities, Colour, Ground};
pub use commands::{Menu, Offered};
pub use composer::{Completion, Draft, Starting};
pub use draw::FLOOR;
pub use marks::Marks;
pub use palette::Palette;
pub use shell::{NotSteered, Pane, Request, Shell};
pub use told::{Focus, Ring};

use new_session::Start;
use sessions::Reading;
use told::Told;

/// The name the merge holds the instance's own daemon under.
pub const LOCAL: &str = "local";

/// How often the list is read again with nothing changed, so a row's age
/// follows the clock.
const CLOCK: Duration = Duration::from_secs(30);

/// What a backend answered to a request whose answer the shell waits on.
#[derive(Debug)]
enum Answer {
    Started(Start, Result<String, String>),
    Sent(SessionKey, Result<(), String>),
    Steered(SessionKey, Result<(), NotSteered>),
    Cancelled(SessionKey, Result<(), String>),
    Listed(u64, Option<Vec<DirectoryEntry>>),
    Replied(String, Result<(), String>),
    OptionSet(SessionKey, Result<(), String>),
    Rewound(SessionKey, Result<(), String>),
    Forked(SessionKey, Result<String, String>),
}

/// How often it is read while a turn of the open session runs, whose clocks
/// count seconds.
const TICK: Duration = Duration::from_secs(1);

/// How often the thinking ramp steps along the working line.
const BEAT: Duration = Duration::from_millis(120);

/// What a client reaches beside its instance's own daemon.
#[derive(Debug, Default)]
pub struct Backends {
    /// The declared backends, sorted into those connected to and those left out.
    pub declared: Declarations,
    /// The connectors the binary was built with.
    pub connectors: Connectors,
    /// Narrows the session list, and nothing about what is connected to.
    pub narrowed_to: Option<BackendId>,
    /// Where a new session starts when the person picks no backend.
    pub start_on: Option<BackendId>,
}

/// A [`Shell`] and the merge of the backends it reads.
#[derive(Debug)]
pub struct Client {
    shell: Shell,
    merge: Merge,
    narrowed_to: Option<BackendId>,
    answers: mpsc::UnboundedReceiver<Answer>,
    answering: mpsc::UnboundedSender<Answer>,
    /// The session the merge was last asked to open.
    following: Option<SessionKey>,
    /// The unread stamp the read mark was last sent for.
    marked_read: Option<(SessionKey, u64)>,
    told: Told,
    focus: Focus,
    notifications: Notifications,
    rings: Vec<Ring>,
}

impl Client {
    /// A client of `instance`'s daemon alone.
    ///
    /// # Errors
    ///
    /// When the daemon is not reached, for the reasons [`Self::reaching`] gives.
    pub async fn connect(instance: &Instance, wanted: &Wanted) -> Result<Self> {
        Self::reaching(instance, wanted, Backends::default()).await
    }

    /// Reaches `instance`'s daemon over its Unix socket link, starting one when
    /// nothing listens, and merges it as [`LOCAL`] ahead of the backends
    /// `backends` connects to. Those are dialled after this returns: a dial
    /// that fails is a down link, never an error here.
    ///
    /// Each link is dialled again on its own once lost, until a dial is
    /// refused. The daemon is started again only if this call started it; any
    /// other is waited for. No backend is ever asked to shut down.
    ///
    /// # Errors
    ///
    /// When a listening daemon runs other adapters than `wanted` or does not
    /// answer the handshake, when a daemon this call starts does not come up,
    /// or when a backend is declared under the name [`LOCAL`].
    pub async fn reaching(
        instance: &Instance,
        wanted: &Wanted,
        backends: Backends,
    ) -> Result<Self> {
        let Backends {
            declared,
            connectors,
            narrowed_to,
            start_on,
        } = backends;
        let taken = |id: &BackendId| id.0 == LOCAL;
        if declared.reached.iter().any(|backend| taken(&backend.id))
            || declared.left_out.iter().any(|backend| taken(&backend.id))
        {
            bail!(
                "a server is declared as `{LOCAL}`, the name this instance's own daemon is \
                 listed under: declare it under another id"
            );
        }
        let (local, connection) = LocalDaemon::reach(instance, wanted).await?;
        let mut reached = vec![(
            LOCAL.into(),
            Reach::Redialled {
                connected: Some(Box::new(connection)),
                redial: Box::new(move || local.redial()),
            },
        )];
        let connectors = Arc::new(connectors);
        for backend in declared.reached {
            let id = backend.id.clone();
            let redial = connectors.redial(backend, wanted.client.clone());
            reached.push((
                id,
                Reach::Redialled {
                    connected: None,
                    redial,
                },
            ));
        }

        let shell = match std::env::current_dir() {
            Ok(directory) => Shell::launched_in(directory),
            Err(_) => Shell::new(),
        };
        let shell = shell
            .starting_on(start_on)
            .leaving_out(declared.left_out)
            .with_version(wanted.client.version.clone());
        Ok(Self::holding(shell, reached, narrowed_to))
    }

    /// A client of backends already reached, in declared order, each over a
    /// link whose handshake is done.
    ///
    /// Must be called within a Tokio runtime.
    pub fn over(backends: Vec<(BackendId, Connection)>) -> Self {
        let reached = backends
            .into_iter()
            .map(|(id, connection)| (id, Reach::Connected(Box::new(connection))))
            .collect();
        Self::holding(Shell::new(), reached, None)
    }

    fn holding(
        shell: Shell,
        reached: Vec<(BackendId, Reach)>,
        narrowed_to: Option<BackendId>,
    ) -> Self {
        let (answering, answers) = mpsc::unbounded_channel();
        let mut client = Self {
            shell,
            merge: Merge::reaching(reached),
            narrowed_to,
            answers,
            answering,
            following: None,
            marked_read: None,
            told: Told::default(),
            focus: Focus::default(),
            notifications: Notifications::default(),
            rings: Vec::new(),
        };
        client.refresh();
        client
    }

    /// Hands `key` to the shell, and sends the session start and the requests
    /// it asks for.
    pub fn press(&mut self, key: KeyEvent) {
        while let Ok(answer) = self.answers.try_recv() {
            self.answered(answer);
        }
        self.shell.press(key);
        self.follow();
        self.send_requested();
        let Some(start) = self.shell.take_start() else {
            return;
        };
        let answered = self.merge.request(
            &start.backend,
            ClientRequest::NewSession(start.request.clone()),
        );
        let answering = self.answering.clone();
        tokio::spawn(async move {
            let answer = answered
                .await
                .and_then(|result| Ok(serde_json::from_value::<NewSessionResponse>(result)?))
                .map(|made| made.session_id.to_string())
                .map_err(|error| format!("{error:#}"));
            let _ = answering.send(Answer::Started(start, answer));
        });
    }

    /// Hands the shell what the person's editor saved, or why it did not
    /// run, and sends what the draft then asks for.
    pub fn edited(&mut self, saved: Result<String, String>) {
        self.shell.edited(saved);
        self.send_requested();
    }

    /// Hands pasted text to the shell, and sends what it asks for.
    pub fn paste(&mut self, text: &str) {
        self.shell.paste(text);
        self.send_requested();
    }

    /// What a session that starts to need its reader raises from now on.
    pub fn notifying(&mut self, notifications: Notifications) {
        self.notifications = notifications;
    }

    /// Whether the terminal has focus, as it last reported it.
    pub fn focus(&mut self, focus: Focus) {
        self.focus = focus;
    }

    /// What the terminal is to raise for the sessions that started to need
    /// their reader since the last call, each once.
    pub fn take_rings(&mut self) -> Vec<Ring> {
        std::mem::take(&mut self.rings)
    }

    /// What a frame draws.
    pub fn shell(&self) -> &Shell {
        &self.shell
    }

    /// What a key changes. What it opens is asked of the merge by the next
    /// [`Self::changed`] or [`Self::refresh`].
    pub fn shell_mut(&mut self) -> &mut Shell {
        &mut self.shell
    }

    /// Returns once the merge's list, a link, a row or the open transcript has
    /// changed, or a start, a prompt or a directory listing was answered, with
    /// the shell holding the new reading.
    pub async fn changed(&mut self) {
        self.follow();
        tokio::select! {
            () = self.merge.changed() => self.refresh(),
            Some(answer) = self.answers.recv() => self.answered(answer),
        }
    }

    fn answered(&mut self, answer: Answer) {
        self.refresh();
        match answer {
            Answer::Started(start, answer) => self.shell.started(&start, answer),
            Answer::Sent(session, answer) => self.shell.sent(&session, answer),
            Answer::Steered(session, answer) => self.shell.steered(&session, answer),
            Answer::Cancelled(session, answer) => self.shell.cancelled(&session, answer),
            Answer::Listed(token, entries) => self.shell.listed(token, entries),
            Answer::Replied(ask, answer) => self.shell.replied(&ask, answer),
            Answer::OptionSet(session, answer) => self.shell.option_set(&session, answer),
            Answer::Rewound(session, answer) => self.shell.rewound(&session, answer),
            Answer::Forked(session, answer) => self.shell.forked(&session, answer),
        }
        self.read_open();
        self.send_requested();
    }

    /// Hands the shell what the merge reads now, narrowed to one backend when
    /// the client was asked to, and sends a prompt held for a turn that ended.
    pub fn refresh(&mut self) {
        let reading = match &self.narrowed_to {
            Some(backend) => Reading::narrowed(&self.merge, backend),
            None => Reading::of(&self.merge),
        };
        let answered: Vec<BackendId> = self
            .merge
            .backends()
            .into_iter()
            .filter(|backend| matches!(self.merge.list_on(backend), ListState::Loaded(_)))
            .collect();
        let started = self.told.read(reading.rows(), &answered);
        self.rings
            .extend(told::rings(&started, self.focus, self.notifications));
        self.shell.read(reading);
        self.read_open();
        self.send_requested();
    }

    fn read_open(&mut self) {
        self.follow();
        self.shell.read_open(self.merge.opened());
        self.shell.read_asks(self.merge.asks());
        self.shell.read_options(self.merge.options());
        self.shell.read_commands(self.merge.commands());
    }

    /// Asks the merge for the session the shell has open, and tells its
    /// backend once that a person has seen an unread turn end: a transcript
    /// read at the front shows it.
    fn follow(&mut self) {
        let wanted = self.shell.open().map(|row| row.key.clone());
        if wanted != self.following {
            self.merge.open(wanted.as_ref());
            self.following = wanted;
        }
        let read = matches!(self.shell.transcript(), Some(Opened::Loaded(_)))
            && self.shell.front() == Pane::Transcript;
        let seen = self
            .shell
            .open()
            .filter(|_| read)
            .and_then(|row| Some((row.key.clone(), row.info.uniji.unread_since?)));
        if let Some(seen) = seen
            && self.marked_read.as_ref() != Some(&seen)
        {
            let read = ClientRequest::MarkRead(MarkReadRequest {
                session_id: seen.0.id.clone(),
            });
            // The answer is not waited for: the row comes back without its stamp.
            tokio::spawn(self.merge.request(&seen.0.backend, read));
            self.marked_read = Some(seen);
        }
    }

    /// Sends what the shell asked since the last call to each session's
    /// backend. A row's action shows no answer: the change arrives as the
    /// backend's push, and a down link is named under the list's header. A
    /// prompt's and a listing's answers go back to the shell.
    fn send_requested(&mut self) {
        for request in self.shell.take_requests() {
            let (backend, request) = match request {
                Request::Prompt { session, text } => {
                    self.prompt(session, text);
                    continue;
                }
                Request::Steer { session, text } => {
                    self.steer(session, text);
                    continue;
                }
                Request::Cancel(session) => {
                    self.cancel(session);
                    continue;
                }
                Request::List {
                    backend,
                    path,
                    token,
                } => {
                    self.list(&backend, path, token);
                    continue;
                }
                Request::AnswerPermission {
                    session,
                    permission,
                    option,
                } => {
                    let respond =
                        serde_json::from_value::<RespondPermissionRequest>(serde_json::json!({
                            "permissionId": permission,
                            "outcome": {"outcome": "selected", "optionId": option},
                        }));
                    self.reply(
                        &session,
                        permission,
                        respond.map(ClientRequest::RespondPermission),
                    );
                    continue;
                }
                Request::AnswerQuestion {
                    session,
                    question,
                    reply,
                } => {
                    let respond = serde_json::from_value::<RespondElicitationRequest>(
                        serde_json::json!({"elicitationId": question, "response": reply.response()}),
                    );
                    self.reply(
                        &session,
                        question,
                        respond.map(ClientRequest::RespondElicitation),
                    );
                    continue;
                }
                Request::SetOption {
                    session,
                    option,
                    value,
                } => {
                    self.set_option(session, &option, &value);
                    continue;
                }
                Request::Rewind {
                    session,
                    message,
                    mode,
                } => {
                    self.rewind(session, message, mode);
                    continue;
                }
                Request::Fork {
                    session,
                    message,
                    prompt,
                } => {
                    self.fork(session, &message, prompt);
                    continue;
                }
                Request::Rename { session, title } => (
                    session.backend,
                    ClientRequest::SetTitle(SetSessionTitleRequest::new(session.id, title)),
                ),
                Request::Archive(session) => (
                    session.backend,
                    ClientRequest::Archive(ArchiveSessionRequest::new(session.id)),
                ),
                Request::Restore(session) => (
                    session.backend,
                    ClientRequest::Unarchive(UnarchiveSessionRequest::new(session.id)),
                ),
                Request::Delete(session) => (
                    session.backend,
                    ClientRequest::Delete(DeleteSessionRequest::new(session.id)),
                ),
            };
            tokio::spawn(self.merge.request(&backend, request));
        }
    }
}

impl Client {
    /// Sends `text` to `session` as a prompt, and hands a refusal to the shell.
    fn prompt(&self, session: SessionKey, text: String) {
        let prompt = PromptRequest::text(session.id.clone(), text);
        let answered = self
            .merge
            .request(&session.backend, ClientRequest::Prompt(prompt));
        let answering = self.answering.clone();
        tokio::spawn(async move {
            let answer = answered
                .await
                .map(drop)
                .map_err(|error| format!("{error:#}"));
            let _ = answering.send(Answer::Sent(session, answer));
        });
    }

    /// Steers `text` into `session`'s running turn, and hands a refusal to the shell.
    fn steer(&self, session: SessionKey, text: String) {
        let steer = PromptRequest::text(session.id.clone(), text).steering();
        let answered = self
            .merge
            .request(&session.backend, ClientRequest::Prompt(steer));
        let answering = self.answering.clone();
        tokio::spawn(async move {
            let answer = answered
                .await
                .map(drop)
                .map_err(|error| not_steered(&error));
            let _ = answering.send(Answer::Steered(session, answer));
        });
    }

    /// Asks `session`'s backend to stop its turn, and hands a link that could not carry it to
    /// the shell.
    fn cancel(&self, session: SessionKey) {
        let cancel = CancelSessionNotification::new(session.id.clone());
        let sent = self.merge.cancel(&session.backend, cancel);
        let answering = self.answering.clone();
        tokio::spawn(async move {
            let answer = sent.await.map_err(|error| format!("{error:#}"));
            let _ = answering.send(Answer::Cancelled(session, answer));
        });
    }

    /// Lists the directory an `@` path completes from, and hands its entries
    /// to the shell.
    fn list(&self, backend: &BackendId, path: std::path::PathBuf, token: u64) {
        let list = ListDirectoryRequest { path: Some(path) };
        let answered = self
            .merge
            .request(backend, ClientRequest::ListDirectory(list));
        let answering = self.answering.clone();
        tokio::spawn(async move {
            let entries = answered
                .await
                .ok()
                .and_then(|listed| serde_json::from_value::<DirectoryListing>(listed).ok())
                .map(|listing| listing.entries);
            let _ = answering.send(Answer::Listed(token, entries));
        });
    }

    /// Sends the set of one of `session`'s options, and hands what its backend
    /// answers to the shell.
    fn set_option(&self, session: SessionKey, option: &str, value: &str) {
        let set = serde_json::from_value::<SetSessionConfigOptionRequest>(serde_json::json!({
            "sessionId": session.id, "configId": option, "type": "id", "value": value,
        }));
        let answering = self.answering.clone();
        let answered = set.map(|set| {
            self.merge
                .request(&session.backend, ClientRequest::SetConfigOption(set))
        });
        tokio::spawn(async move {
            let answer = match answered {
                Ok(answered) => answered
                    .await
                    .map(drop)
                    .map_err(|error| format!("{error:#}")),
                Err(error) => Err(error.to_string()),
            };
            let _ = answering.send(Answer::OptionSet(session, answer));
        });
    }

    /// Asks `session`'s backend to return it to before the prompt `message`
    /// names, and hands what it answers to the shell. The transcript is read
    /// again on the backend's push, not on this answer.
    fn rewind(&self, session: SessionKey, message: String, mode: RewindMode) {
        let rewind = RewindRequest {
            session_id: session.id.clone(),
            message_id: message,
            mode,
        };
        let answered = self
            .merge
            .request(&session.backend, ClientRequest::Rewind(rewind));
        let answering = self.answering.clone();
        tokio::spawn(async move {
            let answer = answered
                .await
                .map(drop)
                .map_err(|error| format!("{error:#}"));
            let _ = answering.send(Answer::Rewound(session, answer));
        });
    }

    /// Asks `session`'s backend for a fork of it up to before the prompt
    /// `message` names, and hands the new session's id to the shell.
    fn fork(&self, session: SessionKey, message: &str, prompt: Option<String>) {
        let mut fork = ForkSessionRequest::new(session.id.clone()).with_message_id(message);
        if let Some(prompt) = prompt {
            fork = fork.with_prompt(vec![ContentBlock::from(prompt)]);
        }
        let answered = self
            .merge
            .request(&session.backend, ClientRequest::Fork(fork));
        let answering = self.answering.clone();
        tokio::spawn(async move {
            let answer = answered
                .await
                .and_then(|result| Ok(serde_json::from_value::<ForkSessionResponse>(result)?))
                .map(|made| made.session_id.to_string())
                .map_err(|error| format!("{error:#}"));
            let _ = answering.send(Answer::Forked(session, answer));
        });
    }

    /// Sends an ask's answer, and hands what its backend answers to the shell.
    fn reply(&self, session: &SessionKey, ask: String, respond: serde_json::Result<ClientRequest>) {
        let answering = self.answering.clone();
        let answered = respond.map(|respond| self.merge.request(&session.backend, respond));
        tokio::spawn(async move {
            let answer = match answered {
                Ok(answered) => answered
                    .await
                    .map(drop)
                    .map_err(|error| format!("{error:#}")),
                Err(error) => Err(error.to_string()),
            };
            let _ = answering.send(Answer::Replied(ask, answer));
        });
    }
}

fn not_steered(error: &anyhow::Error) -> NotSteered {
    let reason = error
        .downcast_ref::<Refusal>()
        .and_then(|refusal| refusal.reason.as_deref());
    match reason {
        Some("steeringUnsupported") => NotSteered::Unsupported,
        Some("unanswered") => NotSteered::Unanswered(format!("{error:#}")),
        _ => NotSteered::Failed(format!("{error:#}")),
    }
}

/// The signals that end a process, taken so the terminal is given back first.
struct EndSignals {
    interrupt: Signal,
    terminate: Signal,
    hangup: Signal,
}

impl EndSignals {
    fn listen() -> std::io::Result<Self> {
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
            hangup: signal(SignalKind::hangup())?,
        })
    }

    async fn next(&mut self) {
        tokio::select! {
            _ = self.interrupt.recv() => {}
            _ = self.terminate.recv() => {}
            _ = self.hangup.recv() => {}
        }
    }
}

/// Runs the terminal client against `instance`'s daemon and `backends` until
/// the person leaves, starting a daemon when nothing listens, and drawing and
/// telling as `settings` asks. `keep_pin` keeps where the person places the
/// session list for the next run.
///
/// The daemon is reached before the terminal is taken, so a refusal reads as a
/// plain error. The terminal is given back on return, on an error, on a panic
/// and on a signal that ends the process.
///
/// # Errors
///
/// When standard input or output is not a terminal, when the daemon cannot be
/// reached as [`Client::reaching`] says, or when the terminal refuses a read or
/// a write.
pub async fn run(
    instance: &Instance,
    wanted: &Wanted,
    backends: Backends,
    settings: &uniji_config::Terminal,
    keep_pin: &mut dyn FnMut(uniji_config::SessionList) -> Result<()>,
) -> Result<()> {
    terminal::require()?;
    let mut client = Client::reaching(instance, wanted, backends).await?;
    client.notifying(settings.notifications);
    client.shell_mut().pinning(settings.session_list);
    let mut ended = EndSignals::listen().context("listening for signals")?;
    let mut terminal = terminal::Terminal::enter(settings.glyphs).context("taking the terminal")?;
    client.focus(terminal.focus());
    let mut events = EventStream::new();
    let mut beats = tokio::time::interval(BEAT);
    beats.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut ticks = tokio::time::interval(TICK);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    for key in terminal.typed_ahead() {
        client.press(key);
    }

    while !client.shell().quitting() {
        if let Some(draft) = client.shell_mut().take_edit() {
            // The stream's reader would take the editor's keys: it is dropped
            // for as long as the editor has the terminal.
            drop(events);
            let saved = terminal
                .lend(|| editor::edit(&draft, &editor::command()))
                .context("taking the terminal back")?;
            events = EventStream::new();
            client.edited(saved.map_err(|error| error.to_string()));
        }
        if let Some(list) = client.shell_mut().take_pin() {
            let kept = keep_pin(list).map_err(|error| format!("{error:#}"));
            client.shell_mut().pin_kept(kept);
        }
        if let Some(text) = client.shell_mut().take_copy() {
            let reached = terminal.copy(&text).context("writing to the clipboard")?;
            client.shell_mut().copied(text, reached);
        }
        if let Some(text) = client.shell_mut().take_page() {
            drop(events);
            let paged = terminal
                .lend(|| pager::page(&text, &pager::command()))
                .context("taking the terminal back")?;
            events = EventStream::new();
            client
                .shell_mut()
                .paged(paged.map_err(|error| error.to_string()));
        }
        terminal
            .capture_mouse(client.shell().mouse_captured())
            .context("setting mouse capture")?;
        for ring in client.take_rings() {
            terminal.ring(&ring).context("ringing the terminal")?;
        }
        terminal
            .title(&client.shell().window_title())
            .context("titling the window")?;
        let window = terminal.size().context("reading the window's size")?;
        client.shell_mut().resize(window);
        terminal.draw(client.shell()).context("drawing a frame")?;
        let beating = client.shell().beating();
        let ticking = client.shell().ticking();
        tokio::select! {
            event = events.next() => match event {
                Some(Ok(Event::Key(key))) => client.press(key),
                Some(Ok(Event::Paste(text))) => client.paste(&text),
                Some(Ok(Event::FocusGained)) => client.focus(Focus::Focused),
                Some(Ok(Event::FocusLost)) => client.focus(Focus::Unfocused),
                Some(Ok(Event::Mouse(mouse))) => match mouse.kind {
                    MouseEventKind::ScrollUp => client.shell_mut().wheel(true),
                    MouseEventKind::ScrollDown => client.shell_mut().wheel(false),
                    _ => {}
                },
                Some(Ok(_)) => {}
                Some(Err(error)) => return Err(error).context("reading the terminal"),
                None => break,
            },
            () = client.changed() => {}
            _ = ticks.tick(), if ticking => client.refresh(),
            () = tokio::time::sleep(CLOCK), if !ticking => client.refresh(),
            _ = beats.tick(), if beating => client.shell_mut().beat(),
            () = ended.next() => break,
        }
    }
    Ok(())
}
