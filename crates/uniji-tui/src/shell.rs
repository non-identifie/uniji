//! The shell: what the client holds between a key and a frame.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use ratatui::layout::{Rect, Size};
use uniji_client::asks::{Ask, Asks};
use uniji_client::backends::LeftOut;
use uniji_client::merge::{BackendId, MergedSession, Opened, SessionKey};
use uniji_protocol::directory::DirectoryEntry;
use uniji_protocol::entry::v2::AvailableCommand;
use uniji_protocol::entry::{EntryBody, EntryId};
use uniji_protocol::session::{RewindMode, SessionState};
use uniji_protocol::session_options::SessionConfigOption;

use crate::asks::{self, Card, Form, Picked, Reply};
use crate::commands::{self, Menu};
use crate::composer::{self, Chosen, Completion, Draft, Fresh, Said, Starting};
use crate::controls::{self, Chooser, Control};
use crate::draw::FLOOR;
use crate::keymap::{self, Action};
use crate::marks::Marks;
use crate::new_session::{self, NewSession, Opening, Start};
use crate::page::{self, Anchor, Laid, Rest};
use crate::palette::{Outcome, Palette};
use crate::panes;
use crate::reading;
use uniji_protocol::session::TITLE_LIMIT;

use crate::background::{self, Work};
use crate::sessions::{self, Filed, Reading};
use crate::stage::Stage;
use crate::transcript::{self, Kind, Level, Live, Row, Slot};
use crate::usage;

/// What the shell asks a session's backend to do. The row moves when the
/// backend's push says it changed, not when this is asked.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Request {
    /// Give the session this title.
    Rename {
        /// Which session.
        session: SessionKey,
        /// Its new title, trimmed and never blank.
        title: String,
    },
    /// File the session in the archive.
    Archive(SessionKey),
    /// Bring the archived session back to the list.
    Restore(SessionKey),
    /// Remove the archived session from every list.
    Delete(SessionKey),
    /// Send the session a prompt of this text.
    Prompt {
        /// Which session.
        session: SessionKey,
        /// The prompt, never blank.
        text: String,
    },
    /// Put this text into the session's running turn.
    Steer {
        /// Which session.
        session: SessionKey,
        /// The message, never blank.
        text: String,
    },
    /// Stop the session's running turn.
    Cancel(SessionKey),
    /// List a directory an `@` path completes from.
    List {
        /// The backend whose host holds the directory.
        backend: BackendId,
        /// The directory, as an absolute path on that host.
        path: PathBuf,
        /// Names the completion its answer belongs to.
        token: u64,
    },
    /// Answer a permission with one of its options.
    AnswerPermission {
        /// The session it holds.
        session: SessionKey,
        /// The server's id for it.
        permission: String,
        /// The option picked.
        option: String,
    },
    /// Answer a question.
    AnswerQuestion {
        /// The session it holds.
        session: SessionKey,
        /// The server's id for it.
        question: String,
        /// How it is answered.
        reply: Reply,
    },
    /// Set one of the session's options to one of its choices.
    SetOption {
        /// Which session.
        session: SessionKey,
        /// The option's `configId`.
        option: String,
        /// The choice's value.
        value: String,
    },
    /// Return the session to before one of its prompts.
    Rewind {
        /// Which session.
        session: SessionKey,
        /// The prompt's `messageId`.
        message: String,
        /// What is taken back.
        mode: RewindMode,
    },
    /// Make a new session from this one, up to before one of its prompts.
    Fork {
        /// The session forked.
        session: SessionKey,
        /// The prompt's `messageId`.
        message: String,
        /// The fork's first prompt, where its history rides on one.
        prompt: Option<String>,
    },
}

/// What the transcript pane holds.
pub(crate) enum Shown<'a> {
    Session(&'a MergedSession),
    Start(&'a Starting),
    Fresh(&'a Fresh),
    Nothing,
}

/// A prompt sent and not answered yet, drawn under the transcript until the
/// transcript holds more prompts than it did.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Echo {
    text: String,
    prompts_before: usize,
    /// The question it declined, while it waits for the turn to end.
    held: Option<String>,
}

/// Why a message was not steered into its turn.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum NotSteered {
    /// The turn takes no message.
    Unsupported,
    /// The agent may have it.
    Unanswered(String),
    /// Refused, or lost on the way.
    Failed(String),
}

/// The field a session's new title is typed in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Rename {
    session: SessionKey,
    pub(crate) title: String,
}

/// One of the two panes. The one at the front has the keyboard, and is the one
/// drawn where the window does not fit both.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Pane {
    /// The session list.
    #[default]
    List,
    /// The open session's transcript.
    Transcript,
}

/// The client's state, changed by a key or by what the merge reads and drawn by
/// [`Shell::draw`]. It holds no terminal and no connection.
#[derive(Debug, Clone, Default, PartialEq)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "each toggles a view or a mode of its own, independent of the others"
)]
pub struct Shell {
    pub(crate) reading: Reading,
    pub(crate) palette: Option<Palette>,
    pub(crate) search: Option<String>,
    pub(crate) archive: bool,
    selected: Option<SessionKey>,
    open: Option<SessionKey>,
    pub(crate) transcript: Option<Opened>,
    pub(crate) level: Level,
    /// The line the transcript's window starts at, or `None` while it follows
    /// the newest line.
    pub(crate) held_at: Option<Anchor>,
    window: Option<Size>,
    pub(crate) front: Pane,
    /// The list stays beside the transcript wherever the window holds both.
    pub(crate) pinned: bool,
    walk: sessions::Walk,
    pin_to_keep: Option<uniji_config::SessionList>,
    pub(crate) terminal_report: bool,
    /// How far the thinking ramp has passed along the working line.
    pub(crate) beat: usize,
    /// The client's version, which the empty list writes beside the wordmark.
    pub(crate) version: Option<String>,
    /// How far the identity stops have swept across the wordmark, until done.
    pub(crate) sweep: Option<usize>,
    landed: bool,
    pub(crate) rename: Option<Rename>,
    requests: Vec<Request>,
    quitting: bool,
    pub(crate) new_session: Option<NewSession>,
    pub(crate) usage: Option<usage::View>,
    pub(crate) background: Option<background::View>,
    launched_in: Option<PathBuf>,
    start_on: Option<BackendId>,
    left_out: Vec<LeftOut>,
    starts: u64,
    start: Option<Start>,
    pub(crate) drafts: HashMap<SessionKey, Draft>,
    /// The new session's draft, drawn while no session is open.
    pub(crate) fresh: Option<Fresh>,
    /// Most recently pressed first.
    pub(crate) making: Vec<Starting>,
    /// The start the transcript pane draws while no session is open.
    watching: Option<u64>,
    sending: HashMap<SessionKey, Echo>,
    /// The prompt each session sends once its turn has ended.
    queued: HashMap<SessionKey, String>,
    pub(crate) completion: Option<Completion>,
    /// Where the `@` word Escape closed the list of starts.
    dismissed: Option<usize>,
    /// The open session's commands and skills, in the agent's order.
    commands: Vec<AvailableCommand>,
    pub(crate) menu: Option<Menu>,
    /// The draft Escape closed the menu over.
    menu_dismissed: Option<String>,
    lists: u64,
    to_edit: Option<String>,
    pub(crate) find: Option<reading::Find>,
    /// The block the transcript's cursor rests on, or `None` while it rests nowhere.
    pub(crate) cursor: Option<Rest>,
    pub(crate) to_copy: Option<String>,
    pub(crate) to_page: Option<String>,
    /// A block the clipboard did not take, which the pager shows instead.
    pub(crate) offer: Option<String>,
    pub(crate) mouse: bool,
    /// The open session's pending asks, oldest first.
    asks: Vec<Ask>,
    /// The asks answered here, left off the card until they leave.
    answered_here: HashSet<String>,
    forms: HashMap<String, Form>,
    /// The docked ask, and which of its items Tab last chose.
    choosing: Option<(String, usize)>,
    /// What the card says over an ask: why an answer did not go, or was refused.
    card_said: Option<(String, Said)>,
    /// The open session's options, as its backend last sent them.
    pub(crate) options: Vec<SessionConfigOption>,
    pub(crate) chooser: Option<Chooser>,
    /// The fork or the rewind each session's composer holds until Enter.
    pub(crate) staged: HashMap<SessionKey, Stage>,
    /// A fork its backend made and does not list yet, after its source.
    pub(crate) fork_to_show: Option<(SessionKey, SessionKey)>,
}

impl Shell {
    /// A shell that has read nothing yet, with nothing open.
    pub fn new() -> Self {
        Self::default()
    }

    /// A shell whose new session opens in `directory` on the local daemon.
    #[must_use]
    pub fn launched_in(directory: PathBuf) -> Self {
        Self {
            launched_in: Some(directory),
            ..Self::default()
        }
    }

    /// This shell, the empty list writing `version` beside the wordmark.
    #[must_use]
    pub fn with_version(mut self, version: impl Into<String>) -> Self {
        self.version = Some(version.into());
        self
    }

    /// This shell, its new session opening on `backend` once the merge holds it.
    #[must_use]
    pub fn starting_on(mut self, backend: Option<BackendId>) -> Self {
        self.start_on = backend;
        self
    }

    /// This shell, naming `left_out` where it lists the backends.
    #[must_use]
    pub fn leaving_out(mut self, left_out: Vec<LeftOut>) -> Self {
        self.left_out = left_out;
        self
    }

    /// The declared backends the client does not connect to.
    pub fn left_out(&self) -> &[LeftOut] {
        &self.left_out
    }

    /// Takes a key: a chord runs its action wherever the keyboard is, and any
    /// other key goes to the palette or the picker while one is open, else to
    /// the pane at the front. A letter is the composer's draft's with either
    /// pane there.
    pub fn press(&mut self, key: KeyEvent) {
        self.press_key(key);
        self.forget_the_walk_at_the_list();
    }

    fn forget_the_walk_at_the_list(&mut self) {
        if self.front == Pane::List {
            self.walk.forget();
        }
    }

    fn press_key(&mut self, key: KeyEvent) {
        if key.kind != KeyEventKind::Press {
            return;
        }
        if let Some(action) = keymap::action_for(key)
            && (action != Action::NextMode || self.offers(action))
        {
            self.run(action);
            return;
        }
        let offered = self.offered();
        if let Some(palette) = &mut self.palette {
            match palette.press(key, &offered) {
                Outcome::Stay => {}
                Outcome::Close => self.palette = None,
                Outcome::Run(action) => {
                    self.palette = None;
                    self.run(action);
                }
            }
            return;
        }
        if let Some(chooser) = &mut self.chooser {
            match chooser.press(key) {
                controls::Outcome::Stay => {}
                controls::Outcome::Close => self.chooser = None,
                controls::Outcome::Set(option, value) => {
                    self.chooser = None;
                    if let Some(row) = self.open() {
                        let session = row.key.clone();
                        self.requests.push(Request::SetOption {
                            session,
                            option,
                            value,
                        });
                    }
                }
            }
            return;
        }
        if let Some(view) = &mut self.usage {
            let drawn = usage::drawn(self.reading.accounts.as_deref());
            if view.press(key, &drawn, self.reading.now) == usage::Outcome::Close {
                self.usage = None;
            }
            return;
        }
        if let Some(view) = &mut self.background {
            if view.press(key) == background::Outcome::Close {
                self.background = None;
            }
            return;
        }
        if let Some(picker) = &mut self.new_session {
            match picker.press(key) {
                new_session::Outcome::Stay => {}
                new_session::Outcome::Close => self.new_session = None,
                new_session::Outcome::Chosen(chosen) => self.draft_on(*chosen),
            }
            return;
        }
        match self.front {
            Pane::List => self.press_in_the_list(key),
            Pane::Transcript => self.press_in_the_transcript(key),
        }
    }

    fn press_in_the_transcript(&mut self, key: KeyEvent) {
        if self.find.is_some() {
            if self.press_in_the_find(key) {
                return;
            }
        } else if self.press_in_the_composer(key) {
            return;
        }
        if key.code == KeyCode::Esc {
            self.cursor = None;
            return;
        }
        let Some(body) = self.transcript_lines(self.window_area()) else {
            return;
        };
        let lines = self.page(body.width, Marks::Plain);
        let height = usize::from(body.height);
        let bottom = lines.len().saturating_sub(height);
        let top = page::top(&lines, self.held_at, height);
        let page = height.saturating_sub(2).max(1);
        let next = match key.code {
            KeyCode::Up => top.saturating_sub(1),
            KeyCode::Down => top + 1,
            KeyCode::PageUp => top.saturating_sub(page),
            KeyCode::PageDown => top + page,
            KeyCode::Home => 0,
            KeyCode::End => bottom,
            _ => return,
        };
        self.held_at = lines.get(next).filter(|_| next < bottom).map(Anchor::of);
    }

    fn next_waiting(&self) -> Option<SessionKey> {
        self.walk.next(self.open.as_ref(), &self.sections())
    }

    fn swap_panes(&mut self) {
        self.front = match self.front {
            Pane::List if !matches!(self.shown(), Shown::Nothing) => Pane::Transcript,
            _ => Pane::List,
        };
    }

    /// Whether the list stays beside the transcript wherever the window holds both.
    pub fn pinned(&self) -> bool {
        self.pinned
    }

    /// Where the person last placed the list, once, for the file to keep.
    pub fn take_pin(&mut self) -> Option<uniji_config::SessionList> {
        self.pin_to_keep.take()
    }

    /// What keeping the pin came to: a refusal is said under the composer.
    pub fn pin_kept(&mut self, kept: Result<(), String>) {
        let Err(reason) = kept else {
            return;
        };
        if let Some(draft) = self.draft_mut() {
            draft.said = Some(Said {
                words: format!("The pin was not kept for the next run: {reason}"),
                failed: true,
            });
        }
    }

    /// Places the list as the file says, before the first key.
    pub fn pinning(&mut self, list: uniji_config::SessionList) {
        self.pinned = list == uniji_config::SessionList::Pinned;
    }

    fn press_in_the_list(&mut self, key: KeyEvent) {
        if self.rename.is_some() {
            return self.press_in_the_rename(key);
        }
        match key.code {
            KeyCode::Up => return self.step(false),
            KeyCode::Down => return self.step(true),
            KeyCode::Enter => return self.open_selected(),
            KeyCode::Right if !matches!(self.shown(), Shown::Nothing) => {
                self.front = Pane::Transcript;
                return;
            }
            _ => {}
        }
        let typing = key.modifiers.difference(KeyModifiers::SHIFT).is_empty();
        let Some(query) = &mut self.search else {
            if let KeyCode::Char(typed) = key.code
                && typing
            {
                self.write(typed.encode_utf8(&mut [0; 4]));
            }
            return;
        };
        match key.code {
            KeyCode::Esc => self.search = None,
            KeyCode::Backspace => {
                query.pop();
            }
            KeyCode::Char(typed) if typing => query.push(typed),
            _ => {}
        }
    }

    fn press_in_the_rename(&mut self, key: KeyEvent) {
        let Some(rename) = &mut self.rename else {
            return;
        };
        let typing = key.modifiers.difference(KeyModifiers::SHIFT).is_empty();
        match key.code {
            KeyCode::Esc => self.rename = None,
            KeyCode::Enter => {
                let title = rename.title.trim();
                let current = self
                    .reading
                    .rows()
                    .iter()
                    .find(|row| row.key == rename.session)
                    .map(|row| row.info.title.as_str());
                let changed = !title.is_empty() && current.is_some_and(|held| held != title);
                if changed && title.chars().count() > TITLE_LIMIT {
                    return;
                }
                if changed {
                    self.requests.push(Request::Rename {
                        session: rename.session.clone(),
                        title: title.to_string(),
                    });
                }
                self.rename = None;
            }
            KeyCode::Backspace => {
                rename.title.pop();
            }
            KeyCode::Char(typed) if typing && rename.title.chars().count() < TITLE_LIMIT => {
                rename.title.push(typed);
            }
            _ => {}
        }
    }

    /// Runs an action, as its chord and its palette entry both do. A row's
    /// action the selected row is not offered does nothing.
    pub fn run(&mut self, action: Action) {
        self.run_action(action);
        self.forget_the_walk_at_the_list();
    }

    fn run_action(&mut self, action: Action) {
        if !self.offers(action) {
            return;
        }
        let selected = self
            .selected()
            .map(|row| (row.key.clone(), row.info.title.clone()));
        match action {
            Action::Palette => {
                self.palette = match self.palette {
                    Some(_) => None,
                    None => Some(Palette::default()),
                };
            }
            Action::Search => {
                self.rename = None;
                if self.search.is_some() && self.front == Pane::List {
                    self.search = None;
                } else {
                    self.search.get_or_insert_default();
                    self.front = Pane::List;
                }
            }
            Action::Archive => {
                self.archive = !self.archive;
                self.front = Pane::List;
            }
            Action::PinSessions if self.window_area().width >= panes::BESIDE => {
                self.pinned = !self.pinned;
                self.pin_to_keep = Some(if self.pinned {
                    uniji_config::SessionList::Pinned
                } else {
                    uniji_config::SessionList::Drawer
                });
                if self.pinned && !matches!(self.shown(), Shown::Nothing) {
                    self.front = Pane::Transcript;
                }
            }
            Action::Sessions | Action::PinSessions => self.swap_panes(),
            Action::NextWaiting => {
                if let Some(next) = self.next_waiting() {
                    self.walk.visit(next.clone());
                    self.show(next);
                }
            }
            Action::NewSession => {
                self.new_session = Some(NewSession::open(
                    self.reading.backends.clone(),
                    self.opening(),
                ));
            }
            Action::EditDraft => {
                self.to_edit = self.draft_mut().map(|draft| draft.text().to_string());
                self.tidy();
            }
            Action::RecoverStart => self.recover_start(),
            Action::CancelTurn => self.cancel_turn(),
            Action::TakeBackQueued => self.take_back_queued(),
            Action::Level => {
                let top = self.top_line();
                self.level = self.level.next();
                self.held_at = self.held_at.and(top);
            }
            Action::Usage => self.toggle_usage(),
            Action::Background => self.toggle_background(),
            Action::RenameSession => {
                if let Some((session, title)) = selected {
                    self.rename = Some(Rename { session, title });
                    self.front = Pane::List;
                }
            }
            Action::ArchiveSession => self.ask(selected, Request::Archive),
            Action::RestoreSession => self.ask(selected, Request::Restore),
            Action::DeleteSession => self.ask(selected, Request::Delete),
            Action::Mode | Action::Model | Action::ThinkingLevel => {
                self.chooser =
                    Control::of(action).and_then(|control| Chooser::open(control, &self.options));
            }
            Action::NextMode => self.cycle_mode(),
            Action::SearchTranscript => self.toggle_find(),
            Action::BlockAbove => self.step_block(false),
            Action::BlockBelow => self.step_block(true),
            Action::CopyBlock => self.copy_block(),
            Action::Pager => self.page_transcript(),
            Action::Rewind => self.stage_rewind(),
            Action::Fork => self.stage_fork(),
            Action::MouseCapture => self.mouse = !self.mouse,
            Action::TerminalReport => self.terminal_report = !self.terminal_report,
            Action::Quit => self.quitting = true,
        }
    }

    fn toggle_usage(&mut self) {
        self.usage = match self.usage {
            Some(_) => None,
            None => Some(usage::View::default()),
        };
        self.background = None;
    }

    fn toggle_background(&mut self) {
        self.background = match self.background {
            Some(_) => None,
            None => Some(background::View::default()),
        };
        self.usage = None;
    }

    fn cycle_mode(&mut self) {
        let next = Control::Mode.next(&self.options);
        if let (Some((option, value)), Some(row)) = (next, self.open()) {
            let session = row.key.clone();
            self.requests.push(Request::SetOption {
                session,
                option,
                value,
            });
        }
    }

    fn ask(&mut self, selected: Option<(SessionKey, String)>, request: fn(SessionKey) -> Request) {
        if let Some((session, _)) = selected {
            self.requests.push(request(session));
        }
    }

    /// Whether `action` may run now: always for the client's own actions but
    /// *Usage*, offered once a backend reports an account worth drawing, and
    /// *Background work*, once the open session has some to list, and for a
    /// row's only on a selected row its backend still serves, that its backend
    /// lets the action reach, and whose archiving it suits.
    pub fn offers(&self, action: Action) -> bool {
        if action == Action::NextWaiting {
            return self.next_waiting().is_some();
        }
        if action == Action::Usage {
            return !usage::drawn(self.reading.accounts.as_deref()).is_empty();
        }
        if action == Action::Background {
            return !self.work().is_empty();
        }
        if let Some(offered) = self.offers_on_the_prompt(action) {
            return offered;
        }
        let row_action = matches!(
            action,
            Action::RenameSession
                | Action::ArchiveSession
                | Action::RestoreSession
                | Action::DeleteSession
        );
        if action == Action::RecoverStart {
            return self.making.iter().any(|start| start.refused.is_some());
        }
        if action == Action::CancelTurn {
            return self.open().is_some_and(|row| {
                !row.last_known
                    && row.info.status().has_turn()
                    && row.info.uniji.capabilities.cancel.is_some()
            });
        }
        if action == Action::TakeBackQueued {
            return self.queued().is_some();
        }
        if action == Action::NextMode {
            return self.docked().is_none() && self.offers(Action::Mode);
        }
        if let Some(control) = Control::of(action) {
            return self.open().is_some_and(|row| !row.last_known)
                && control.settable(&self.options);
        }
        if !row_action {
            return true;
        }
        let Some(row) = self.selected().filter(|row| !row.last_known) else {
            return false;
        };
        let archived = sessions::archived(&row.info);
        let archivable = self.reading.archivable.contains(&row.key);
        match action {
            Action::ArchiveSession => archivable && !archived,
            Action::RestoreSession => archivable && archived,
            Action::DeleteSession => archived && self.reading.deletable.contains(&row.key),
            _ => true,
        }
    }

    /// The actions [`Self::offers`], in the palette's order.
    pub fn offered(&self) -> Vec<Action> {
        Action::ALL
            .iter()
            .copied()
            .filter(|action| self.offers(*action))
            .collect()
    }

    /// Hands over what the shell asked of the backends since the last call.
    pub fn take_requests(&mut self) -> Vec<Request> {
        std::mem::take(&mut self.requests)
    }

    /// The title typed so far, or `None` while no rename is open.
    pub fn renaming(&self) -> Option<&str> {
        self.rename.as_ref().map(|rename| rename.title.as_str())
    }

    /// Takes what the merge reads now. A session that left the list is no
    /// longer open, nor renamed, and the list comes back to the front.
    pub fn read(&mut self, reading: Reading) {
        if let Some(picker) = &mut self.new_session {
            picker.read(reading.backends.clone());
        }
        self.reading = reading;
        self.show_fork_once_listed();
        if !self.offers(Action::Usage) {
            self.usage = None;
        }
        if self.open.is_some() && self.open().is_none() {
            self.open = None;
            self.transcript = None;
            self.held_at = None;
            self.find = None;
            self.cursor = None;
            self.options.clear();
            self.front = Pane::List;
        }
        self.close_background_with_its_session();
        self.reread_chooser();
        let rows = self.reading.rows();
        if let Some(rename) = &self.rename
            && !rows.iter().any(|row| row.key == rename.session)
        {
            self.rename = None;
        }
        self.release_held();
        self.release_queued();
        let landing = self.landing();
        if landing && !self.landed {
            self.sweep = Some(0);
        }
        self.landed = landing;
    }

    /// Takes what the merge holds open. A transcript of another session than
    /// the one this shell has open is dropped.
    pub fn read_open(&mut self, opened: Option<(SessionKey, Opened)>) {
        self.transcript = opened
            .filter(|(session, _)| Some(session) == self.open.as_ref())
            .map(|(_, transcript)| transcript);
        self.close_background_with_its_session();
    }

    /// The count and a call's end reach the client apart, so the view stays
    /// open through a moment with nothing to list, and closes with its session.
    fn close_background_with_its_session(&mut self) {
        if !matches!(self.transcript, Some(Opened::Loaded(_))) {
            self.background = None;
        }
    }

    /// The open session's background work: its server's count, and the calls
    /// its transcript holds that ran past their turn's end.
    pub(crate) fn work(&self) -> Work {
        let (Some(Opened::Loaded(read)), Some(open)) = (&self.transcript, self.open()) else {
            return Work::default();
        };
        Work::of(read.entries(), open.info.uniji.background.unwrap_or(0))
    }

    /// Whether the background work view is open.
    pub fn showing_background(&self) -> bool {
        self.background.is_some()
    }

    /// `None` until the merge has been asked for the open session.
    pub fn transcript(&self) -> Option<&Opened> {
        self.transcript.as_ref()
    }

    /// How much of each turn is drawn.
    pub fn level(&self) -> Level {
        self.level
    }

    /// True until the reader scrolls away from the newest line, and again once
    /// they reach it.
    pub fn follows(&self) -> bool {
        self.held_at.is_none()
    }

    /// A scroll key counts its page in the size given here.
    pub fn resize(&mut self, window: Size) {
        self.window = Some(window);
    }

    /// Whether something on screen moves: the open session's working line
    /// while its turn runs, or the wordmark's one sweep.
    pub fn beating(&self) -> bool {
        self.turn_beats() || self.sweep.is_some()
    }

    fn turn_beats(&self) -> bool {
        self.live() == Live::Running && matches!(self.transcript, Some(Opened::Loaded(_)))
    }

    /// Steps the thinking ramp along the working line, and the wordmark's sweep.
    pub fn beat(&mut self) {
        if self.turn_beats() {
            self.beat = self.beat.wrapping_add(1);
        }
        self.sweep = self
            .sweep
            .map(|step| step + 1)
            .filter(|step| *step < crate::landing::SWEEP);
    }

    /// Whether a turn of the open session runs, or its background work does,
    /// so its clocks move by the second.
    pub fn ticking(&self) -> bool {
        let runs = self.live() == Live::Running
            || self
                .open()
                .is_some_and(|open| open.info.uniji.background.unwrap_or(0) > 0);
        runs && matches!(self.transcript, Some(Opened::Loaded(_)))
    }

    fn live(&self) -> Live {
        match self.open().map(|row| row.info.status()) {
            Some(SessionState::Running) => Live::Running,
            Some(SessionState::RequiresAction) => Live::Waiting,
            _ => Live::Settled,
        }
    }

    pub(crate) fn window_area(&self) -> Rect {
        let origin = ratatui::layout::Position::ORIGIN;
        Rect::from((origin, self.window.unwrap_or(FLOOR)))
    }

    /// The size the transcript's lines are drawn in, in a window of `window`:
    /// `None` where that window draws the list alone, or is under the floor.
    pub fn transcript_window(&self, window: Size) -> Option<Size> {
        let origin = ratatui::layout::Position::ORIGIN;
        self.transcript_lines(Rect::from((origin, window)))
            .map(Rect::as_size)
    }

    /// Every line of the open transcript at the level in force, laid out for
    /// `width` cells and with no colour: what the window scrolls over.
    pub fn transcript_text(&self, width: u16) -> Vec<String> {
        self.page(width, Marks::Plain)
            .iter()
            .map(|laid| laid.runs.iter().map(|run| run.text.as_str()).collect())
            .collect()
    }

    /// A mark is one cell in either set, so where a line falls is read the
    /// same with the plain marks as with those a frame draws.
    pub(crate) fn page(&self, pane: u16, marks: Marks) -> Vec<Laid> {
        let mut lines = page::lay(&self.rows(self.level), usize::from(pane), marks);
        if self
            .open()
            .is_none_or(|open| open.key.backend.0 != crate::LOCAL)
        {
            for laid in &mut lines {
                laid.link = None;
            }
        }
        lines
    }

    /// The open transcript's rows at `level`, and the prompt sent and not yet
    /// in it.
    pub(crate) fn rows(&self, level: Level) -> Vec<Row> {
        let (Some(Opened::Loaded(read)), Some(open)) = (&self.transcript, self.open()) else {
            return Vec::new();
        };
        let listed = self.reading.rows();
        let title = |id: &str| {
            listed
                .iter()
                .find(|row| row.key.backend == open.key.backend && row.key.id == id)
                .map(|row| row.info.title.clone())
                .filter(|title| !title.is_empty())
        };
        let mut rows = transcript::rows(&transcript::Open {
            entries: read.entries(),
            level,
            live: self.live(),
            now: self.reading.now,
            cwd: open.info.cwd.as_deref(),
            background: open.info.uniji.background.unwrap_or(0),
            title: &title,
        });
        let echo = self
            .sending
            .get(&open.key)
            .filter(|echo| prompts(read.entries()) <= echo.prompts_before);
        if let Some(echo) = echo {
            rows.extend(echoed(&echo.text, !rows.is_empty()));
        }
        rows
    }

    fn top_line(&self) -> Option<Anchor> {
        let body = self.transcript_lines(self.window_area())?;
        let lines = self.page(body.width, Marks::Plain);
        let top = page::top(&lines, self.held_at, usize::from(body.height));
        lines.get(top).map(Anchor::of)
    }

    /// What the merge last read.
    pub fn reading(&self) -> &Reading {
        &self.reading
    }

    /// The sections the list draws, in order: the rows the search keeps, and
    /// the archive only while it is listed.
    pub fn sections(&self) -> Vec<Filed<'_>> {
        sessions::file(
            self.reading.rows(),
            self.search.as_deref().unwrap_or_default(),
            self.archive,
        )
    }

    /// What the search narrows the list to, or `None` while it is closed.
    pub fn query(&self) -> Option<&str> {
        self.search.as_deref()
    }

    /// Whether the archived sessions are listed.
    pub fn archive_listed(&self) -> bool {
        self.archive
    }

    /// The row Enter opens: the one the arrows last moved to while the list
    /// still draws it, else the first drawn.
    pub fn selected(&self) -> Option<&MergedSession> {
        let rows = self.drawn_rows();
        rows.iter()
            .copied()
            .find(|row| Some(&row.key) == self.selected.as_ref())
            .or_else(|| rows.first().copied())
    }

    /// The session whose transcript the other pane holds.
    pub fn open(&self) -> Option<&MergedSession> {
        let open = self.open.as_ref()?;
        self.reading.rows().iter().find(|row| row.key == *open)
    }

    /// Which pane takes the arrows and Enter, and is drawn alone under the
    /// width that fits both.
    pub fn front(&self) -> Pane {
        self.front
    }

    /// `None` while it is closed.
    pub fn palette(&self) -> Option<&Palette> {
        self.palette.as_ref()
    }

    /// Whether the person asked to leave.
    pub fn quitting(&self) -> bool {
        self.quitting
    }

    /// Whether the usage view is open.
    pub fn showing_usage(&self) -> bool {
        self.usage.is_some()
    }

    /// `None` while it is closed.
    pub fn new_session(&self) -> Option<&NewSession> {
        self.new_session.as_ref()
    }

    /// The `session/new` a new session's first prompt asked to send since the
    /// last call.
    pub fn take_start(&mut self) -> Option<Start> {
        self.start.take()
    }

    /// Takes the answer to a start. Once it made a session its row goes, its
    /// first prompt is asked to be sent, and the session opens selected, with
    /// any search cleared, while the pane still draws the start. A refusal
    /// stays on the start's row.
    pub fn started(&mut self, start: &Start, answer: Result<String, String>) {
        let Some(at) = self
            .making
            .iter()
            .position(|held| held.token == start.token)
        else {
            return;
        };
        let id = match answer {
            Ok(id) => id,
            Err(reason) => {
                self.making[at].refused = Some(reason);
                return;
            }
        };
        let made = self.making.remove(at);
        let key = SessionKey {
            backend: made.chosen.backend,
            id,
        };
        self.sending.insert(
            key.clone(),
            Echo {
                text: made.prompt.clone(),
                prompts_before: 0,
                held: None,
            },
        );
        self.requests.push(Request::Prompt {
            session: key.clone(),
            text: made.prompt,
        });
        if self.watching == Some(start.token) && self.open.is_none() {
            self.watching = None;
            self.search = None;
            self.selected = Some(key.clone());
            self.open = Some(key);
        }
    }

    /// Takes the answer to a prompt: a refused one goes back into its
    /// session's draft, ahead of what was typed since, under the reason.
    pub fn sent(&mut self, session: &SessionKey, answer: Result<(), String>) {
        let Some(echo) = self.sending.remove(session) else {
            return;
        };
        if let Err(reason) = answer {
            let draft = self.drafts.entry(session.clone()).or_default();
            draft.give_back(&echo.text);
            draft.said = Some(Said {
                words: format!("Not sent: {reason}"),
                failed: true,
            });
        }
    }

    /// Takes the answer to [`Request::Steer`]. A message refused for a turn
    /// that takes none is queued; any other that did not go comes back into its
    /// session's draft, ahead of what was typed since, under why.
    pub fn steered(&mut self, session: &SessionKey, answer: Result<(), NotSteered>) {
        let Some(echo) = self.sending.remove(session) else {
            return;
        };
        let said = match answer {
            Ok(()) => return,
            Err(NotSteered::Unsupported) => {
                let since = self.queued.remove(session);
                self.queued
                    .insert(session.clone(), joined(echo.text, since));
                self.release_queued();
                return;
            }
            Err(NotSteered::Unanswered(reason)) => format!("Not confirmed: {reason}"),
            Err(NotSteered::Failed(reason)) => format!("Not steered: {reason}"),
        };
        let draft = self.drafts.entry(session.clone()).or_default();
        draft.give_back(&echo.text);
        draft.said = Some(Said {
            words: said,
            failed: true,
        });
    }

    /// Takes the answer to [`Request::Cancel`]: a refusal is said over the
    /// session's draft.
    pub fn cancelled(&mut self, session: &SessionKey, answer: Result<(), String>) {
        if let Err(reason) = answer {
            self.drafts.entry(session.clone()).or_default().said = Some(Said {
                words: format!("Not cancelled: {reason}"),
                failed: true,
            });
        }
    }

    /// The prompt the open session sends once its turn has ended.
    pub fn queued(&self) -> Option<&str> {
        let row = self.open()?;
        self.queued.get(&row.key).map(String::as_str)
    }

    /// Takes the answer to [`Request::List`]: the directory's entries, or
    /// `None` where its backend lists none. The answer to a list the composer
    /// no longer waits on changes nothing.
    pub fn listed(&mut self, token: u64, entries: Option<Vec<DirectoryEntry>>) {
        if let Some(completion) = &mut self.completion
            && completion.token == token
        {
            completion.read(entries);
        }
    }

    /// The draft the person asked to open in their editor since the last call.
    pub fn take_edit(&mut self) -> Option<String> {
        self.to_edit.take()
    }

    /// Takes what the editor saved in place of the draft, or says why the
    /// editor did not run and keeps the draft.
    pub fn edited(&mut self, saved: Result<String, String>) {
        if let Some(draft) = self.draft_mut() {
            match saved {
                Ok(text) => draft.set(text),
                Err(reason) => {
                    draft.said = Some(Said {
                        words: format!("The editor did not run: {reason}"),
                        failed: true,
                    });
                }
            }
        }
        self.tidy();
        self.complete();
    }

    /// Writes pasted text where the keyboard is: whole into the draft, without
    /// its control characters into a field of one line, and nowhere while the
    /// usage view is open.
    pub fn paste(&mut self, text: &str) {
        if self.usage.is_some() {
            return;
        }
        let field = self.palette.is_some()
            || self.chooser.is_some()
            || self.new_session.is_some()
            || self.search_has_the_keyboard()
            || self.find_has_the_keyboard()
            || self.rename_has_the_keyboard();
        if !field {
            return self.write(text);
        }
        for letter in text.chars().filter(|letter| !letter.is_control()) {
            self.press(KeyEvent::new(KeyCode::Char(letter), KeyModifiers::NONE));
        }
    }

    /// The draft the composer holds, or `None` while the pane draws no
    /// composer: with no session open, no new session drafted and no start
    /// drawn.
    pub fn draft(&self) -> Option<Draft> {
        match self.shown() {
            Shown::Session(row) => {
                let mut draft = self.drafts.get(&row.key).cloned().unwrap_or_default();
                if draft.said.is_none() {
                    draft.said = self.staged_says(&row.key);
                }
                Some(draft)
            }
            Shown::Fresh(fresh) => Some(fresh.draft.clone()),
            Shown::Start(_) => Some(Draft::default()),
            Shown::Nothing => None,
        }
    }

    /// What the composer says over the draft it kept.
    pub fn said(&self) -> Option<String> {
        self.draft()
            .and_then(|draft| draft.said.map(|said| said.words))
    }

    /// Whether a prompt sent to the open session still waits on its answer.
    pub fn sending(&self) -> bool {
        self.open()
            .is_some_and(|row| self.sending.contains_key(&row.key))
    }

    /// The paths offered under the `@` word the cursor is in.
    pub fn completion(&self) -> Option<&Completion> {
        self.completion.as_ref()
    }

    /// Takes the commands and skills the merge holds for the open session.
    pub fn read_commands(&mut self, commands: Option<(SessionKey, Vec<AvailableCommand>)>) {
        self.commands = commands
            .filter(|(session, _)| Some(session) == self.open.as_ref())
            .map(|(_, commands)| commands)
            .unwrap_or_default();
        self.offer_commands();
    }

    /// The commands or skills offered under the `/` or `$` word the cursor is in.
    pub fn menu(&self) -> Option<&Menu> {
        self.menu.as_ref()
    }

    fn offer_commands(&mut self) {
        let draft = match self.shown() {
            Shown::Session(row) => self.drafts.get(&row.key).cloned(),
            _ => None,
        };
        let Some(draft) = draft else {
            self.menu = None;
            return;
        };
        if self.menu_dismissed.as_deref() != Some(draft.text()) {
            self.menu_dismissed = None;
        }
        self.menu = commands::offering(
            &draft,
            &self.commands,
            self.menu.as_ref(),
            self.menu_dismissed.as_deref(),
        );
    }

    fn take_command(&mut self) {
        let Some(menu) = self.menu.take() else {
            return;
        };
        if let Some(draft) = self.draft_mut() {
            menu.take(draft);
        }
        self.complete();
    }

    /// The new sessions whose first prompt was sent and that no backend lists
    /// yet, most recently pressed first.
    pub fn starts(&self) -> &[Starting] {
        &self.making
    }

    /// Whether a new session is drafted, its first prompt not sent yet.
    pub fn drafting_a_session(&self) -> bool {
        matches!(self.shown(), Shown::Fresh(_))
    }

    pub(crate) fn shown(&self) -> Shown<'_> {
        if let Some(row) = self.open() {
            return Shown::Session(row);
        }
        let watched = self
            .watching
            .and_then(|token| self.making.iter().find(|start| start.token == token));
        match (watched, &self.fresh) {
            (Some(start), _) => Shown::Start(start),
            (None, Some(fresh)) => Shown::Fresh(fresh),
            (None, None) => Shown::Nothing,
        }
    }

    pub(crate) fn starts_in(&self, section: sessions::Section) -> Vec<&Starting> {
        let refused = match section {
            sessions::Section::NeedsYou => true,
            sessions::Section::Working => false,
            _ => return Vec::new(),
        };
        self.making
            .iter()
            .filter(|start| start.refused.is_some() == refused)
            .collect()
    }

    fn opening(&self) -> Opening {
        Opening {
            launched_in: self.launched_in.clone(),
            start_on: self.start_on.clone(),
            left_out: self.left_out.clone(),
        }
    }

    pub(crate) fn draft_mut(&mut self) -> Option<&mut Draft> {
        match self.shown() {
            Shown::Session(row) => {
                let key = row.key.clone();
                Some(self.drafts.entry(key).or_default())
            }
            Shown::Fresh(_) => self.fresh.as_mut().map(|fresh| &mut fresh.draft),
            Shown::Start(_) | Shown::Nothing => None,
        }
    }

    pub(crate) fn tidy(&mut self) {
        self.drafts.retain(|_, draft| !draft.is_empty());
    }

    fn leave_what_is_shown(&mut self) {
        self.open = None;
        self.transcript = None;
        self.held_at = None;
        self.watching = None;
        self.completion = None;
        self.dismissed = None;
        self.commands.clear();
        self.menu = None;
        self.menu_dismissed = None;
        self.find = None;
        self.cursor = None;
        self.offer = None;
        self.asks.clear();
        self.choosing = None;
        self.card_said = None;
        self.options.clear();
        self.chooser = None;
    }

    fn draft_on(&mut self, chosen: Chosen) {
        let draft = self
            .fresh
            .take()
            .map(|fresh| fresh.draft)
            .unwrap_or_default();
        self.fresh = Some(Fresh { chosen, draft });
        self.new_session = None;
        self.leave_what_is_shown();
        self.front = Pane::Transcript;
    }

    /// A new session's draft on what the picker would open with, where
    /// nothing is drawn to write into.
    fn draft_a_session(&mut self) -> bool {
        if self.fresh.is_none() {
            let mut picker = NewSession::open(self.reading.backends.clone(), self.opening());
            let Some(chosen) = picker.choose() else {
                return false;
            };
            self.fresh = Some(Fresh {
                chosen,
                draft: Draft::default(),
            });
        }
        self.leave_what_is_shown();
        true
    }

    fn recover_start(&mut self) {
        let Some(at) = self.making.iter().position(|start| start.refused.is_some()) else {
            return;
        };
        let start = self.making.remove(at);
        let mut draft = self
            .fresh
            .take()
            .map(|fresh| fresh.draft)
            .unwrap_or_default();
        draft.give_back(&start.prompt);
        draft.said = None;
        self.fresh = Some(Fresh {
            chosen: start.chosen,
            draft,
        });
        self.leave_what_is_shown();
        self.front = Pane::Transcript;
    }

    fn write(&mut self, typed: &str) {
        if self.draft_mut().is_none() && !self.draft_a_session() {
            return;
        }
        self.front = Pane::Transcript;
        if let Some(draft) = self.draft_mut() {
            draft.insert(typed);
        }
        self.complete();
    }

    fn edit(&mut self, change: fn(&mut Draft)) {
        if let Some(draft) = self.draft_mut() {
            change(draft);
        }
        self.tidy();
        self.complete();
    }

    /// Reads the `@` word under the cursor again, and asks for its directory
    /// where the list held does not hold it.
    fn complete(&mut self) {
        self.offer_commands();
        let held = self.completion.take();
        let base = match self.shown() {
            Shown::Session(row) => row
                .info
                .cwd
                .clone()
                .map(|cwd| (row.key.backend.clone(), cwd)),
            Shown::Fresh(fresh) => fresh
                .chosen
                .request
                .cwd
                .clone()
                .map(|cwd| (fresh.chosen.backend.clone(), cwd)),
            Shown::Start(_) | Shown::Nothing => None,
        };
        let (Some((backend, base)), Some(draft)) = (base, self.draft()) else {
            return;
        };
        if !self.reading.browsable.contains(&backend) {
            return;
        }
        if composer::at_word_start(&draft) != self.dismissed {
            self.dismissed = None;
        }
        let next = composer::completing(&draft, &base, held, self.dismissed, self.lists + 1);
        if let Some(completion) = &next
            && completion.token > self.lists
        {
            self.lists = completion.token;
            self.requests.push(Request::List {
                backend,
                path: completion.directory().to_path_buf(),
                token: completion.token,
            });
        }
        self.completion = next;
    }

    fn take_completion(&mut self) {
        let Some(completion) = self.completion.clone() else {
            return;
        };
        if let Some(draft) = self.draft_mut() {
            completion.take(draft);
        }
        self.complete();
    }

    /// The composer's own keys. `false` for a key it has no use for, which is
    /// then the transcript's.
    fn press_in_the_composer(&mut self, key: KeyEvent) -> bool {
        let typing = key.modifiers.difference(KeyModifiers::SHIFT).is_empty();
        let breaks = key
            .modifiers
            .intersects(KeyModifiers::ALT | KeyModifiers::SHIFT);
        let listed = self
            .completion
            .as_ref()
            .is_some_and(|completion| completion.selected().is_some());
        match key.code {
            KeyCode::Char(typed) if typing => self.write(typed.encode_utf8(&mut [0; 4])),
            KeyCode::Char('j' | 'J') if key.modifiers == KeyModifiers::CONTROL => self.write("\n"),
            KeyCode::Enter if breaks => self.write("\n"),
            KeyCode::Enter | KeyCode::Tab if self.menu.is_some() => self.take_command(),
            KeyCode::Enter | KeyCode::Tab if listed => self.take_completion(),
            KeyCode::Tab | KeyCode::BackTab if self.docked().is_some() => {
                self.choose(key.code == KeyCode::Tab);
            }
            KeyCode::Enter if self.chosen().is_some() => self.pick(),
            KeyCode::Enter => self.send(),
            KeyCode::Esc if self.menu.is_some() => {
                self.menu_dismissed = self.draft().map(|draft| draft.text().to_string());
                self.menu = None;
            }
            KeyCode::Esc if self.completion.is_some() => {
                self.dismissed = self.draft().as_ref().and_then(composer::at_word_start);
                self.completion = None;
            }
            KeyCode::Esc if self.chosen().is_some() => self.choosing = None,
            KeyCode::Esc if self.escape_unstages() => self.unstage(),
            KeyCode::Up | KeyCode::Down if self.menu.is_some() => {
                if let Some(menu) = &mut self.menu {
                    menu.step(key.code == KeyCode::Down);
                }
            }
            KeyCode::Up | KeyCode::Down if listed => {
                if let Some(completion) = &mut self.completion {
                    completion.step(key.code == KeyCode::Down);
                }
            }
            KeyCode::Backspace => self.edit(Draft::backspace),
            KeyCode::Delete => self.edit(Draft::delete),
            KeyCode::Left if self.draft().is_none_or(|draft| draft.text().is_empty()) => {
                self.front = Pane::List;
            }
            KeyCode::Left => self.edit(Draft::left),
            KeyCode::Right => self.edit(Draft::right),
            _ => return false,
        }
        true
    }

    fn send(&mut self) {
        self.completion = None;
        self.menu = None;
        if self.send_staged() {
            return;
        }
        if let Some(row) = self.open() {
            return self.send_to(row.key.clone());
        }
        if !matches!(self.shown(), Shown::Fresh(_)) {
            return;
        }
        let Some(fresh) = self.fresh.take_if(|fresh| !fresh.draft.is_blank()) else {
            return;
        };
        self.starts += 1;
        self.start = Some(Start {
            token: self.starts,
            backend: fresh.chosen.backend.clone(),
            request: fresh.chosen.request.clone(),
        });
        self.making.insert(
            0,
            Starting {
                token: self.starts,
                chosen: fresh.chosen,
                prompt: fresh.draft.text().trim().to_string(),
                refused: None,
            },
        );
        self.watching = Some(self.starts);
    }

    fn send_to(&mut self, session: SessionKey) {
        let Some(row) = self.open() else {
            return;
        };
        let in_flight = self.sending.contains_key(&session);
        let question = self
            .unanswered()
            .find(|ask| matches!(ask, Ask::Question(_)))
            .map(Ask::id)
            .filter(|_| !in_flight);
        let running = row.info.status().has_turn();
        let steers = running && row.info.uniji.capabilities.steer.is_some();
        let kept = if row.last_known {
            Some(format!(
                "{} is not reached: send once it is",
                session.backend
            ))
        } else if in_flight {
            Some("The prompt before is still being sent".to_string())
        } else {
            None
        };
        let prompts_before = self.prompts_in(&session);
        let Some(draft) = self
            .drafts
            .get_mut(&session)
            .filter(|draft| !draft.is_blank())
        else {
            return;
        };
        if let Some(words) = kept {
            draft.said = Some(Said {
                words,
                failed: false,
            });
            return;
        }
        let text = draft.take().trim().to_string();
        if let Some(question) = question {
            let words = if steers {
                "The question is declined: the prompt joins the turn"
            } else {
                "The question is declined: the prompt goes once the turn ends"
            };
            draft.said = Some(Said {
                words: words.to_string(),
                failed: false,
            });
            self.held_at = None;
            self.answered_here.insert(question.clone());
            self.sending.insert(
                session.clone(),
                Echo {
                    text,
                    prompts_before,
                    held: Some(question.clone()),
                },
            );
            self.requests.push(Request::AnswerQuestion {
                session,
                question,
                reply: Reply::Decline,
            });
            return;
        }
        self.tidy();
        self.held_at = None;
        if running && !steers {
            let held = self.queued.remove(&session);
            let queued = match held {
                Some(held) => joined(held, Some(text)),
                None => text,
            };
            self.queued.insert(session, queued);
            return;
        }
        self.sending.insert(
            session.clone(),
            Echo {
                text: text.clone(),
                prompts_before,
                held: None,
            },
        );
        self.requests.push(if running {
            Request::Steer { session, text }
        } else {
            Request::Prompt { session, text }
        });
    }

    /// Asks `request` of its session's backend.
    pub(crate) fn request(&mut self, request: Request) {
        self.requests.push(request);
    }

    /// Sends `text` to `session` as a prompt, echoed until its transcript
    /// holds more than `prompts_before` prompts.
    pub(crate) fn prompt(&mut self, session: SessionKey, text: String, prompts_before: usize) {
        self.sending.insert(
            session.clone(),
            Echo {
                text: text.clone(),
                prompts_before,
                held: None,
            },
        );
        self.requests.push(Request::Prompt { session, text });
    }

    /// Whether `session` is the one the transcript pane holds.
    pub(crate) fn has_open(&self, session: &SessionKey) -> bool {
        self.open.as_ref() == Some(session)
    }

    /// Opens `session` in the transcript pane, selected, and brings it to the front.
    pub(crate) fn show(&mut self, session: SessionKey) {
        self.selected = Some(session.clone());
        if self.open.as_ref() != Some(&session) {
            self.leave_what_is_shown();
        }
        self.open = Some(session);
        self.front = Pane::Transcript;
    }

    /// How many prompts `session`'s transcript holds, where it is the one open.
    fn prompts_in(&self, session: &SessionKey) -> usize {
        match &self.transcript {
            Some(Opened::Loaded(read)) if self.open.as_ref() == Some(session) => {
                prompts(read.entries())
            }
            _ => 0,
        }
    }

    /// Whether `session`'s backend is reached and no turn of it runs.
    fn settled(&self, session: &SessionKey) -> bool {
        self.reading
            .rows()
            .iter()
            .any(|row| row.key == *session && !row.last_known && !row.info.status().has_turn())
    }

    /// Whether `session`'s turn runs and takes a message while it does.
    fn steerable(&self, session: &SessionKey) -> bool {
        self.reading.rows().iter().any(|row| {
            row.key == *session
                && !row.last_known
                && row.info.status().has_turn()
                && row.info.uniji.capabilities.steer.is_some()
        })
    }

    /// Sends each prompt held for a turn to end, once its session's has.
    fn release_held(&mut self) {
        let settled: Vec<SessionKey> = self
            .sending
            .iter()
            .filter(|(session, echo)| echo.held.is_some() && self.settled(session))
            .map(|(session, _)| session.clone())
            .collect();
        for session in settled {
            if let Some(echo) = self.sending.get_mut(&session) {
                echo.held = None;
                self.requests.push(Request::Prompt {
                    session,
                    text: echo.text.clone(),
                });
            }
        }
    }

    /// Sends each queued prompt once its session's turn has ended and nothing
    /// it sent before waits on an answer.
    fn release_queued(&mut self) {
        let settled: Vec<SessionKey> = self
            .queued
            .keys()
            .filter(|session| !self.sending.contains_key(*session) && self.settled(session))
            .cloned()
            .collect();
        for session in settled {
            let Some(text) = self.queued.remove(&session) else {
                continue;
            };
            let prompts_before = self.prompts_in(&session);
            self.sending.insert(
                session.clone(),
                Echo {
                    text: text.clone(),
                    prompts_before,
                    held: None,
                },
            );
            self.requests.push(Request::Prompt { session, text });
        }
    }

    /// Asks the open session's backend to stop its turn. What would have gone
    /// once the turn ended comes back into the draft instead, since the person
    /// stopped the turn it waited on.
    fn cancel_turn(&mut self) {
        let Some(session) = self.open().map(|row| row.key.clone()) else {
            return;
        };
        self.requests.push(Request::Cancel(session.clone()));
        self.take_back_queued();
        let held = self
            .sending
            .get(&session)
            .is_some_and(|echo| echo.held.is_some());
        if held && let Some(echo) = self.sending.remove(&session) {
            let draft = self.drafts.entry(session).or_default();
            draft.give_back(&echo.text);
            draft.said = None;
        }
    }

    fn take_back_queued(&mut self) {
        let Some(session) = self.open().map(|row| row.key.clone()) else {
            return;
        };
        if let Some(text) = self.queued.remove(&session) {
            self.drafts.entry(session).or_default().give_back(&text);
        }
    }

    /// Takes the asks the merge holds for the open session. An ask that left
    /// takes what was answered or typed for it along.
    pub fn read_asks(&mut self, asks: Option<(SessionKey, Asks)>) {
        self.asks = asks
            .filter(|(session, _)| Some(session) == self.open.as_ref())
            .map(|(_, asks)| asks.pending().to_vec())
            .unwrap_or_default();
        let pending: HashSet<String> = self.asks.iter().map(Ask::id).collect();
        self.answered_here.retain(|id| pending.contains(id));
        self.forms.retain(|id, _| pending.contains(id));
        if self
            .card_said
            .as_ref()
            .is_some_and(|(id, _)| !pending.contains(id))
        {
            self.card_said = None;
        }
    }

    /// Takes the options the merge holds for the open session. An open
    /// chooser follows them, and closes once its option cannot be set.
    pub fn read_options(&mut self, options: Option<(SessionKey, Vec<SessionConfigOption>)>) {
        self.options = options
            .filter(|(session, _)| Some(session) == self.open.as_ref())
            .map(|(_, options)| options)
            .unwrap_or_default();
        self.reread_chooser();
    }

    fn reread_chooser(&mut self) {
        let Some(chooser) = &self.chooser else {
            return;
        };
        let offered = self.offers(chooser.control.action());
        self.chooser = chooser.reread(&self.options).filter(|_| offered);
    }

    /// The open session's mode, model and thinking level, those it declares,
    /// each named by its current choice.
    pub fn controls(&self) -> Vec<String> {
        self.named_controls()
            .into_iter()
            .map(|named| named.words)
            .collect()
    }

    /// [`Self::controls`], each with the role the footer draws it in.
    pub(crate) fn named_controls(&self) -> Vec<controls::Named> {
        if self.open().is_none() {
            return Vec::new();
        }
        controls::named(&self.options)
    }

    /// Whether a chooser of mode, model or thinking level has the keyboard.
    pub fn choosing(&self) -> bool {
        self.chooser.is_some()
    }

    /// Takes the answer to [`Request::SetOption`]: a refusal is said over its
    /// session's draft. A set that took arrives as the session's options.
    pub fn option_set(&mut self, session: &SessionKey, answer: Result<(), String>) {
        if let Err(reason) = answer {
            self.drafts.entry(session.clone()).or_default().said = Some(Said {
                words: format!("Not set: {reason}"),
                failed: true,
            });
        }
    }

    /// The open session's pending asks, oldest first.
    pub fn asks(&self) -> &[Ask] {
        &self.asks
    }

    fn unanswered(&self) -> impl Iterator<Item = &Ask> {
        self.asks
            .iter()
            .filter(|ask| !self.answered_here.contains(&ask.id()))
    }

    /// The ask the card shows: the oldest one not answered here.
    pub fn docked(&self) -> Option<&Ask> {
        self.open()?;
        self.unanswered().next()
    }

    fn chosen(&self) -> Option<usize> {
        let docked = self.docked()?.id();
        self.choosing
            .as_ref()
            .filter(|(id, _)| *id == docked)
            .map(|(_, at)| *at)
    }

    pub(crate) fn card(&self) -> Option<Card<'_>> {
        let ask = self.docked()?;
        let id = ask.id();
        Some(Card {
            ask,
            form: self.forms.get(&id),
            waiting: self.unanswered().count(),
            choosing: self.chosen(),
            said: self
                .card_said
                .as_ref()
                .filter(|(said, _)| *said == id)
                .map(|(_, said)| (said.words.as_str(), said.failed)),
        })
    }

    fn choose(&mut self, forward: bool) {
        let Some(count) = self.card().map(|card| card.items().len()) else {
            return;
        };
        let Some(id) = self.docked().map(Ask::id).filter(|_| count > 0) else {
            return;
        };
        let next = match (self.chosen(), forward) {
            (None, true) => 0,
            (None, false) => count - 1,
            (Some(at), true) => (at + 1) % count,
            (Some(at), false) => (at + count - 1) % count,
        };
        self.choosing = Some((id, next));
    }

    fn pick(&mut self) {
        let (Some(ask), Some(at), Some(session)) = (
            self.docked().cloned(),
            self.chosen(),
            self.open().map(|row| row.key.clone()),
        ) else {
            return;
        };
        let Some(item) = self.card().and_then(|card| card.items().get(at).copied()) else {
            return;
        };
        let id = ask.id();
        self.card_said = None;
        let reply = match &ask {
            Ask::Permission(asked) => {
                if let Some(option) = asks::option_id(asked, item) {
                    self.answered_here.insert(id.clone());
                    self.choosing = None;
                    self.requests.push(Request::AnswerPermission {
                        session,
                        permission: id,
                        option,
                    });
                }
                return;
            }
            Ask::Question(asked) => {
                let draft = self.draft().map(|draft| draft.text().to_string());
                let form = self.forms.entry(id.clone()).or_default();
                let page = form.shown();
                let picked = form.pick(asked, item, draft.as_deref().unwrap_or_default());
                let turned = form.shown() != page;
                match picked {
                    Picked::Reply(reply) => reply,
                    Picked::Held(words) => {
                        self.card_said = Some((
                            id,
                            Said {
                                words,
                                failed: false,
                            },
                        ));
                        return;
                    }
                    Picked::TookDraft => {
                        if let Some(draft) = self.draft_mut() {
                            draft.take();
                        }
                        self.tidy();
                        self.choosing = None;
                        return;
                    }
                    Picked::Moved => {
                        if turned {
                            self.choosing = None;
                        }
                        return;
                    }
                }
            }
            _ => return,
        };
        self.answered_here.insert(id.clone());
        self.choosing = None;
        self.requests.push(Request::AnswerQuestion {
            session,
            question: id,
            reply,
        });
    }

    /// Takes the answer to an ask's answer: a refused one comes back on the
    /// card, under the reason, and a prompt held behind a refused decline
    /// goes back into its draft. A prompt held behind a decline that went is
    /// steered into the turn, where the turn still runs and takes one.
    pub fn replied(&mut self, ask: &str, answer: Result<(), String>) {
        if answer.is_ok() {
            let declined = self
                .sending
                .iter()
                .find(|(_, echo)| echo.held.as_deref() == Some(ask))
                .map(|(session, _)| session.clone())
                .filter(|session| self.steerable(session));
            if let Some(session) = declined
                && let Some(echo) = self.sending.get_mut(&session)
            {
                echo.held = None;
                self.requests.push(Request::Steer {
                    session,
                    text: echo.text.clone(),
                });
            }
        }
        if let Err(reason) = answer {
            self.answered_here.remove(ask);
            let declined = self
                .sending
                .iter()
                .find(|(_, echo)| echo.held.as_deref() == Some(ask))
                .map(|(session, _)| session.clone());
            if let Some(session) = declined
                && let Some(echo) = self.sending.remove(&session)
            {
                let draft = self.drafts.entry(session).or_default();
                draft.give_back(&echo.text);
                draft.said = None;
            }
            self.card_said = Some((
                ask.to_string(),
                Said {
                    words: format!("Not answered: {reason}"),
                    failed: true,
                },
            ));
        }
    }

    fn drawn_rows(&self) -> Vec<&MergedSession> {
        self.sections()
            .into_iter()
            .flat_map(|filed| filed.rows)
            .collect()
    }

    pub(crate) fn step(&mut self, forward: bool) {
        let rows: Vec<SessionKey> = self
            .drawn_rows()
            .into_iter()
            .map(|row| row.key.clone())
            .collect();
        let Some(here) = self.selected().map(|row| &row.key) else {
            return;
        };
        let at = rows.iter().position(|key| key == here).unwrap_or_default();
        let next = if forward {
            (at + 1).min(rows.len().saturating_sub(1))
        } else {
            at.saturating_sub(1)
        };
        self.selected = rows.get(next).cloned();
    }

    fn open_selected(&mut self) {
        if let Some(key) = self.selected().map(|row| row.key.clone()) {
            self.show(key);
        }
    }
}

/// `first`, then `then` after a blank line where it holds anything.
fn joined(first: String, then: Option<String>) -> String {
    match then {
        Some(then) if !then.trim().is_empty() => format!("{first}\n\n{then}"),
        _ => first,
    }
}

fn prompts(entries: &[uniji_protocol::entry::TranscriptEntry]) -> usize {
    entries
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::UserMessage(_)))
        .count()
}

/// A prompt drawn as the transcript draws one, after every entry it holds.
pub(crate) fn echoed(text: &str, spaced: bool) -> Vec<Row> {
    let row = |slot, kind| Row {
        entry: EntryId::MAX,
        slot,
        kind,
    };
    let mut rows = Vec::new();
    if spaced {
        rows.push(row(Slot::Gap, Kind::Gap));
    }
    rows.push(row(
        Slot::Own,
        Kind::Prompt {
            text: text.to_string(),
            from: None,
        },
    ));
    rows
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(code: KeyCode, modifiers: KeyModifiers) -> KeyEvent {
        KeyEvent::new(code, modifiers)
    }

    #[test]
    fn a_chord_runs_while_the_palette_has_the_keyboard() {
        let mut shell = Shell::new();
        shell.run(Action::Palette);
        shell.press(key(KeyCode::Char('c'), KeyModifiers::CONTROL));
        assert!(shell.quitting());
    }

    #[test]
    fn escape_closes_the_palette_and_runs_nothing() {
        let mut shell = Shell::new();
        shell.run(Action::Palette);
        shell.press(key(KeyCode::Char('q'), KeyModifiers::NONE));
        shell.press(key(KeyCode::Esc, KeyModifiers::NONE));
        assert_eq!(shell, Shell::new());
    }

    #[test]
    fn a_key_with_no_palette_open_changes_nothing() {
        let mut shell = Shell::new();
        shell.press(key(KeyCode::Char('q'), KeyModifiers::NONE));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        shell.press(key(KeyCode::Down, KeyModifiers::NONE));
        assert_eq!(shell, Shell::new());
    }

    #[test]
    fn a_key_release_is_not_a_press() {
        let mut shell = Shell::new();
        shell.press(KeyEvent::new_with_kind(
            KeyCode::Char('c'),
            KeyModifiers::CONTROL,
            KeyEventKind::Release,
        ));
        assert!(!shell.quitting());
    }

    #[test]
    fn the_search_takes_what_is_typed_until_escape_clears_it() {
        let mut shell = Shell::new();
        shell.run(Action::Search);
        for typed in "Fix".chars() {
            shell.press(key(KeyCode::Char(typed), KeyModifiers::SHIFT));
        }
        shell.press(key(KeyCode::Char('x'), KeyModifiers::ALT));
        assert_eq!(shell.query(), Some("Fix"));
        shell.press(key(KeyCode::Backspace, KeyModifiers::NONE));
        assert_eq!(shell.query(), Some("Fi"));

        shell.run(Action::Palette);
        shell.press(key(KeyCode::Char('q'), KeyModifiers::NONE));
        shell.press(key(KeyCode::Esc, KeyModifiers::NONE));
        assert_eq!(shell.query(), Some("Fi"), "the palette had the keyboard");

        shell.press(key(KeyCode::Esc, KeyModifiers::NONE));
        assert_eq!(shell, Shell::new());
    }

    fn row(id: &str, closed: bool, last_known: bool) -> MergedSession {
        let info = serde_json::from_value(serde_json::json!({
            "sessionId": id,
            "title": id,
            "_meta": {"sh.uniji/session": {
                "capabilities": {}, "promptCapabilities": {},
                "agent": "claude",
                "createdAt": 0,
                "state": "idle",
                "lastError": null,
                "archivedAt": closed.then_some(1),
            }},
        }))
        .expect("a row decodes");
        MergedSession {
            key: SessionKey {
                backend: "local".into(),
                id: id.to_string(),
            },
            info,
            last_known,
        }
    }

    fn reading(rows: Vec<MergedSession>, archivable: bool, deletable: bool) -> Reading {
        let keys = |offered: bool| {
            rows.iter()
                .filter(|_| offered)
                .map(|row| row.key.clone())
                .collect()
        };
        Reading {
            archivable: keys(archivable),
            deletable: keys(deletable),
            list: uniji_client::merge::ListState::Loaded(rows),
            ..Reading::default()
        }
    }

    const ROW_ACTIONS: [Action; 4] = [
        Action::RenameSession,
        Action::ArchiveSession,
        Action::RestoreSession,
        Action::DeleteSession,
    ];

    fn row_actions(shell: &Shell) -> Vec<Action> {
        ROW_ACTIONS
            .into_iter()
            .filter(|action| shell.offers(*action))
            .collect()
    }

    #[test]
    fn a_refused_set_is_said_over_the_draft() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("set", false, false)], false, false));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        let open = shell.open().expect("a session is open").key.clone();
        shell.option_set(&open, Ok(()));
        assert_eq!(shell.said(), None);
        shell.option_set(&open, Err("the agent offers no ultra".to_string()));
        assert_eq!(
            shell.said().as_deref(),
            Some("Not set: the agent offers no ultra")
        );
    }

    #[test]
    fn a_refused_answer_comes_back_on_the_card() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("asking", false, false)], false, false));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        let open = shell.open().expect("a session is open").key.clone();
        let read = uniji_client::transcript::Transcript::default();
        let pending = serde_json::json!({"pendingPermissions": [{
            "sessionId": "asking", "permissionId": "p-1", "title": "Write src/main.rs",
            "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}],
        }]});
        shell.read_open(Some((open.clone(), Opened::Loaded(read.clone().into()))));
        shell.read_asks(Some((
            open.clone(),
            Asks::opened("asking", &pending, &read),
        )));

        shell.press(key(KeyCode::Tab, KeyModifiers::NONE));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        assert_eq!(
            shell.take_requests(),
            [Request::AnswerPermission {
                session: open.clone(),
                permission: "p-1".to_string(),
                option: "allow".to_string(),
            }]
        );
        assert_eq!(shell.docked(), None);

        shell.replied("p-1", Err("the link to local is down".to_string()));
        assert_eq!(shell.docked().map(Ask::id).as_deref(), Some("p-1"));
        assert_eq!(
            shell.card().and_then(|card| card.said),
            Some(("Not answered: the link to local is down", true))
        );

        shell.read_asks(Some((open, Asks::default())));
        assert_eq!(shell.docked(), None, "a resolved ask leaves");
        assert_eq!(shell.card_said, None);
    }

    #[test]
    fn a_refused_decline_gives_the_prompt_back() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("asking", false, false)], false, false));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        let open = shell.open().expect("a session is open").key.clone();
        let read = uniji_client::transcript::Transcript::default();
        let pending = serde_json::json!({"pendingElicitations": [{
            "sessionId": "asking", "elicitationId": "q-1", "mode": "form",
            "message": "Which store?",
            "requestedSchema": {"type": "object", "properties": {}},
        }]});
        shell.read_open(Some((open.clone(), Opened::Loaded(read.clone().into()))));
        shell.read_asks(Some((
            open.clone(),
            Asks::opened("asking", &pending, &read),
        )));
        for typed in "Use SQLite".chars() {
            shell.press(key(KeyCode::Char(typed), KeyModifiers::NONE));
        }
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        assert!(shell.sending());
        assert_eq!(shell.docked(), None);

        shell.replied("q-1", Err("the link to local is down".to_string()));
        assert!(!shell.sending(), "nothing is held behind the decline");
        assert_eq!(shell.said(), None);
        assert_eq!(
            shell
                .draft()
                .map(|draft| draft.text().to_string())
                .as_deref(),
            Some("Use SQLite")
        );
        assert_eq!(shell.docked().map(Ask::id).as_deref(), Some("q-1"));
        shell.take_requests();
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        assert!(
            matches!(
                shell.take_requests().as_slice(),
                [Request::AnswerQuestion {
                    reply: Reply::Decline,
                    ..
                }]
            ),
            "the send declines it again"
        );
    }

    #[test]
    fn the_card_and_the_transcripts_reading_keep_their_own_keys() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("asking", false, false)], false, false));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        let open = shell.open().expect("a session is open").key.clone();
        let read = uniji_client::transcript::Transcript::opened(&serde_json::json!({
            "seq": 1, "state": "idle", "pendingPermissions": [], "pendingElicitations": [],
            "transcript": [{"id": 1, "turn": 0, "recordedAt": 0, "updatedAt": 0, "body": {
                "sessionUpdate": "user_message", "messageId": "m1",
                "content": [{"type": "text", "text": "Write the parser"}],
            }}],
        }))
        .expect("a transcript");
        let pending = serde_json::json!({"pendingPermissions": [{
            "sessionId": "asking", "permissionId": "p-1", "title": "Write src/main.rs",
            "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}],
        }]});
        shell.read_open(Some((open.clone(), Opened::Loaded(read.clone().into()))));
        shell.read_asks(Some((open, Asks::opened("asking", &pending, &read))));

        shell.run(Action::BlockAbove);
        assert!(shell.cursor.is_some(), "the transcript's cursor rests");
        shell.press(key(KeyCode::Tab, KeyModifiers::NONE));
        assert_eq!(shell.chosen(), Some(0));
        assert!(shell.cursor.is_some(), "Tab is the card's alone");
        shell.press(key(KeyCode::Esc, KeyModifiers::NONE));
        assert_eq!(shell.chosen(), None, "Escape puts the choice down first");
        assert!(shell.cursor.is_some());
        shell.press(key(KeyCode::Esc, KeyModifiers::NONE));
        assert_eq!(shell.cursor, None, "then it is the cursor's");

        shell.run(Action::SearchTranscript);
        shell.press(key(KeyCode::Tab, KeyModifiers::NONE));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        assert_eq!(shell.chosen(), None, "the search keeps its keys");
        assert_eq!(shell.take_requests(), []);
        shell.press(key(KeyCode::Esc, KeyModifiers::NONE));
        shell.press(key(KeyCode::Tab, KeyModifiers::NONE));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        assert!(matches!(
            shell.take_requests().as_slice(),
            [Request::AnswerPermission { .. }]
        ));
    }

    #[test]
    fn a_rows_actions_are_offered_where_they_apply() {
        let mut shell = Shell::new();
        assert_eq!(row_actions(&shell), [], "no row is selected");
        assert!(shell.offered().contains(&Action::Quit));

        shell.read(reading(vec![row("active", false, false)], true, true));
        assert_eq!(
            row_actions(&shell),
            [Action::RenameSession, Action::ArchiveSession]
        );

        shell.read(reading(vec![row("archived", true, false)], true, true));
        shell.run(Action::Archive);
        assert_eq!(
            row_actions(&shell),
            [
                Action::RenameSession,
                Action::RestoreSession,
                Action::DeleteSession
            ]
        );

        shell.read(reading(vec![row("archived", true, false)], false, false));
        assert_eq!(row_actions(&shell), [Action::RenameSession]);

        shell.read(reading(vec![row("archived", true, true)], true, true));
        assert_eq!(row_actions(&shell), [], "its link is down");
        shell.run(Action::RenameSession);
        shell.run(Action::DeleteSession);
        assert_eq!(shell.renaming(), None);
        assert_eq!(shell.take_requests(), []);
    }

    #[test]
    fn a_rows_action_asks_its_backend() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("active", false, false)], true, true));
        let session = shell.selected().map(|row| row.key.clone()).expect("a row");
        shell.run(Action::ArchiveSession);
        assert_eq!(shell.take_requests(), [Request::Archive(session.clone())]);
        assert_eq!(shell.take_requests(), [], "handed over once");

        shell.read(reading(vec![row("active", true, false)], true, true));
        shell.run(Action::Archive);
        shell.run(Action::RestoreSession);
        shell.run(Action::DeleteSession);
        assert_eq!(
            shell.take_requests(),
            [Request::Restore(session.clone()), Request::Delete(session)]
        );
    }

    #[test]
    fn the_rename_field_sends_a_changed_title_on_enter() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("draft", false, false)], false, false));
        let session = shell.selected().map(|row| row.key.clone()).expect("a row");

        shell.run(Action::RenameSession);
        assert_eq!(shell.renaming(), Some("draft"));
        shell.press(key(KeyCode::Down, KeyModifiers::NONE));
        shell.press(key(KeyCode::Esc, KeyModifiers::NONE));
        assert_eq!(shell.renaming(), None);
        assert_eq!(shell.take_requests(), []);

        shell.run(Action::RenameSession);
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        assert_eq!(shell.take_requests(), [], "an unchanged title is not sent");

        shell.run(Action::RenameSession);
        for _ in 0.."draft".len() {
            shell.press(key(KeyCode::Backspace, KeyModifiers::NONE));
        }
        shell.press(key(KeyCode::Char(' '), KeyModifiers::NONE));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        assert_eq!(shell.take_requests(), [], "a blank title is not sent");

        shell.run(Action::RenameSession);
        for typed in " Plan ".chars() {
            shell.press(key(KeyCode::Char(typed), KeyModifiers::SHIFT));
        }
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        assert_eq!(shell.renaming(), None);
        assert_eq!(
            shell.take_requests(),
            [Request::Rename {
                session,
                title: "draft Plan".to_string()
            }]
        );
    }

    #[test]
    fn the_rename_field_holds_no_more_than_a_backend_takes() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("draft", false, false)], false, false));
        shell.run(Action::RenameSession);
        for _ in 0..TITLE_LIMIT {
            shell.press(key(KeyCode::Char('x'), KeyModifiers::NONE));
        }
        assert_eq!(
            shell.renaming().map(|title| title.chars().count()),
            Some(TITLE_LIMIT),
            "typing stops at the limit"
        );
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        let session = shell.selected().map(|row| row.key.clone()).expect("a row");
        assert_eq!(
            shell.take_requests(),
            [Request::Rename {
                session,
                title: "draft"
                    .chars()
                    .chain("x".repeat(TITLE_LIMIT - 5).chars())
                    .collect()
            }]
        );
    }

    #[test]
    fn search_takes_the_keyboard_from_the_rename_field() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("draft", false, false)], false, false));
        shell.run(Action::RenameSession);
        shell.run(Action::Search);
        assert_eq!(shell.renaming(), None);
        shell.press(key(KeyCode::Char('d'), KeyModifiers::NONE));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        assert_eq!(shell.query(), Some("d"));
        assert_eq!(shell.take_requests(), []);
    }

    #[test]
    fn the_rename_field_closes_when_its_row_leaves() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("draft", false, false)], false, false));
        shell.run(Action::RenameSession);
        shell.read(reading(vec![row("draft", false, false)], false, false));
        assert_eq!(shell.renaming(), Some("draft"));
        shell.read(reading(vec![row("other", false, false)], false, false));
        assert_eq!(shell.renaming(), None);
    }

    #[test]
    fn a_new_session_never_waits_for_a_start() {
        use uniji_protocol::initialize::AdvertisedAgent;

        let mut shell = Shell::launched_in("/work".into());
        shell.read(Reading {
            backends: vec![new_session::Backend {
                id: crate::LOCAL.into(),
                adapters: vec![AdvertisedAgent::new("claude", "claude-acp")],
                worktree: false,
                home: None,
                default_cwd: None,
            }],
            ..Reading::default()
        });
        let enter = key(KeyCode::Enter, KeyModifiers::NONE);
        let write = |shell: &mut Shell, text: &str| {
            for typed in text.chars() {
                shell.press(key(KeyCode::Char(typed), KeyModifiers::NONE));
            }
        };

        shell.run(Action::NewSession);
        shell.press(enter);
        assert!(shell.new_session().is_none(), "the choices are made");
        assert!(shell.drafting_a_session());
        assert_eq!(shell.front(), Pane::Transcript);
        assert_eq!(shell.take_start(), None, "nothing starts before a prompt");
        shell.press(enter);
        assert_eq!(shell.take_start(), None, "nor on a blank one");

        write(&mut shell, "first");
        shell.press(enter);
        let first = shell.take_start().expect("a start");
        assert!(!shell.drafting_a_session(), "the draft's slot is free");
        let [start] = shell.starts() else {
            panic!("one start: {:?}", shell.starts());
        };
        assert_eq!(start.words(), "starting · first");

        shell.run(Action::NewSession);
        assert!(
            shell.new_session().is_some(),
            "the picker waits on no start"
        );
        shell.press(enter);
        assert!(shell.drafting_a_session());
        shell.started(&first, Ok("made".to_string()));
        assert_eq!(shell.starts(), []);
        assert_eq!(
            shell.take_requests(),
            [Request::Prompt {
                session: SessionKey {
                    backend: crate::LOCAL.into(),
                    id: "made".to_string(),
                },
                text: "first".to_string(),
            }]
        );
        assert!(
            shell.drafting_a_session(),
            "a start the pane no longer draws opens nothing"
        );

        write(&mut shell, "second");
        shell.press(enter);
        let second = shell.take_start().expect("a second start");
        assert_ne!(second.token, first.token);
        assert!(!shell.offers(Action::RecoverStart));
        shell.started(&second, Err("refused".to_string()));
        let [start] = shell.starts() else {
            panic!("one start: {:?}", shell.starts());
        };
        assert_eq!(start.words(), "not started · refused");
        assert_eq!(shell.take_requests(), [], "no prompt without a session");

        write(&mut shell, "since");
        shell.run(Action::RecoverStart);
        assert_eq!(shell.starts(), []);
        assert_eq!(
            shell.draft().map(|draft| draft.text().to_string()),
            Some("second\n\nsince".to_string())
        );
    }

    fn write(shell: &mut Shell, text: &str) {
        for typed in text.chars() {
            shell.press(key(KeyCode::Char(typed), KeyModifiers::NONE));
        }
    }

    fn drafted(shell: &Shell) -> Option<String> {
        shell.draft().map(|draft| draft.text().to_string())
    }

    #[test]
    fn a_draft_stays_with_its_session() {
        let enter = key(KeyCode::Enter, KeyModifiers::NONE);
        let mut shell = Shell::new();
        write(&mut shell, "lost");
        assert_eq!(drafted(&shell), None, "nothing is drawn to write into");
        assert_eq!(shell, Shell::new());

        let rows = vec![row("a", false, false), row("b", false, false)];
        shell.read(reading(rows, false, false));
        shell.press(enter);
        write(&mut shell, "for a");
        assert_eq!(shell.front(), Pane::Transcript);

        shell.run(Action::Sessions);
        shell.press(key(KeyCode::Down, KeyModifiers::NONE));
        shell.press(enter);
        assert_eq!(drafted(&shell).as_deref(), Some(""), "b has its own");
        write(&mut shell, "for b");

        shell.run(Action::Sessions);
        shell.press(key(KeyCode::Up, KeyModifiers::NONE));
        shell.press(enter);
        assert_eq!(drafted(&shell).as_deref(), Some("for a"));
        for _ in 0.."for a".len() {
            shell.press(key(KeyCode::Backspace, KeyModifiers::NONE));
        }
        shell.run(Action::Sessions);
        shell.press(key(KeyCode::Down, KeyModifiers::NONE));
        shell.press(enter);
        assert_eq!(drafted(&shell).as_deref(), Some("for b"));
        assert_eq!(shell.take_requests(), [], "Enter in the list sends nothing");
    }

    #[test]
    fn the_editor_gives_back_the_draft_or_says_why() {
        let mut shell = Shell::new();
        shell.run(Action::EditDraft);
        assert_eq!(shell.take_edit(), None, "no composer is drawn");

        shell.read(reading(vec![row("a", false, false)], false, false));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        write(&mut shell, "fix");
        shell.press(key(KeyCode::Char('g'), KeyModifiers::CONTROL));
        assert_eq!(shell.take_edit().as_deref(), Some("fix"));
        assert_eq!(shell.take_edit(), None, "handed over once");

        shell.edited(Ok("fix the parser\nand the docs".to_string()));
        assert_eq!(
            drafted(&shell).as_deref(),
            Some("fix the parser\nand the docs")
        );
        write(&mut shell, "!");
        assert_eq!(
            drafted(&shell).as_deref(),
            Some("fix the parser\nand the docs!"),
            "the cursor is at the draft's end"
        );

        shell.edited(Err("vi ended with exit status: 1".to_string()));
        assert_eq!(
            shell.said().as_deref(),
            Some("The editor did not run: vi ended with exit status: 1")
        );
        assert_eq!(
            drafted(&shell).as_deref(),
            Some("fix the parser\nand the docs!")
        );
    }

    #[test]
    fn pasted_text_goes_where_the_keyboard_is() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("a", false, false)], false, false));
        shell.run(Action::Search);
        shell.paste("a\nb");
        assert_eq!(shell.query(), Some("ab"), "a field of one line");
        shell.run(Action::Search);

        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        shell.paste("one\r\ntwo\rthree");
        assert_eq!(drafted(&shell).as_deref(), Some("one\ntwo\nthree"));
        assert_eq!(shell.take_requests(), [], "a pasted line end sends nothing");
    }

    /// The open session `turn`, its turn in `status` and serving `capabilities`.
    fn open_turn(status: &str, capabilities: &serde_json::Value) -> (Shell, SessionKey) {
        let mut turn = row("turn", false, false);
        turn.info.uniji.state =
            serde_json::from_value(serde_json::json!(status)).expect("a status");
        turn.info.uniji.capabilities =
            serde_json::from_value(capabilities.clone()).expect("capabilities");
        let mut shell = Shell::new();
        shell.read(reading(vec![turn], false, false));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        let open = shell.open().expect("a session is open").key.clone();
        (shell, open)
    }

    fn settle(shell: &mut Shell) {
        shell.read(reading(vec![row("turn", false, false)], false, false));
    }

    #[test]
    fn a_steer_that_did_not_go_is_queued_or_given_back() {
        let enter = key(KeyCode::Enter, KeyModifiers::NONE);
        let steering = serde_json::json!({"steer": {}, "cancel": {}});
        let (mut shell, open) = open_turn("running", &steering);
        let steer = |text: &str| Request::Steer {
            session: open.clone(),
            text: text.to_string(),
        };

        write(&mut shell, "also");
        shell.press(enter);
        assert_eq!(shell.take_requests(), [steer("also")]);
        assert!(shell.sending());
        shell.steered(&open, Err(NotSteered::Unsupported));
        assert_eq!(
            shell.queued(),
            Some("also"),
            "the turn still reads as running"
        );
        assert_eq!(shell.take_requests(), []);
        settle(&mut shell);
        assert_eq!(
            shell.take_requests(),
            [Request::Prompt {
                session: open.clone(),
                text: "also".to_string(),
            }],
            "sent once the turn has ended"
        );
        assert_eq!(shell.queued(), None);
        shell.sent(&open, Ok(()));

        let (mut shell, open) = open_turn("running", &steering);
        write(&mut shell, "again");
        shell.press(enter);
        shell.take_requests();
        let refused = NotSteered::Failed("the agent is gone".to_string());
        shell.steered(&open, Err(refused));
        assert!(!shell.sending());
        assert_eq!(drafted(&shell).as_deref(), Some("again"));
        assert_eq!(
            shell.said().as_deref(),
            Some("Not steered: the agent is gone")
        );

        shell.press(enter);
        assert_eq!(shell.take_requests(), [steer("again")]);
        let unanswered = NotSteered::Unanswered("nobody answered".to_string());
        shell.steered(&open, Err(unanswered));
        assert_eq!(drafted(&shell).as_deref(), Some("again"));
        assert_eq!(
            shell.said().as_deref(),
            Some("Not confirmed: nobody answered")
        );
        settle(&mut shell);
        assert_eq!(shell.take_requests(), [], "the agent may have it");
    }

    #[test]
    fn a_steer_left_pending_by_a_stop_is_the_servers_to_run() {
        let enter = key(KeyCode::Enter, KeyModifiers::NONE);
        let steering = serde_json::json!({"steer": {}, "cancel": {}});
        let (mut shell, open) = open_turn("running", &steering);

        write(&mut shell, "late");
        shell.press(enter);
        shell.run(Action::CancelTurn);
        assert_eq!(
            shell.take_requests(),
            [
                Request::Steer {
                    session: open.clone(),
                    text: "late".to_string(),
                },
                Request::Cancel(open.clone()),
            ]
        );
        settle(&mut shell);
        assert_eq!(drafted(&shell).as_deref(), Some(""), "nothing comes back");
        assert_eq!(shell.take_requests(), [], "and nothing is sent again");

        shell.steered(&open, Ok(()));
        assert!(!shell.sending());
        assert_eq!(drafted(&shell).as_deref(), Some(""));
        assert_eq!(shell.queued(), None);
        assert_eq!(shell.said(), None);
    }

    #[test]
    fn a_declined_questions_reply_is_steered_where_the_turn_takes_one() {
        let steering = serde_json::json!({"steer": {}, "cancel": {}});
        let (mut shell, open) = open_turn("requires_action", &steering);
        let read = uniji_client::transcript::Transcript::default();
        let pending = serde_json::json!({"pendingElicitations": [{
            "sessionId": "turn", "elicitationId": "q-1", "mode": "form",
            "message": "Which store?",
            "requestedSchema": {"type": "object", "properties": {}},
        }]});
        shell.read_open(Some((open.clone(), Opened::Loaded(read.clone().into()))));
        shell.read_asks(Some((open.clone(), Asks::opened("turn", &pending, &read))));

        write(&mut shell, "Use SQLite");
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        assert!(matches!(
            shell.take_requests().as_slice(),
            [Request::AnswerQuestion {
                reply: Reply::Decline,
                ..
            }]
        ));
        assert_eq!(
            shell.said().as_deref(),
            Some("The question is declined: the prompt joins the turn")
        );
        shell.replied("q-1", Ok(()));
        assert_eq!(
            shell.take_requests(),
            [Request::Steer {
                session: open,
                text: "Use SQLite".to_string(),
            }],
            "steered once the decline went"
        );
        settle(&mut shell);
        assert_eq!(shell.take_requests(), [], "and not sent again at the end");
    }

    #[test]
    fn a_cancel_is_offered_on_a_turn_that_takes_one_and_gives_back_what_waited() {
        let (shell, _) = open_turn("idle", &serde_json::json!({"cancel": {}}));
        assert!(!shell.offers(Action::CancelTurn), "no turn runs");
        let (shell, _) = open_turn("running", &serde_json::json!({}));
        assert!(!shell.offers(Action::CancelTurn), "it serves no cancel");

        let (mut shell, open) = open_turn("requires_action", &serde_json::json!({"cancel": {}}));
        assert!(shell.offers(Action::CancelTurn));
        let read = uniji_client::transcript::Transcript::default();
        let pending = serde_json::json!({"pendingElicitations": [{
            "sessionId": "turn", "elicitationId": "q-1", "mode": "form",
            "message": "Which store?",
            "requestedSchema": {"type": "object", "properties": {}},
        }]});
        shell.read_open(Some((open.clone(), Opened::Loaded(read.clone().into()))));
        shell.read_asks(Some((open.clone(), Asks::opened("turn", &pending, &read))));
        write(&mut shell, "Use SQLite");
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        shell.take_requests();
        assert!(shell.sending(), "held for the turn to end");

        write(&mut shell, "and then");
        shell.run(Action::CancelTurn);
        assert_eq!(shell.take_requests(), [Request::Cancel(open.clone())]);
        assert!(!shell.sending(), "nothing waits on the turn it stopped");
        assert_eq!(drafted(&shell).as_deref(), Some("Use SQLite\n\nand then"));
        assert_eq!(shell.said(), None);
        settle(&mut shell);
        assert_eq!(shell.take_requests(), []);

        shell.cancelled(&open, Err("the agent is gone".to_string()));
        assert_eq!(
            shell.said().as_deref(),
            Some("Not cancelled: the agent is gone")
        );
    }

    #[test]
    fn the_transcript_comes_to_the_front_only_once_a_session_is_open() {
        let mut shell = Shell::new();
        shell.run(Action::Sessions);
        assert_eq!(shell.front(), Pane::List);
    }
}
