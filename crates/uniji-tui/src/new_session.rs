//! A new session: the backend, agent, directory and worktree it starts with.

use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::Frame;
use ratatui::layout::{Position, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Clear, Paragraph};
use uniji_client::backends::{LeftOut, Why};
use uniji_client::merge::{BackendId, Merge};
use uniji_protocol::initialize::{
    AdvertisedAgent, AgentCapabilities, AgentCapabilitiesExt as _, SessionCapabilitiesExt as _,
};
use uniji_protocol::session::{NewSessionRequest, NewWorktree};

use crate::capabilities::Capabilities;
use crate::composer::Chosen;
use crate::text::{cells, fit};
use crate::theme::Role;

const WIDTH: u16 = 72;
const MARK: usize = 3;
const LABEL: usize = 11;

/// What the server running an agent offers a new session.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Served {
    /// Whether `session/new` takes a worktree there.
    pub worktree: bool,
    /// The server host's home directory, which `~` names.
    pub home: Option<String>,
    /// Where a session naming no directory runs, which a bare name is resolved against.
    pub default_cwd: Option<String>,
}

impl Served {
    fn of(capabilities: &AgentCapabilities) -> Self {
        Self {
            worktree: capabilities.session_capabilities().worktree(),
            home: capabilities.home(),
            default_cwd: capabilities.default_cwd(),
        }
    }
}

/// What a backend offers a new session, read from its `initialize` answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Backend {
    /// Its name in the merge.
    pub id: BackendId,
    /// The adapters it advertises, in its order.
    pub adapters: Vec<AdvertisedAgent>,
    /// What it serves of the agents it runs itself.
    pub served: Served,
    /// What each server it relays serves, by the name of each agent that server runs:
    /// `docs/protocol/servers.md` § `capabilities`.
    pub relayed: BTreeMap<String, Served>,
}

impl Backend {
    /// Every backend `merge` holds, in declared order.
    pub fn of(merge: &Merge) -> Vec<Self> {
        merge
            .backends()
            .into_iter()
            .filter_map(|id| {
                let capabilities = merge.initialized(&id)?.capabilities;
                let servers = capabilities.backends();
                let relays = |server: &String| servers.iter().skip(1).any(|it| it.id == *server);
                let adapters = capabilities.adapters();
                let relayed = adapters
                    .iter()
                    .filter(|adapter| adapter.backend.as_ref().is_some_and(relays))
                    .filter_map(|adapter| {
                        let theirs = merge.served(&id, &adapter.name)?;
                        Some((adapter.name.clone(), Served::of(&theirs)))
                    })
                    .collect();
                Some(Self {
                    adapters,
                    served: Served::of(&capabilities),
                    relayed,
                    id,
                })
            })
            .collect()
    }

    /// What the server running `agent` serves; the backend's own for no agent.
    pub fn serving(&self, agent: Option<&str>) -> &Served {
        self.relaying(agent).unwrap_or(&self.served)
    }

    fn relaying(&self, agent: Option<&str>) -> Option<&Served> {
        self.relayed.get(agent?)
    }
}

/// A line of the picker that takes the keyboard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Field {
    /// Offered only among several backends.
    Backend,
    /// Offered only among several adapters.
    Agent,
    /// Typed, and resolved when the session starts.
    Directory,
    /// Offered only where the backend takes a worktree.
    Worktree,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Phase {
    Picking,
    Refused(String),
}

/// The open picker: what a new session will start with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSession {
    backends: Vec<Backend>,
    backend: Option<BackendId>,
    agent: Option<String>,
    directory: String,
    worktree: bool,
    field: Field,
    phase: Phase,
    launched_in: Option<PathBuf>,
    left_out: Vec<LeftOut>,
}

/// What the picker opens with, whatever the merge holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Opening {
    pub(crate) launched_in: Option<PathBuf>,
    pub(crate) start_on: Option<BackendId>,
    pub(crate) left_out: Vec<LeftOut>,
}

/// A `session/new` a new session's first prompt asks to send.
#[derive(Debug, Clone, PartialEq)]
pub struct Start {
    /// Names the start its answer belongs to.
    pub token: u64,
    /// Where it is sent.
    pub backend: BackendId,
    /// What is sent.
    pub request: NewSessionRequest,
}

pub(crate) enum Outcome {
    Stay,
    Close,
    Chosen(Box<Chosen>),
}

impl NewSession {
    /// On the backend `opening` starts on when `backends` holds it, else on the
    /// first, in the directory the client was started in when that backend is
    /// the local daemon.
    pub(crate) fn open(backends: Vec<Backend>, opening: Opening) -> Self {
        let named = opening
            .start_on
            .filter(|named| backends.iter().any(|backend| backend.id == *named));
        let mut picker = Self {
            backend: named.or_else(|| backends.first().map(|backend| backend.id.clone())),
            backends,
            agent: None,
            directory: String::new(),
            worktree: false,
            field: Field::Directory,
            phase: Phase::Picking,
            launched_in: opening.launched_in,
            left_out: opening.left_out,
        };
        picker.seed();
        picker
    }

    fn seed(&mut self) {
        self.agent = self.chosen_backend().and_then(|backend| {
            backend
                .adapters
                .iter()
                .find(|adapter| adapter.available)
                .map(|adapter| adapter.name.clone())
        });
        self.seed_directory();
        self.field = self.fields().first().copied().unwrap_or(Field::Directory);
        self.phase = Phase::Picking;
    }

    /// The directory and worktree the chosen agent's server starts a session with.
    fn seed_directory(&mut self) {
        self.directory = match self.chosen_backend() {
            Some(backend) => {
                let served = backend.serving(self.agent.as_deref());
                let directory = match &self.launched_in {
                    Some(launched)
                        if backend.id.0 == crate::LOCAL
                            && backend.relaying(self.agent.as_deref()).is_none() =>
                    {
                        Some(launched.display().to_string())
                    }
                    _ => served.default_cwd.clone(),
                };
                directory
                    .map(|directory| abbreviated(&directory, served.home.as_deref()))
                    .unwrap_or_default()
            }
            None => String::new(),
        };
        self.worktree = false;
    }

    /// The id of the relayed server running the chosen agent; `None` for the backend's own.
    fn server(&self) -> Option<String> {
        let backend = self.chosen_backend()?;
        backend.relaying(self.agent.as_deref())?;
        self.agent()?.backend.clone()
    }

    /// What the server running the chosen agent serves.
    fn served(&self) -> Option<&Served> {
        self.chosen_backend()
            .map(|backend| backend.serving(self.agent.as_deref()))
    }

    pub(crate) fn read(&mut self, backends: Vec<Backend>) {
        if backends == self.backends {
            return;
        }
        self.backends = backends;
        if self.chosen_backend().is_none() {
            self.backend = self.backends.first().map(|backend| backend.id.clone());
            self.seed();
        }
        if !self.offers_worktree() {
            self.worktree = false;
        }
        if !self.fields().contains(&self.field) {
            self.field = Field::Directory;
        }
    }

    fn chosen_backend(&self) -> Option<&Backend> {
        let chosen = self.backend.as_ref()?;
        self.backends.iter().find(|backend| backend.id == *chosen)
    }

    /// The backends a session can start on.
    pub fn backends(&self) -> &[Backend] {
        &self.backends
    }

    /// `None` when the merge holds no backend.
    pub fn backend(&self) -> Option<&BackendId> {
        self.chosen_backend().map(|backend| &backend.id)
    }

    /// The adapters the chosen backend advertises.
    pub fn agents(&self) -> &[AdvertisedAgent] {
        self.chosen_backend()
            .map_or(&[], |backend| backend.adapters.as_slice())
    }

    /// `None` when the backend has no adapter available, and names its own.
    pub fn agent(&self) -> Option<&AdvertisedAgent> {
        let chosen = self.agent.as_ref()?;
        self.agents().iter().find(|adapter| adapter.name == *chosen)
    }

    /// As typed: `~` and a bare name are resolved when the session starts.
    pub fn directory(&self) -> &str {
        &self.directory
    }

    /// Whether the session runs in a new worktree.
    pub fn worktree(&self) -> bool {
        self.worktree
    }

    /// Whether the server running the chosen agent takes a worktree.
    pub fn offers_worktree(&self) -> bool {
        self.served().is_some_and(|served| served.worktree)
    }

    /// The line that has the keyboard.
    pub fn field(&self) -> Field {
        self.field
    }

    /// The lines that take the keyboard, in order: a choice of one is no choice.
    pub fn fields(&self) -> Vec<Field> {
        let mut fields = Vec::new();
        if self.backends.len() > 1 {
            fields.push(Field::Backend);
        }
        if self.agents().len() > 1 {
            fields.push(Field::Agent);
        }
        if self.chosen_backend().is_some() {
            fields.push(Field::Directory);
        }
        if self.offers_worktree() {
            fields.push(Field::Worktree);
        }
        fields
    }

    /// Why Enter did not take the choices.
    pub fn refusal(&self) -> Option<&str> {
        match &self.phase {
            Phase::Refused(reason) => Some(reason),
            Phase::Picking => None,
        }
    }

    pub(crate) fn press(&mut self, key: KeyEvent) -> Outcome {
        if key.code == KeyCode::Esc {
            return Outcome::Close;
        }
        let typing = key.modifiers.difference(KeyModifiers::SHIFT).is_empty();
        match (key.code, self.field) {
            (KeyCode::Enter, _) => {
                return self
                    .choose()
                    .map_or(Outcome::Stay, |chosen| Outcome::Chosen(Box::new(chosen)));
            }
            (KeyCode::Up, _) => self.step_field(false),
            (KeyCode::Down | KeyCode::Tab, _) => self.step_field(true),
            (KeyCode::Left, Field::Backend) => self.step_backend(false),
            (KeyCode::Right, Field::Backend) => self.step_backend(true),
            (KeyCode::Left, Field::Agent) => self.step_agent(false),
            (KeyCode::Right, Field::Agent) => self.step_agent(true),
            (KeyCode::Left | KeyCode::Right | KeyCode::Char(' '), Field::Worktree) => {
                self.worktree = !self.worktree;
            }
            (KeyCode::Backspace, Field::Directory) => {
                self.directory.pop();
            }
            (KeyCode::Char(typed), Field::Directory) if typing => self.directory.push(typed),
            _ => {}
        }
        Outcome::Stay
    }

    fn step_field(&mut self, forward: bool) {
        let fields = self.fields();
        if let Some(next) = stepped(&fields, Some(&self.field), forward) {
            self.field = next;
        }
    }

    fn step_backend(&mut self, forward: bool) {
        let ids: Vec<BackendId> = self.backends.iter().map(|b| b.id.clone()).collect();
        if let Some(next) = stepped(&ids, self.backend.as_ref(), forward) {
            self.backend = Some(next);
            self.seed();
            self.field = Field::Backend;
        }
    }

    fn step_agent(&mut self, forward: bool) {
        let names: Vec<String> = self.agents().iter().map(|a| a.name.clone()).collect();
        if let Some(next) = stepped(&names, self.agent.as_ref(), forward) {
            let was = self.server();
            self.agent = Some(next);
            if self.server() != was {
                self.seed_directory();
            }
        }
    }

    /// What the lines hold now, or `None` with the reason kept where the
    /// directory resolves against nothing.
    pub(crate) fn choose(&mut self) -> Option<Chosen> {
        let backend = self.chosen_backend()?;
        let served = backend.serving(self.agent.as_deref());
        let cwd = match resolve(
            &self.directory,
            served.home.as_deref(),
            served.default_cwd.as_deref(),
        ) {
            Ok(cwd) => cwd,
            Err(reason) => {
                self.phase = Phase::Refused(reason);
                return None;
            }
        };
        let mut request = NewSessionRequest {
            cwd: Some(cwd),
            ..NewSessionRequest::default()
        }
        .with_adapter(self.agent.clone());
        let worktree = self.worktree && served.worktree;
        if worktree {
            request = request.with_worktree(NewWorktree {});
        }
        let mut words = vec![backend.id.to_string()];
        words.extend(self.agent().map(|adapter| shown(adapter).to_string()));
        words.push(self.directory.trim().to_string());
        if worktree {
            words.push("new worktree".to_string());
        }
        Some(Chosen {
            backend: backend.id.clone(),
            request,
            words,
        })
    }

    pub(crate) fn hints(&self) -> Vec<(String, &'static str)> {
        let mut hints = vec![("up/down".to_string(), "field")];
        if matches!(self.field, Field::Backend | Field::Agent | Field::Worktree) {
            hints.push(("left/right".to_string(), "change"));
        }
        hints.push(("enter".to_string(), "write"));
        hints.push(("esc".to_string(), "close"));
        hints
    }

    pub(crate) fn draw(
        &self,
        frame: &mut Frame,
        body: Rect,
        keyboard: bool,
        capabilities: Capabilities,
    ) {
        let colour = capabilities.scheme();
        let width = WIDTH.min(body.width.saturating_sub(4));
        let inner_width = usize::from(width.saturating_sub(2));
        let value_room = inner_width.saturating_sub(MARK + LABEL + 1);
        let mut lines = Vec::new();
        let mut cursor = None;

        let Some(backend) = self.chosen_backend() else {
            lines.push(Line::styled(
                " No server to start a session on",
                Role::Dim.style(colour),
            ));
            return boxed(frame, body, width, lines, None);
        };
        let counted = |at: Option<usize>, of: usize| {
            at.filter(|_| of > 1)
                .map(|at| format!("  {} of {of}", at + 1))
                .unwrap_or_default()
        };

        let at = self.backends.iter().position(|held| held.id == backend.id);
        lines.push(self.line(
            Field::Backend,
            vec![
                Span::raw(fit(&backend.id.0, value_room)),
                Span::styled(counted(at, self.backends.len()), Role::Faint.style(colour)),
            ],
            capabilities,
        ));

        if self.agents().len() > 1 {
            let at = self
                .agents()
                .iter()
                .position(|adapter| Some(&adapter.name) == self.agent.as_ref());
            let mut value = match self.agent() {
                Some(adapter) if adapter.available => {
                    vec![Span::raw(fit(shown(adapter), value_room))]
                }
                Some(adapter) => {
                    let remedy = adapter.remedy.as_deref().unwrap_or("unavailable");
                    vec![
                        Span::styled(shown(adapter).to_string(), Role::Dim.style(colour)),
                        Span::styled(" · ", Role::Ghost.style(colour)),
                        Span::styled(remedy.to_string(), Role::Dim.style(colour)),
                    ]
                }
                None => vec![Span::styled("none available", Role::Dim.style(colour))],
            };
            value.push(Span::styled(
                counted(at, self.agents().len()),
                Role::Faint.style(colour),
            ));
            lines.push(self.line(Field::Agent, value, capabilities));
        }

        let typed = tail(&self.directory, value_room.saturating_sub(1));
        if keyboard && self.field == Field::Directory {
            let row = u16::try_from(lines.len()).unwrap_or(u16::MAX);
            let column = u16::try_from(MARK + LABEL + cells(&typed)).unwrap_or(u16::MAX);
            cursor = Some((column, row));
        }
        lines.push(self.line(Field::Directory, vec![Span::raw(typed)], capabilities));

        if self.offers_worktree() {
            let said = if self.worktree {
                "yes, a new one on a new branch"
            } else {
                "no"
            };
            lines.push(self.line(
                Field::Worktree,
                vec![Span::raw(fit(said, value_room))],
                capabilities,
            ));
        }

        if !self.left_out.is_empty() {
            lines.push(Line::default());
        }
        for left_out in &self.left_out {
            lines.push(Line::styled(
                fit(&format!(" {}", left_out_words(left_out)), inner_width),
                Role::Dim.style(colour),
            ));
        }

        let said = match &self.phase {
            Phase::Picking => None,
            Phase::Refused(reason) => Some(Line::styled(
                fit(&format!(" Not started: {reason}"), inner_width),
                Role::Failure.style(colour),
            )),
        };
        if let Some(said) = said {
            lines.push(Line::default());
            lines.push(said);
        }
        boxed(frame, body, width, lines, cursor);
    }

    fn line(
        &self,
        field: Field,
        value: Vec<Span<'static>>,
        capabilities: Capabilities,
    ) -> Line<'static> {
        let here = self.field == field && self.fields().contains(&field);
        let label = match field {
            Field::Backend => "Server",
            Field::Agent => "Agent",
            Field::Directory => "Directory",
            Field::Worktree => "Worktree",
        };
        let mut label_style = Role::Dim.style(capabilities.scheme());
        if here {
            label_style = label_style.add_modifier(Modifier::BOLD);
        }
        let mut spans = vec![
            Span::raw(" "),
            Span::styled(
                if here { "›" } else { " " },
                Role::Accent.style(capabilities.scheme()),
            ),
            Span::raw(" "),
            Span::styled(format!("{label:<LABEL$}"), label_style),
        ];
        spans.extend(value);
        Line::from(spans)
    }
}

fn boxed(
    frame: &mut Frame,
    body: Rect,
    width: u16,
    lines: Vec<Line<'static>>,
    cursor: Option<(u16, u16)>,
) {
    let rows = u16::try_from(lines.len()).unwrap_or(u16::MAX);
    let height = rows.saturating_add(2).min(body.height);
    let area = Rect {
        x: body.x + (body.width - width) / 2,
        y: body.y + (body.height - height) / 3,
        width,
        height,
    };
    let block = Block::bordered()
        .title(" New session ")
        .title_style(Style::new().add_modifier(Modifier::BOLD));
    let inner = block.inner(area);
    frame.render_widget(Clear, area);
    frame.render_widget(block, area);
    frame.render_widget(Paragraph::new(lines), inner);
    if let Some((column, row)) = cursor {
        frame.set_cursor_position(Position::new(
            inner
                .x
                .saturating_add(column)
                .min(inner.right().saturating_sub(1)),
            inner.y.saturating_add(row),
        ));
    }
}

/// A backend with no credential names the command that pairs it.
pub(crate) fn left_out_words(left_out: &LeftOut) -> String {
    let id = &left_out.id;
    match left_out.why {
        Why::Off => format!("Left out: {id}, off"),
        Why::Relayed => format!("Left out: {id}, reached through the daemon"),
        Why::NoCredential => {
            format!("Left out: {id}, no credential (uniji server add {id})")
        }
        _ => format!("Left out: {id}"),
    }
}

fn shown(adapter: &AdvertisedAgent) -> &str {
    adapter.label.as_deref().unwrap_or(&adapter.name)
}

/// The end of `text` in `room` cells, led by an ellipsis when its start was cut,
/// so what is typed next stays in view.
fn tail(text: &str, room: usize) -> String {
    if cells(text) <= room {
        return text.to_string();
    }
    let mut kept: Vec<char> = Vec::new();
    let mut taken = 0;
    for letter in text.chars().rev() {
        let wide = cells(letter.encode_utf8(&mut [0; 4]));
        if taken + wide + 1 > room {
            break;
        }
        kept.push(letter);
        taken += wide;
    }
    let mut shown = String::from(if room > 0 { "…" } else { "" });
    shown.extend(kept.into_iter().rev());
    shown
}

fn stepped<T: Clone + PartialEq>(items: &[T], current: Option<&T>, forward: bool) -> Option<T> {
    let Some(at) = current.and_then(|current| items.iter().position(|item| item == current)) else {
        return items.first().cloned();
    };
    let next = if forward {
        (at + 1).min(items.len().saturating_sub(1))
    } else {
        at.saturating_sub(1)
    };
    items.get(next).cloned()
}

fn abbreviated(path: &str, home: Option<&str>) -> String {
    let Some(home) = home.filter(|home| !home.is_empty() && *home != "/") else {
        return path.to_string();
    };
    match Path::new(path).strip_prefix(home) {
        Ok(rest) if rest.as_os_str().is_empty() => "~".to_string(),
        Ok(rest) => format!("~/{}", rest.display()),
        Err(_) => path.to_string(),
    }
}

/// A typed directory as a path on the server's host; the server checks it when
/// the session starts.
pub(crate) fn resolve(
    typed: &str,
    home: Option<&str>,
    default_cwd: Option<&str>,
) -> Result<PathBuf, String> {
    let typed = typed.trim();
    if typed.is_empty() {
        return Err("Type the directory the session runs in".to_string());
    }
    let joined = if typed.starts_with('/') {
        PathBuf::from(typed)
    } else if typed == "~" || typed.starts_with("~/") {
        let Some(home) = home else {
            return Err("Type a full path: this server names no home directory".to_string());
        };
        Path::new(home).join(typed.trim_start_matches('~').trim_start_matches('/'))
    } else {
        let Some(base) = default_cwd else {
            return Err("Type a full path: this server names no default directory".to_string());
        };
        Path::new(base).join(typed)
    };
    let mut resolved = PathBuf::from("/");
    for component in joined.components() {
        match component {
            Component::ParentDir => {
                resolved.pop();
            }
            Component::Normal(part) => resolved.push(part),
            Component::RootDir | Component::CurDir | Component::Prefix(_) => {}
        }
    }
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_typed_directory_resolves_against_the_backends_bases() {
        let resolved = |typed| resolve(typed, Some("/h"), Some("/x"));
        assert_eq!(resolved("uniji"), Ok(PathBuf::from("/x/uniji")));
        assert_eq!(resolved("~/a"), Ok(PathBuf::from("/h/a")));
        assert_eq!(resolved("~"), Ok(PathBuf::from("/h")));
        assert_eq!(resolved("/a/./b/../c/"), Ok(PathBuf::from("/a/c")));
        assert_eq!(resolved("../.."), Ok(PathBuf::from("/")));
        assert!(resolved("  ").is_err());

        let bare = resolve("uniji", Some("/h"), None).expect_err("no default directory");
        assert!(bare.contains("full path"), "{bare}");
        let tilde = resolve("~/a", None, Some("/x")).expect_err("no home");
        assert!(tilde.contains("full path"), "{tilde}");
        assert_eq!(resolve("/a", None, None), Ok(PathBuf::from("/a")));
    }

    #[test]
    fn a_path_under_home_is_written_with_a_tilde() {
        assert_eq!(abbreviated("/h/a/b", Some("/h")), "~/a/b");
        assert_eq!(abbreviated("/h", Some("/h")), "~");
        assert_eq!(abbreviated("/hx/a", Some("/h")), "/hx/a");
        assert_eq!(abbreviated("/h/a", None), "/h/a");
        assert_eq!(abbreviated("/h/a", Some("/")), "/h/a");
    }

    /// The local daemon, running one agent and relaying a server that serves a worktree and
    /// its own home and one that serves nothing optional.
    fn relaying() -> NewSession {
        let served = |worktree, home: Option<&str>, default_cwd: Option<&str>| Served {
            worktree,
            home: home.map(str::to_string),
            default_cwd: default_cwd.map(str::to_string),
        };
        let agents = ["claude", "full/claude", "lean/claude", "bare/claude"];
        let backend = Backend {
            id: crate::LOCAL.into(),
            adapters: agents
                .iter()
                .map(|name| AdvertisedAgent {
                    backend: name.split_once('/').map(|(server, _)| server.to_string()),
                    ..AdvertisedAgent::new(*name, "acp")
                })
                .collect(),
            served: served(false, Some("/hub"), Some("/hub/work")),
            relayed: BTreeMap::from([
                (
                    "full/claude".to_string(),
                    served(true, Some("/full"), Some("/full/work")),
                ),
                ("lean/claude".to_string(), Served::default()),
                ("bare/claude".to_string(), Served::default()),
            ]),
        };
        let opening = Opening {
            launched_in: Some(PathBuf::from("/hub/src")),
            ..Opening::default()
        };
        NewSession::open(vec![backend], opening)
    }

    fn next_agent(picker: &mut NewSession) {
        picker.step_agent(true);
    }

    fn chosen_cwd(picker: &mut NewSession) -> Result<PathBuf, String> {
        match picker.choose() {
            Some(chosen) => Ok(chosen.request.cwd.expect("a directory is sent")),
            None => Err(picker.refusal().unwrap_or_default().to_string()),
        }
    }

    #[test]
    fn the_picker_reads_the_server_running_the_chosen_agent() {
        let mut picker = relaying();
        assert_eq!(
            picker.agent().map(|agent| agent.name.as_str()),
            Some("claude")
        );
        assert_eq!(picker.directory(), "~/src");
        assert!(!picker.offers_worktree());

        next_agent(&mut picker);
        assert_eq!(
            picker.directory(),
            "~/work",
            "the relayed server's default, under its home"
        );
        assert!(picker.offers_worktree());
        assert!(picker.fields().contains(&Field::Worktree));
        picker.worktree = true;
        picker.directory = "~/a".to_string();
        assert_eq!(chosen_cwd(&mut picker), Ok(PathBuf::from("/full/a")));

        next_agent(&mut picker);
        assert_eq!(
            picker.directory(),
            "",
            "a server with no default directory seeds none"
        );
        assert!(
            !picker.worktree(),
            "the worktree is not carried to a server without one"
        );
        assert!(!picker.fields().contains(&Field::Worktree));
        picker.directory = "~/a".to_string();
        let refused = chosen_cwd(&mut picker).expect_err("the lean server has no home");
        assert!(refused.contains("full path"), "{refused}");

        picker.directory = "/somewhere".to_string();
        next_agent(&mut picker);
        assert_eq!(
            picker.directory(),
            "",
            "another server seeds again, though it serves the same"
        );
    }
}
