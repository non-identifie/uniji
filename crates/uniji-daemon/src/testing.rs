//! In-process ACP agents and daemon fixtures shared by the crate's tests.
//!
//! Everything multi-adapter about the daemon is exercisable without `npx`,
//! a subscription, or a network: an adapter is a boxed runner, so a test
//! runner closes over one of the stub agents below instead of over a command
//! line. The stubs speak real ACP through the real conductor chain — only the
//! subprocess is gone.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError};

use agent_client_protocol::util::MatchDispatch;
use agent_client_protocol::v1;
use agent_client_protocol::v1::schema::{
    AgentCapabilities, ArchiveSessionRequest, ArchiveSessionResponse, AuthState,
    AuthStatusUpdateNotification, AvailableCommand, AvailableCommandsUpdate, BooleanPropertySchema,
    CancelNotification, ClientCapabilities, CloseSessionRequest, CloseSessionResponse,
    ContentBlock, ContentChunk, CreateElicitationRequest, CreateElicitationResponse,
    CurrentModeUpdate, DeleteSessionRequest, DeleteSessionResponse, Diff, ElicitationFormMode,
    ElicitationPropertySchema, ElicitationRequestScope, ElicitationSchema, ElicitationSessionScope,
    ElicitationUrlMode, EnumOption, ForkSessionRequest, ForkSessionResponse, Implementation,
    InitializeRequest, InitializeResponse, IntegerPropertySchema, LoadSessionRequest,
    LoadSessionResponse, McpCapabilities, McpServer, MessageId, Meta, MultiSelectPropertySchema,
    NewSessionRequest, NewSessionResponse, NumberPropertySchema, OtherElicitationPropertySchema,
    PermissionOption, PermissionOptionKind, Plan, PlanEntry, PlanEntryPriority, PlanEntryStatus,
    PromptCapabilities, PromptRequest, PromptResponse, RequestPermissionOutcome,
    RequestPermissionRequest, ResumeSessionRequest, ResumeSessionResponse,
    SessionArchiveCapabilities, SessionCapabilities, SessionCloseCapabilities, SessionConfigOption,
    SessionConfigOptionCategory, SessionConfigOptionValue, SessionConfigSelectOption,
    SessionDeleteCapabilities, SessionForkCapabilities, SessionId, SessionMode, SessionModeState,
    SessionNotification, SessionOptionsCapabilities, SessionOptionsRequest, SessionOptionsResponse,
    SessionResumeCapabilities, SessionUpdate, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse, SetSessionModeRequest, SetSessionModeResponse, StopReason,
    StringPropertySchema, ToolCall, ToolCallContent, ToolCallId, ToolCallLocation, ToolCallStatus,
    ToolCallUpdate, ToolCallUpdateFields, ToolKind, UnarchiveSessionRequest,
    UnarchiveSessionResponse, UsageUpdate,
};
use agent_client_protocol::{Agent, Client, ConnectTo, ConnectionTo, UntypedMessage};
use anyhow::{Result, anyhow, bail};
use futures::future::BoxFuture;
use tokio::sync::{broadcast, watch};
use uniji_protocol::entry::EntryId;
use uniji_protocol::entry::{self, v2};

pub use crate::fork::cut_reader_packages;
pub use crate::fork_fixture::ForkFixture;
pub use crate::held_fixture::Held;
pub use crate::rewind_fixture::{FixtureRewind, RewindFixture};
pub use crate::turn_end_fixture::HeldTurnEnd;
pub use crate::withheld_fixture::Withheld;
pub use websocket::WebSocketDaemon;

mod websocket;

use crate::acp::run_agent_connection;
use crate::adapter::{AdapterCtx, AdapterRegistry, AdapterRunner};
use crate::air_tasks::{StopReply, StopRequest};
use crate::proxy::TraceLog;
use crate::sequence::SequencedEvent;
use crate::state::SharedState;
use crate::steer::{SteeringRequest, SteeringResponse};
use crate::terminal_cancel::{TerminalCancelReply, TerminalCancelRequest};

/// Exported into hooks by git, so a fixture commit would otherwise carry the caller's identity.
pub(crate) const IDENTITY_VARS: [&str; 6] = [
    "GIT_AUTHOR_NAME",
    "GIT_AUTHOR_EMAIL",
    "GIT_AUTHOR_DATE",
    "GIT_COMMITTER_NAME",
    "GIT_COMMITTER_EMAIL",
    "GIT_COMMITTER_DATE",
];

/// The capabilities the daemon declares to every adapter at `initialize`.
#[must_use]
pub fn client_capabilities() -> agent_client_protocol::v1::schema::ClientCapabilities {
    crate::acp::client_capabilities()
}

/// The only way a test spawns `git`: an inherited `GIT_DIR` outranks `-C`, so an
/// unscrubbed `git init` re-initialized the checkout running the suite as bare.
pub fn fixture_git(dir: &Path) -> std::process::Command {
    let mut git = std::process::Command::new("git");
    for var in uniji_server::repo::GIT_ENV_VARS
        .iter()
        .chain(&IDENTITY_VARS)
    {
        git.env_remove(var);
    }
    git.args(["-c", "user.name=t", "-c", "user.email=t@example.com", "-C"])
        .arg(dir);
    git
}

/// The chunks a stub agent streams for every prompt.
pub const CHUNKS: [&str; 3] = ["hello", " from ", "the stub"];

/// A long unbreakable token for the transcript's wrapping invariant.
pub(crate) const LONG_TOKEN: &str =
    "/Users/someone/Code/a-project/with/a/very/deeply/nested/path/that/never/breaks/main.rs";

/// The tool call every plain stub raises after streaming [`CHUNKS`], and what
/// it completes with — a real call for a client to render, not a mock one.
/// `uniji-daemon`'s own tests never look at it (they filter transcripts down to
/// `EntryBody::Message`, which this is not), and it is what lets the fixture
/// daemon exercise the tool-call rendering path end to end.
pub(crate) const TOOL_CALL_ID: &str = "call_1";
pub(crate) const TOOL_CALL_TITLE: &str = "Read src/lib.rs";
pub(crate) const TOOL_CALL_OUTPUT: &str = "fn main() {}";

/// How many times a stub streams its chunks per turn, and how far apart.
///
/// why a pace at all, when the gate exists to avoid a stub that sleeps: this is
/// for throughput, not ordering. A client's cost per streamed chunk only shows
/// when chunks arrive at an agent's rate — sent back to back they are folded
/// before a frame is drawn, and the per-chunk work never runs.
#[derive(Clone, Copy, Debug)]
pub struct Pace {
    /// How many times the chunks are streamed in one turn.
    pub rounds: usize,
    /// The wait before each chunk.
    pub every: std::time::Duration,
}

impl Pace {
    /// The chunks once, back to back.
    pub const ONCE: Self = Self {
        rounds: 1,
        every: std::time::Duration::ZERO,
    };
}

/// What [`list_stress_stub_runner`] streams instead: a payload tall enough that
/// the row carrying it cannot be placed from an estimate and be right.
///
/// [`CHUNKS`]' three-word answer lands near enough its estimate to hide a
/// measurer disagreeing with its cell. Block kinds vary for the same reason —
/// each is measured differently.
pub const LIST_STRESS_CHUNKS: [&str; 3] = [
    concat!(
        "## What the measurer has to agree with\n\n",
        "A row's height is a value with inputs nothing names: the content width, ",
        "the resolved safe-area insets, the content size category, the row's own ",
        "disclosure state, and the fold state of the turn it belongs to. Each one ",
        "is a cache-invalidation obligation that is discovered by looking at a ",
        "phone rather than declared anywhere a compiler can see it.\n\n",
        "- The measuring controller must not inherit an ambient safe area.\n",
        "- A hosting configuration does not clip, so an underestimate overdraws.\n",
        "- Self-sizing does not compensate a first realization.\n\n"
    ),
    concat!(
        "```swift\n",
        "func height(for id: ItemID, width: CGFloat) -> CGFloat {\n",
        "    let controller = UIHostingController(rootView: content(for: id))\n",
        "    controller.safeAreaRegions = []\n",
        "    return controller.sizeThatFits(in: .init(width: width, height: .infinity)).height\n",
        "}\n",
        "```\n\n"
    ),
    concat!(
        "> A height taken against a different width is not a smaller answer to the\n",
        "> same question. It is an answer to a different one.\n\n",
        "The remainder wraps far enough to carry the row past a single screen on a ",
        "phone, which is what makes a first-open reading say anything at all: a ",
        "list whose every row fits the viewport measures everything before the ",
        "first draw, and then cannot drift for want of trying.\n"
    ),
];

/// Opened past the bubble's twelve-line ceiling, it must carry its turn past
/// the viewport alone, or the live edge's trailing slack absorbs the growth.
pub const LIST_STRESS_TALL_PROMPT: &str = concat!(
    "Read through the date parser in this library and point out where a parsed ",
    "value can change without the caller having asked for it. Every path counts, ",
    "not just the ones the tests already cover.\n\n",
    "Start with time zones landing late: a value parsed in local time and then ",
    "corrected, and what happens to a stored timestamp while that correction runs.\n\n",
    "Then rounding: a fraction of a second dropped, a leap second folded, and a ",
    "year written with two digits. Say for each one which field is meant to hold ",
    "still and which fields are meant to move, and whether the code agrees.\n\n",
    "Then the locale itself: the first day of the week changing, a calendar ",
    "switch, a month name in another language, and daylight saving starting.\n\n",
    "For each, name the function that decides the result, the input that would ",
    "show it going wrong, and whether that input is already in the test suite.\n\n",
    "Last, list anything that looks right only because the samples never reach ",
    "it — a date too recent to cross a boundary, a string too short to be ambiguous, ",
    "a zone that never changes its offset. Those are the most useful ones."
);

/// Short, so the newest turn fits the reading window and its prompt rests on
/// screen at the live edge, where a client's list-stress prompt case opens it.
pub(crate) const LIST_STRESS_BRIEF_REPLY: &str = "Reading the list now.";

/// How a client's list-stress echo case starts its prompt. Answered with
/// [`LIST_STRESS_BRIEF_REPLY`]: a reply past the viewport lands within a frame
/// of the entry, and the pinned list follows it before the case reads the entry.
const LIST_STRESS_ECHO_PREFIX: &str = "case-echo ";

fn list_stress_answers_briefly(prompt: &str) -> bool {
    prompt == LIST_STRESS_TALL_PROMPT || prompt.starts_with(LIST_STRESS_ECHO_PREFIX)
}

/// A tool output whose lines are wider than any phone column, shaped like
/// `cat -n`.
///
/// A graphical client may scroll command output sideways rather than wrap
/// it, and no other stub has a line too wide to fit.
pub(crate) const WIDE_TOOL_OUTPUT: &str = concat!(
    "     1\tuse std::collections::HashMap; // the first line is already wider than a phone column, deliberately\n",
    "     2\tpub fn resolve(paths: &HashMap<String, String>, key: &str) -> Option<String> { paths.get(key).cloned() }\n",
    "     3\t// /Users/someone/Code/a-project/with/a/very/deeply/nested/path/that/never/breaks/main.rs\n",
    "     4\tpub struct AVeryLongTypeNameThatWillNotWrapBecauseItIsOneToken<AndAGenericParameter> { field: AndAGenericParameter }\n",
    "     5\t}\n"
);

/// The plan a stub with `changes` set announces, and the file it then edits.
///
/// The path is [`LONG_TOKEN`] on purpose: a diff is the content most full of
/// long unbreakable paths, so the fixture that proves diff *rendering* is also
/// the one that has to prove the transcript's wrapping invariant holds for it.
pub(crate) const PLAN_STEPS: [(&str, PlanEntryStatus); 2] = [
    ("Read the fold", PlanEntryStatus::Completed),
    ("Widen the body", PlanEntryStatus::InProgress),
];
pub(crate) const DIFF_OLD_TEXT: &str = "fn main() {\n    old();\n}\n";
pub(crate) const DIFF_NEW_TEXT: &str = "fn main() {\n    new();\n}\n";

/// The modes a [`modes_stub_runner`] declares, current one first.
///
/// Two, because one mode cannot show a switch and three would say nothing the
/// second does not. The stub starts on `MODES[0]` and moves itself to
/// `MODES[1]` mid-turn, so "the mode changed" and "it changed to the right one"
/// are distinguishable in a single assertion.
pub const MODES: [(&str, &str); 2] = [("normal", "Normal"), ("plan", "Plan")];

/// A resettable one-way latch: closed until [`Gate::open`], and awaitable by
/// any number of holders. Used to hold one adapter's turn open while another
/// adapter is required to make progress.
#[derive(Clone, Debug)]
pub struct Gate {
    tx: Arc<watch::Sender<bool>>,
    rx: watch::Receiver<bool>,
}

impl Gate {
    /// A gate that holds every waiter until [`Self::open`].
    #[must_use]
    pub fn closed() -> Self {
        let (tx, rx) = watch::channel(false);
        Self {
            tx: Arc::new(tx),
            rx,
        }
    }

    /// Releases every waiter, present and future.
    pub fn open(&self) {
        let _ = self.tx.send(true);
    }

    /// Resolves once the gate is open (immediately, if it already is).
    pub async fn wait(&self) {
        let mut rx = self.rx.clone();
        // The only error is a closed sender, which the `Arc` here outlives.
        let _ = rx.wait_for(|open| *open).await;
    }
}

/// What a woken stub says in the turn it starts on its own.
pub const UNPROMPTED_CHUNK: &str = "Picking that back up on my own.";

/// Makes a stub start a turn nobody prompted — what Claude Code does when a
/// background task it launched finishes.
///
/// Holds the connection the stub last minted a session on, so the turn is sent
/// from the caller's task rather than from inside the stub's dispatch loop.
#[derive(Clone, Debug, Default)]
pub struct Wake {
    peer: Arc<std::sync::Mutex<Option<ConnectionTo<Client>>>>,
    answers: Arc<std::sync::Mutex<Vec<String>>>,
    stops: Arc<std::sync::Mutex<Vec<StopRequest>>>,
    declines_stops: Arc<std::sync::atomic::AtomicBool>,
    terminal_cancels: Arc<std::sync::Mutex<Vec<TerminalCancelRequest>>>,
    declines_terminal_cancels: Arc<std::sync::atomic::AtomicBool>,
}

impl Wake {
    /// A wake bound to no session until the stub mints one.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The `_session/async_task/stop` requests the stub has received.
    #[must_use]
    pub fn stops(&self) -> Vec<StopRequest> {
        self.stops
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Whether the stub answers a stop `stopped: false`, as an adapter does
    /// for a task it cannot stop.
    pub fn decline_stops(&self, declines: bool) {
        self.declines_stops.store(declines, Ordering::SeqCst);
    }

    fn stop(&self, request: StopRequest) -> StopReply {
        self.stops
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
        StopReply {
            stopped: !self.declines_stops.load(Ordering::SeqCst),
        }
    }

    /// The `terminal/cancel` requests the stub has received.
    #[must_use]
    pub fn terminal_cancels(&self) -> Vec<TerminalCancelRequest> {
        self.terminal_cancels
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Whether the stub refuses a `terminal/cancel` with `-32602`.
    pub fn decline_terminal_cancels(&self, declines: bool) {
        self.declines_terminal_cancels
            .store(declines, Ordering::SeqCst);
    }

    fn cancel_terminal(
        &self,
        request: TerminalCancelRequest,
    ) -> Result<TerminalCancelReply, agent_client_protocol::Error> {
        self.terminal_cancels
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
        if self.declines_terminal_cancels.load(Ordering::SeqCst) {
            return Err(agent_client_protocol::Error::invalid_params());
        }
        Ok(TerminalCancelReply {})
    }

    fn bind(&self, peer: ConnectionTo<Client>) {
        if let Ok(mut held) = self.peer.lock() {
            *held = Some(peer);
        }
    }

    /// Opens a turn on `acp_session_id` by saying [`UNPROMPTED_CHUNK`] unasked.
    ///
    /// # Errors
    ///
    /// When the stub has minted no session yet, or its connection is gone.
    pub fn start(&self, acp_session_id: &str) -> Result<(), agent_client_protocol::Error> {
        self.send(
            acp_session_id,
            SessionUpdate::AgentMessageChunk(ContentChunk::new(UNPROMPTED_CHUNK.into())),
        )
    }

    /// Ends that turn the way `claude-agent-acp` marks an autonomous cycle's
    /// result: a `usage_update` stamped `_meta["_claude/origin"]`, shaped as
    /// the crate's background-wake tape recorded it.
    ///
    /// # Errors
    ///
    /// As [`Self::start`].
    pub fn end(&self, acp_session_id: &str) -> Result<(), agent_client_protocol::Error> {
        let origin = serde_json::json!({"_claude/origin": {
            "kind": "task-notification",
            "producer": "session-task",
            "runId": "0mvn7coew-1c743140",
        }});
        self.send(
            acp_session_id,
            SessionUpdate::UsageUpdate(
                UsageUpdate::new(1, 200_000).meta(origin.as_object().cloned().unwrap_or_default()),
            ),
        )
    }

    /// Raises an elicitation scoped to `ELICITATION_CALL_ID`, as `AskUserQuestion` does.
    ///
    /// # Errors
    ///
    /// As [`Self::start`].
    pub fn elicit(&self, acp_session_id: &str) -> Result<(), agent_client_protocol::Error> {
        let peer = self.peer()?;
        let sent = peer.send_request(stub_elicitation(
            ElicitationShape::Claude,
            SessionId::new(acp_session_id),
            ELICITATION_CALL_ID.to_string(),
        ));
        peer.spawn(async move {
            sent.block_task().await?;
            Ok(())
        })
    }

    /// Raises a permission request on `ELICITATION_CALL_ID`.
    ///
    /// # Errors
    ///
    /// As [`Self::start`].
    pub fn ask_permission(&self, acp_session_id: &str) -> Result<(), agent_client_protocol::Error> {
        let peer = self.peer()?;
        let sent = peer.send_request(RequestPermissionRequest::new(
            SessionId::new(acp_session_id),
            ToolCallUpdate::new(
                ELICITATION_CALL_ID.to_string(),
                ToolCallUpdateFields::new().title(ELICITATION_CALL_TITLE.to_string()),
            ),
            vec![PermissionOption::new(
                "allow",
                "Allow",
                PermissionOptionKind::AllowOnce,
            )],
        ));
        let answers = self.answers.clone();
        peer.spawn(async move {
            let answer = match sent.block_task().await?.outcome {
                RequestPermissionOutcome::Selected(selected) => selected.option_id.to_string(),
                _ => "cancelled".to_string(),
            };
            answers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(answer);
            Ok(())
        })
    }

    /// The option ids chosen for the permissions [`Self::ask_permission`] raised.
    #[must_use]
    pub fn permission_answers(&self) -> Vec<String> {
        self.answers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Announces slash commands named `names`, as an agent does between turns.
    ///
    /// # Errors
    ///
    /// As [`Self::start`].
    pub fn commands(
        &self,
        acp_session_id: &str,
        names: &[&str],
    ) -> Result<(), agent_client_protocol::Error> {
        let commands = names
            .iter()
            .map(|name| AvailableCommand::new(*name, format!("run {name}")))
            .collect();
        self.send(
            acp_session_id,
            SessionUpdate::AvailableCommandsUpdate(AvailableCommandsUpdate::new(commands)),
        )
    }

    /// Sends `update` on `acp_session_id`, outside any turn.
    ///
    /// # Errors
    ///
    /// As [`Self::start`].
    pub fn say(
        &self,
        acp_session_id: &str,
        update: SessionUpdate,
    ) -> Result<(), agent_client_protocol::Error> {
        self.send(acp_session_id, update)
    }

    /// Sends an update the SDK has no type for, such as AIR's `async_task_spawned`.
    ///
    /// # Errors
    ///
    /// As [`Self::start`].
    pub fn raw(
        &self,
        acp_session_id: &str,
        update: &serde_json::Value,
    ) -> Result<(), agent_client_protocol::Error> {
        self.peer()?.send_notification(UntypedMessage::new(
            "session/update",
            serde_json::json!({"sessionId": acp_session_id, "update": update}),
        )?)
    }

    fn peer(&self) -> Result<ConnectionTo<Client>, agent_client_protocol::Error> {
        self.peer
            .lock()
            .ok()
            .and_then(|held| held.clone())
            .ok_or_else(|| {
                agent_client_protocol::Error::internal_error().data("the stub has no session")
            })
    }

    fn send(
        &self,
        acp_session_id: &str,
        update: SessionUpdate,
    ) -> Result<(), agent_client_protocol::Error> {
        self.peer()?.send_notification(SessionNotification::new(
            SessionId::new(acp_session_id.to_string()),
            update,
        ))
    }
}

/// What a mode-declaring stub was asked to switch to, and what it declares.
///
/// Present-or-absent doubles as the switch that makes the fixture declare modes
/// at all, the way [`LoadLog`] does for `session/load`: an agent that answered
/// `session/set_mode` while declaring no modes would let a test pass for a
/// reason the real thing does not have.
#[derive(Clone, Debug, Default)]
pub struct ModeLog {
    modes: Arc<std::sync::Mutex<Vec<String>>>,
    announces_sets: bool,
}

impl ModeLog {
    /// A log whose stub declares [`MODES`] and announces no switch.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A log whose stub also notifies `current_mode_update` for each mode it
    /// is set to, before answering.
    #[must_use]
    pub fn announcing_sets() -> Self {
        Self {
            announces_sets: true,
            ..Self::default()
        }
    }

    /// The mode ids the stub was asked to switch to, in arrival order.
    #[must_use]
    pub fn selected(&self) -> Vec<String> {
        self.modes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record(&self, mode_id: String) {
        self.modes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(mode_id);
    }
}

/// The models a [`config_options_stub_runner`] declares; choosing the third
/// narrows the effort select to its first two.
pub const CONFIG_MODELS: [(&str, &str); 3] = [
    ("standard", "Standard"),
    ("large", "Large"),
    ("lite", "Lite"),
];
pub(crate) const CONFIG_EFFORTS: [(&str, &str); 4] = [
    ("low", "Low"),
    ("medium", "Medium"),
    ("high", "High"),
    ("max", "Max"),
];
pub(crate) const NARROWED_EFFORTS: usize = 2;
/// Ranked Claude families repeated per effort, the `model[effort]` shape
/// codex-acp declares beside its own effort select.
pub const LADDER_MODELS: [(&str, &str); 6] = [
    ("claude-haiku-4-5[low]", "Haiku 4.5 (low)"),
    ("claude-haiku-4-5[high]", "Haiku 4.5 (high)"),
    ("claude-sonnet-5-5[low]", "Sonnet 5.5 (low)"),
    ("claude-sonnet-5-5[high]", "Sonnet 5.5 (high)"),
    ("claude-opus-5-5[low]", "Opus 5.5 (low)"),
    ("claude-opus-5-5[high]", "Opus 5.5 (high)"),
];
pub(crate) const CONFIG_MODES: [(&str, &str); 2] =
    [("default", "Default"), ("read-only", "Read-only")];
pub(crate) const CONFIG_STYLES: [(&str, &str); 2] =
    [("concise", "Concise"), ("explanatory", "Explanatory")];

/// What a stub declares beyond answering prompts. Exclusive, as on ACP: a
/// declared `configOptions` supersedes `modes` (`uniji_server::config::Declaration`).
#[derive(Clone, Debug)]
enum Declares {
    Modes(ModeLog),
    ConfigOptions(ConfigOptionsStub),
}

/// One session's values for the options [`config_options_stub_runner`] declares.
#[derive(Clone, Debug)]
struct StubSettings {
    models: &'static [(&'static str, &'static str)],
    model: &'static str,
    effort: &'static str,
    fast: bool,
    /// Declared only by a stub built with [`ConfigOptionsStub::declaring_a_mode`].
    mode: Option<&'static str>,
    style: &'static str,
}

impl StubSettings {
    fn new(models: &'static [(&'static str, &'static str)], declares_a_mode: bool) -> Self {
        Self {
            models,
            model: models[0].0,
            effort: CONFIG_EFFORTS[2].0,
            fast: false,
            mode: declares_a_mode.then_some(CONFIG_MODES[0].0),
            style: CONFIG_STYLES[0].0,
        }
    }

    fn efforts(&self) -> &'static [(&'static str, &'static str)] {
        if self.model == CONFIG_MODELS[2].0 {
            &CONFIG_EFFORTS[..NARROWED_EFFORTS]
        } else {
            &CONFIG_EFFORTS
        }
    }

    /// The uncategorised option stays last: clients are asserted against that order.
    fn options(&self) -> Vec<SessionConfigOption> {
        let mode = self.mode.map(|mode| {
            select("mode", "Mode", mode, &CONFIG_MODES).category(SessionConfigOptionCategory::Mode)
        });
        [
            Some(
                select("model", "Model", self.model, self.models)
                    .category(SessionConfigOptionCategory::Model),
            ),
            Some(
                select("effort", "Effort", self.effort, self.efforts())
                    .category(SessionConfigOptionCategory::ThoughtLevel),
            ),
            Some(
                SessionConfigOption::boolean("fast", "Fast mode", self.fast)
                    .category(SessionConfigOptionCategory::ModelConfig),
            ),
            mode,
            Some(select("style", "Output style", self.style, &CONFIG_STYLES)),
        ]
        .into_iter()
        .flatten()
        .collect()
    }

    fn set(&mut self, config_id: &str, value: &SessionConfigOptionValue) -> Result<(), String> {
        let pick = |choices: &[(&'static str, &str)]| {
            let id = value
                .as_value_id()
                .ok_or_else(|| format!("{config_id} is chosen from a list, not switched"))?;
            choices
                .iter()
                .map(|(choice, _)| *choice)
                .find(|choice| **choice == *id.0)
                .ok_or_else(|| format!("{config_id} offers no {id}"))
        };
        match config_id {
            "model" => {
                self.model = pick(self.models)?;
                if let Some((last, _)) = self.efforts().last()
                    && !self
                        .efforts()
                        .iter()
                        .any(|(effort, _)| *effort == self.effort)
                {
                    self.effort = last;
                }
            }
            "effort" => self.effort = pick(self.efforts())?,
            "mode" if self.mode.is_some() => self.mode = Some(pick(&CONFIG_MODES)?),
            "style" => self.style = pick(&CONFIG_STYLES)?,
            "fast" => {
                self.fast = value
                    .as_bool()
                    .ok_or_else(|| "fast is switched, not chosen from a list".to_string())?;
            }
            other => return Err(format!("this stub declares no option {other}")),
        }
        Ok(())
    }
}

fn select(
    id: &'static str,
    name: &'static str,
    current: &'static str,
    choices: &[(&'static str, &'static str)],
) -> SessionConfigOption {
    SessionConfigOption::select(
        id,
        name,
        current,
        choices
            .iter()
            .map(|(value, name)| SessionConfigSelectOption::new(*value, *name))
            .collect::<Vec<_>>(),
    )
}

/// Each session's values, keyed by the stub's own session id.
#[derive(Clone, Debug)]
pub struct ConfigOptionsStub {
    models: &'static [(&'static str, &'static str)],
    declares_a_mode: bool,
    sessions: Arc<std::sync::Mutex<HashMap<String, StubSettings>>>,
    options: Option<SessionOptionsLog>,
    /// Set whole, in place of [`StubSettings`], when a test declares its own options.
    fixed: Option<Arc<Vec<SessionConfigOption>>>,
    /// How this stub answers `cursor/list_available_models`, when it is Cursor.
    catalogue: Option<ModelList>,
    /// A set to this value is applied and answered only once the gate opens.
    held_set: Option<(String, Gate)>,
    /// Each prompt's session and the options its turn ran under.
    turns: Arc<std::sync::Mutex<Vec<Turn>>>,
}

#[derive(Clone, Debug)]
enum ModelList {
    Answer(Arc<serde_json::Value>),
    Refuse,
    Stall,
}

/// A prompt's session and the options its turn ran under.
pub type Turn = (String, Vec<SessionConfigOption>);

/// A `session/new`'s `config_options` as `(configId, value)`.
pub(crate) type InitialValues = Vec<(String, String)>;

/// What an agent advertising `sessionCapabilities.options` was asked.
#[derive(Clone, Debug, Default)]
pub struct SessionOptionsLog {
    previews: Arc<std::sync::Mutex<Vec<PathBuf>>>,
    initial: Arc<std::sync::Mutex<Vec<InitialValues>>>,
    sets: Arc<std::sync::Mutex<Vec<String>>>,
}

impl SessionOptionsLog {
    /// The `cwd` of every `session/options`.
    #[must_use]
    pub fn previews(&self) -> Vec<PathBuf> {
        self.previews
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The `config_options` of every `session/new`, as `(configId, value)`.
    #[must_use]
    pub fn initial(&self) -> Vec<InitialValues> {
        self.initial
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The `configId` of every `session/set_config_option`.
    #[must_use]
    pub fn sets(&self) -> Vec<String> {
        self.sets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl Default for ConfigOptionsStub {
    fn default() -> Self {
        Self::declaring(&CONFIG_MODELS)
    }
}

impl ConfigOptionsStub {
    /// A stub declaring [`CONFIG_MODELS`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A stub declaring `models` as its model select.
    #[must_use]
    pub fn declaring(models: &'static [(&'static str, &'static str)]) -> Self {
        Self {
            models,
            declares_a_mode: false,
            sessions: Arc::default(),
            options: None,
            fixed: None,
            catalogue: None,
            held_set: None,
            turns: Arc::default(),
        }
    }

    /// Also declares a `mode` select, offering the fixture's two modes.
    #[must_use]
    pub fn declaring_a_mode(mut self) -> Self {
        self.declares_a_mode = true;
        self
    }

    /// Holds every `session/set_config_option` to `value` until `gate` opens.
    #[must_use]
    pub fn holding_sets_to(mut self, value: &str, gate: Gate) -> Self {
        self.held_set = Some((value.to_string(), gate));
        self
    }

    /// Each prompt's session and the options its turn ran under, in the order they arrived.
    #[must_use]
    pub fn turns(&self) -> Vec<Turn> {
        self.turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn holding(&self, value: &SessionConfigOptionValue) -> Option<Gate> {
        let (held, gate) = self.held_set.as_ref()?;
        let value = serde_json::to_value(value).ok()?;
        (value.get("value")? == held.as_str()).then(|| gate.clone())
    }

    fn record_turn(&self, session: &str) {
        let options = self.declare(session);
        self.turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((session.to_string(), options));
    }

    fn answer_set(
        &self,
        request: &SetSessionConfigOptionRequest,
    ) -> Result<SetSessionConfigOptionResponse, agent_client_protocol::Error> {
        self.set(
            &request.session_id.to_string(),
            &request.config_id.to_string(),
            &request.value,
        )
        .map(SetSessionConfigOptionResponse::new)
        .map_err(|refusal| agent_client_protocol::Error::invalid_params().data(refusal))
    }

    /// Declares `options` as the whole set, in place of the stock model list.
    #[must_use]
    pub fn declaring_options(options: Vec<SessionConfigOption>) -> Self {
        Self {
            fixed: Some(Arc::new(options)),
            ..Self::default()
        }
    }

    /// Answers `cursor/list_available_models` with `body`.
    #[must_use]
    pub fn answering_models(mut self, body: serde_json::Value) -> Self {
        self.catalogue = Some(ModelList::Answer(Arc::new(body)));
        self
    }

    /// Refuses `cursor/list_available_models` as an unknown method.
    #[must_use]
    pub fn refusing_models(mut self) -> Self {
        self.catalogue = Some(ModelList::Refuse);
        self
    }

    /// Never answers `cursor/list_available_models`.
    #[must_use]
    pub fn stalling_models(mut self) -> Self {
        self.catalogue = Some(ModelList::Stall);
        self
    }

    /// Offers Cursor's sign-in, which is how the daemon recognises Cursor.
    fn signs_in_as_cursor(&self) -> bool {
        self.catalogue.is_some()
    }

    /// Advertises `sessionCapabilities.options`, and records what it is asked.
    #[must_use]
    pub fn advertising_options(mut self) -> (Self, SessionOptionsLog) {
        let log = SessionOptionsLog::default();
        self.options = Some(log.clone());
        (self, log)
    }

    fn declare(&self, session: &str) -> Vec<SessionConfigOption> {
        if let Some(fixed) = &self.fixed {
            return fixed.as_ref().clone();
        }
        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(session.to_string())
            .or_insert_with(|| StubSettings::new(self.models, self.declares_a_mode))
            .options()
    }

    /// Applies `session/new`'s initial values in order, ignoring any the
    /// settings refuse, and answers the set the session actually has.
    fn start(
        &self,
        session: &str,
        initial: &[agent_client_protocol::v1::schema::InitialSessionConfigOption],
    ) -> Vec<SessionConfigOption> {
        if let Some(log) = &self.options {
            log.initial
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(
                    initial
                        .iter()
                        .map(|option| {
                            let value = serde_json::to_value(&option.value)
                                .ok()
                                .and_then(|value| value.get("value").cloned())
                                .map_or_else(String::new, |value| {
                                    value
                                        .as_str()
                                        .map_or_else(|| value.to_string(), str::to_string)
                                });
                            (option.config_id.to_string(), value)
                        })
                        .collect(),
                );
        }
        if let Some(fixed) = &self.fixed {
            return fixed.as_ref().clone();
        }
        let mut sessions = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let settings = sessions
            .entry(session.to_string())
            .or_insert_with(|| StubSettings::new(self.models, self.declares_a_mode));
        for option in initial {
            let _ = settings.set(&option.config_id.to_string(), &option.value);
        }
        settings.options()
    }

    fn set(
        &self,
        session: &str,
        config_id: &str,
        value: &SessionConfigOptionValue,
    ) -> Result<Vec<SessionConfigOption>, String> {
        if let Some(fixed) = &self.fixed {
            return restate_fixed(fixed.as_ref(), config_id, value);
        }
        let mut sessions = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let settings = sessions
            .get_mut(session)
            .ok_or_else(|| format!("no such session {session}"))?;
        settings.set(config_id, value)?;
        Ok(settings.options())
    }
}

/// The fixed declaration with `config_id` moved to `value`. Setting the model to
/// `composer-2.5` answers only the options that model declares.
fn restate_fixed(
    fixed: &[SessionConfigOption],
    config_id: &str,
    value: &SessionConfigOptionValue,
) -> Result<Vec<SessionConfigOption>, String> {
    let chosen = value
        .as_value_id()
        .map(|id| id.0.to_string())
        .ok_or_else(|| format!("{config_id} is chosen from a list, not switched"))?;
    let mut values = serde_json::to_value(fixed)
        .map_err(|err| err.to_string())?
        .as_array()
        .cloned()
        .ok_or_else(|| "the declared options do not read as a list".to_string())?;
    if config_id == "model" && chosen == "composer-2.5" {
        values.retain(|option| {
            matches!(
                option.get("id").and_then(serde_json::Value::as_str),
                Some("model" | "fast")
            )
        });
    }
    let option = values
        .iter_mut()
        .find(|option| option.get("id").and_then(serde_json::Value::as_str) == Some(config_id))
        .ok_or_else(|| format!("{config_id} is not declared"))?;
    option["currentValue"] = serde_json::Value::String(chosen);
    values
        .into_iter()
        .map(serde_json::from_value)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| err.to_string())
}

/// The prompt capabilities a stub agent declares, and every prompt it was sent.
#[derive(Clone, Debug)]
pub struct PromptLog {
    capabilities: PromptCapabilities,
    prompts: Arc<std::sync::Mutex<Vec<Vec<ContentBlock>>>>,
}

impl Default for PromptLog {
    fn default() -> Self {
        Self::declaring(PromptCapabilities::new().image(true).embedded_context(true))
    }
}

impl PromptLog {
    /// Declares what the stock adapters do: `image` and `embeddedContext`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Declares `embeddedContext` and no `image`, as an adapter that reads no picture does.
    #[must_use]
    pub fn imageless() -> Self {
        Self::declaring(PromptCapabilities::new().embedded_context(true))
    }

    fn declaring(capabilities: PromptCapabilities) -> Self {
        Self {
            capabilities,
            prompts: Arc::default(),
        }
    }

    /// Every prompt the stub was sent, in arrival order.
    #[must_use]
    pub fn prompts(&self) -> Vec<Vec<ContentBlock>> {
        self.prompts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record(&self, prompt: Vec<ContentBlock>) {
        self.prompts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(prompt);
    }
}

/// What a stub agent was asked to cancel, and the latches that end the turns it
/// was asked about.
///
/// The trace log records methods only, so it can show *that* a `session/cancel`
/// went out but not which session it named — and "cancelled the session the
/// client asked for" is exactly the claim the cancel path has to make.
#[derive(Clone, Debug, Default)]
pub struct CancelLog {
    sessions: Arc<std::sync::Mutex<Vec<String>>>,
    /// One latch per **ACP** session, not one for the agent: a connection
    /// carries every session on the adapter, and an agent-wide latch would end a
    /// *neighbouring* session's held turn as cancelled — a fixture answering a
    /// question nobody asked, in the one place a test would trust it.
    gates: Arc<std::sync::Mutex<HashMap<String, Gate>>>,
    changed: Arc<tokio::sync::Notify>,
}

impl CancelLog {
    /// An empty log, holding no latch.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The ACP session ids the stub was asked to cancel, in arrival order.
    #[must_use]
    pub fn sessions(&self) -> Vec<String> {
        self.sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record(&self, session_id: String) {
        self.sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(session_id);
        self.changed.notify_waiters();
    }

    /// The log once it holds `count` cancels; a client exits on *sending* the
    /// cancel, so reading [`Self::sessions`] right after it races the stub.
    pub async fn cancelled(&self, count: usize) -> Vec<String> {
        self.until(|log| {
            let sessions = log.sessions();
            (sessions.len() >= count).then_some(sessions)
        })
        .await
    }

    /// Resolves once the stub holds a turn open; the daemon answers a cancel
    /// that lands before that hand-off itself and never tells the agent.
    pub async fn holding(&self) {
        self.until(|log| log.holds_a_latch().then_some(())).await;
    }

    fn holds_a_latch(&self) -> bool {
        !self
            .gates
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }

    async fn until<T>(&self, read: impl Fn(&Self) -> Option<T>) -> T {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(value) = read(self) {
                return value;
            }
            notified.await;
        }
    }

    /// This session's cancel latch, minted on first use.
    ///
    /// Minted by *both* sides — the prompt that will wait on it and the
    /// notification that opens it — because their order is exactly what a
    /// fixture must not decide: a cancel that arrives before the prompt has
    /// parked is still seen by it, which is what a latch gives and a bare signal
    /// does not.
    fn gate_for(&self, session_id: &str) -> Gate {
        self.gates
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(session_id.to_string())
            .or_insert_with(|| {
                self.changed.notify_waiters();
                Gate::closed()
            })
            .clone()
    }

    /// Drops the latch a finished turn was watching, so the next turn on this
    /// session mints a fresh one.
    ///
    /// A latch is one-way, so keeping it would have every later held turn on
    /// this session see an already-open gate and end as `Cancelled` without
    /// anyone cancelling it — a fixture that makes the next test pass for a
    /// reason that has nothing to do with what it asserts.
    fn clear_gate(&self, session_id: &str) {
        self.gates
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(session_id);
    }
}

/// How a steering stub answers `_session/steering`.
///
/// Fixed by the test rather than derived from the stub's own turn state,
/// because the daemon's three outcomes are what is under test and a real
/// adapter's answer depends on a race the daemon cannot see — a turn that
/// ended between the daemon's count and the agent's queue is exactly the case
/// `PromptRequired` exists for, and it cannot be staged on demand any other
/// way.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum SteerAnswer {
    /// The steer joined the running turn.
    Injected,
    /// The host-owned fallback — what an adapter answers when it honours the
    /// opt-in and finds no turn.
    PromptRequired,
    /// What an adapter answers when it ignores the opt-in and finds no turn.
    StartedNewTurn,
    /// `PromptRequired` after opening the gate and letting the turn end, so a
    /// client reads the turn's end before the steer's answer — the order a real
    /// adapter produces when a steer loses the race to the turn finishing.
    PromptRequiredAfterTurn,
}

/// What a steering stub was asked to inject, and how it answers.
///
/// Present-or-absent doubles as the switch that makes the fixture advertise
/// the extension at all, the way [`LoadLog`] does for `session/load`: a stub
/// that answered a steer without advertising it would let the negative test
/// pass for a reason no real adapter has.
#[derive(Clone, Debug)]
pub struct SteerLog {
    answer: SteerAnswer,
    received: Arc<std::sync::Mutex<Vec<SteeringRequest>>>,
    held: Option<Gate>,
}

impl SteerLog {
    /// A log whose stub advertises steering and answers every steer `answer`.
    #[must_use]
    pub fn answering(answer: SteerAnswer) -> Self {
        Self {
            answer,
            received: Arc::new(std::sync::Mutex::new(Vec::new())),
            held: None,
        }
    }

    /// Answers no steer until `gate` opens.
    #[must_use]
    pub fn held_by(mut self, gate: Gate) -> Self {
        self.held = Some(gate);
        self
    }

    /// Every steer the stub received, in arrival order.
    #[must_use]
    pub fn received(&self) -> Vec<SteeringRequest> {
        self.received
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record(&self, request: SteeringRequest) {
        self.received
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
    }

    fn ends_turn_first(&self) -> bool {
        matches!(self.answer, SteerAnswer::PromptRequiredAfterTurn)
    }

    fn reply(&self) -> SteeringResponse {
        match self.answer {
            SteerAnswer::Injected => SteeringResponse::Injected,
            SteerAnswer::PromptRequired | SteerAnswer::PromptRequiredAfterTurn => {
                SteeringResponse::PromptRequired {
                    reason: Some("noRunningTurn".to_string()),
                }
            }
            SteerAnswer::StartedNewTurn => SteeringResponse::StartedNewTurn,
        }
    }
}

/// The `cwd` and `_meta` each `session/new` carried.
///
/// Where a session *runs* is a claim about what reached the agent, and nothing
/// else observes it: the session list and the transcript header both quote the
/// value the daemon persisted, which it could get right while still handing the
/// agent its own directory.
#[derive(Clone, Debug, Default)]
pub struct NewSessionLog {
    cwds: Arc<std::sync::Mutex<Vec<PathBuf>>>,
    metas: Arc<std::sync::Mutex<Vec<Option<Meta>>>>,
    refusal: Option<agent_client_protocol::Error>,
    refuses_meta: bool,
    system_prompts: SystemPromptLog,
    setups: SetupLog,
    held: Option<Gate>,
}

impl NewSessionLog {
    /// A log whose stub accepts every `session/new`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A log whose stub answers every `session/new` with `refusal`.
    #[must_use]
    pub fn refusing(refusal: agent_client_protocol::Error) -> Self {
        Self {
            refusal: Some(refusal),
            ..Self::default()
        }
    }

    /// The directories the agent was asked to start sessions in, in arrival
    /// order.
    #[must_use]
    pub fn cwds(&self) -> Vec<PathBuf> {
        self.cwds
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// A log whose stub offers and records `systemPrompt` through `system_prompts`.
    #[must_use]
    pub fn with_system_prompts(system_prompts: SystemPromptLog) -> Self {
        Self {
            system_prompts,
            ..Self::default()
        }
    }

    /// A log whose stub takes and records servers and roots through `setups`.
    #[must_use]
    pub fn with_setups(setups: SetupLog) -> Self {
        Self {
            setups,
            ..Self::default()
        }
    }

    /// Answers no `session/new` until `gate` opens.
    #[must_use]
    pub fn held_by(mut self, gate: Gate) -> Self {
        self.held = Some(gate);
        self
    }

    /// A log whose stub refuses every `session/new` that carries `_meta`.
    #[must_use]
    pub fn refusing_meta() -> Self {
        Self {
            refuses_meta: true,
            ..Self::default()
        }
    }

    /// The `_meta` of every `session/new`, refused ones included, in arrival order.
    #[must_use]
    pub fn metas(&self) -> Vec<Option<Meta>> {
        self.metas
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record(&self, request: &NewSessionRequest) -> Option<agent_client_protocol::Error> {
        self.system_prompts
            .record("session/new", request.system_prompt.as_ref());
        self.setups.record(
            "session/new",
            &request.mcp_servers,
            &request.additional_directories,
        );
        self.cwds
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.cwd.clone());
        self.metas
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.meta.clone());
        if self.refuses_meta && request.meta.is_some() {
            return Some(agent_client_protocol::Error::invalid_params());
        }
        self.refusal.clone()
    }
}

/// What a stub agent takes of a client's servers and roots, and each bind's.
#[derive(Clone, Debug, Default)]
pub struct SetupLog {
    takes_http: bool,
    takes_roots: bool,
    sent: Arc<std::sync::Mutex<Vec<SentSetup>>>,
}

/// The method a bind went out on, the names of its servers and its roots.
pub type SentSetup = (&'static str, Vec<String>, Vec<PathBuf>);

impl SetupLog {
    /// A log whose stub takes HTTP servers and roots, beside stdio.
    #[must_use]
    pub fn taking_all() -> Self {
        Self {
            takes_http: true,
            takes_roots: true,
            ..Self::default()
        }
    }

    /// A log whose stub takes stdio servers alone, and no roots.
    #[must_use]
    pub fn stdio_only() -> Self {
        Self::default()
    }

    /// Each `session/new`, `load` and `resume` the stub answered, in arrival order.
    #[must_use]
    pub fn sent(&self) -> Vec<SentSetup> {
        self.sent
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record(&self, method: &'static str, servers: &[McpServer], roots: &[PathBuf]) {
        let names = servers
            .iter()
            .map(|server| match server {
                McpServer::Http(server) => server.name.clone(),
                McpServer::Sse(server) => server.name.clone(),
                McpServer::Stdio(server) => server.name.clone(),
                _ => String::new(),
            })
            .collect();
        self.sent
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((method, names, roots.to_vec()));
    }

    fn offering(&self, sessions: SessionCapabilities) -> SessionCapabilities {
        if self.takes_roots {
            sessions
                .additional_directories(v1::schema::SessionAdditionalDirectoriesCapabilities::new())
        } else {
            sessions
        }
    }
}

/// What a stub agent offers for `systemPrompt`, and each one it was sent.
#[derive(Clone, Debug, Default)]
pub struct SystemPromptLog {
    offered: Option<serde_json::Value>,
    sent: Arc<std::sync::Mutex<Vec<SentSystemPrompt>>>,
}

/// The method a `systemPrompt` went out on, and the prompt as sent.
pub type SentSystemPrompt = (&'static str, Option<serde_json::Value>);

impl SystemPromptLog {
    /// A log whose stub offers `append` alone.
    #[must_use]
    pub fn appending() -> Self {
        Self {
            offered: Some(serde_json::json!({})),
            ..Self::default()
        }
    }

    /// A log whose stub offers `append` and `override`.
    #[must_use]
    pub fn overriding() -> Self {
        Self {
            offered: Some(serde_json::json!({"mode": {"override": {}}})),
            ..Self::default()
        }
    }

    /// Each `session/new`, `load`, `resume` and `fork` the stub answered, with its
    /// `systemPrompt`, in arrival order.
    #[must_use]
    pub fn sent(&self) -> Vec<SentSystemPrompt> {
        self.sent
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record(&self, method: &'static str, system_prompt: Option<&v1::schema::SystemPrompt>) {
        let sent = system_prompt.and_then(|prompt| serde_json::to_value(prompt).ok());
        self.sent
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((method, sent));
    }

    fn offering(&self, sessions: SessionCapabilities) -> SessionCapabilities {
        let offered = self
            .offered
            .clone()
            .and_then(|offered| serde_json::from_value(offered).ok());
        sessions.system_prompt(offered)
    }
}

/// What a loadable stub agent was asked to resume.
///
/// The trace log records methods only, so it can show *that* a `session/load`
/// went out but not which session it named — and "loaded the right session" is
/// exactly the claim the resume path has to make.
#[derive(Clone, Debug, Default)]
pub struct LoadLog {
    ids: Arc<std::sync::Mutex<Vec<String>>>,
    /// Session ids the stub refuses to load, standing in for an agent that has
    /// forgotten a session it once had.
    forget: Arc<std::sync::Mutex<Vec<String>>>,
    /// What the stub replays as `session/update`s while answering
    /// `session/load` — a real agent hands back the conversation it is
    /// resuming.
    replay: Arc<std::sync::Mutex<Vec<String>>>,
    /// The `cwd` each load request carried. A real agent checks it against the
    /// session's own and refuses a mismatch, so what the daemon sends has to be
    /// observable.
    cwds: Arc<std::sync::Mutex<Vec<PathBuf>>>,
    servers: Arc<std::sync::Mutex<Vec<Vec<McpServer>>>>,
    requires_existing_cwd: Arc<std::sync::atomic::AtomicBool>,
    verb: RebindVerbs,
    advertises_mcp_http: bool,
}

/// Which rebind verbs a [`LoadLog`]'s stub advertises and answers.
///
/// `session/resume` restores the agent's context but replays nothing, so the
/// stub streams no history for it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum RebindVerbs {
    #[default]
    Load,
    Resume,
    Both,
}

impl LoadLog {
    /// A log whose stub advertises `session/resume` and not `loadSession`.
    #[must_use]
    pub fn resume_only() -> Self {
        Self {
            verb: RebindVerbs::Resume,
            ..Self::default()
        }
    }

    /// A log whose stub advertises `loadSession` and `mcpCapabilities.http`, as
    /// claude-agent-acp does.
    #[must_use]
    pub fn taking_http_servers() -> Self {
        Self {
            advertises_mcp_http: true,
            ..Self::default()
        }
    }

    /// A log whose stub advertises both `loadSession` and `session/resume`.
    #[must_use]
    pub fn load_and_resume() -> Self {
        Self {
            verb: RebindVerbs::Both,
            ..Self::default()
        }
    }

    /// Make the stub refuse a load whose `cwd` does not exist, as Claude's
    /// adapter does.
    pub fn requires_existing_cwd(&self) {
        self.requires_existing_cwd
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// The `mcpServers` each load request carried, in arrival order.
    #[must_use]
    pub fn servers(&self) -> Vec<Vec<McpServer>> {
        self.servers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// A log whose stub advertises `loadSession` and remembers every session.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Make the stub refuse `session/load` for `session_id`.
    pub fn forget(&self, session_id: &str) {
        self.forget
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(session_id.to_string());
    }

    /// Session ids the stub was asked to load, in arrival order.
    #[must_use]
    pub fn ids(&self) -> Vec<String> {
        self.ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Make the stub replay `history` as `session/update`s when it answers a
    /// `session/load`, the way a real agent hands back the conversation.
    pub fn replays(&self, history: &[&str]) {
        *self.replay.lock().unwrap_or_else(PoisonError::into_inner) =
            history.iter().map(ToString::to_string).collect();
    }

    #[must_use]
    fn replay(&self) -> Vec<String> {
        self.replay
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The working directories the loads were asked for, in arrival order.
    #[must_use]
    pub fn cwds(&self) -> Vec<PathBuf> {
        self.cwds
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record(&self, session_id: &str, cwd: PathBuf) -> bool {
        self.ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(session_id.to_string());
        let cwd_missing = self
            .requires_existing_cwd
            .load(std::sync::atomic::Ordering::SeqCst)
            && !cwd.exists();
        self.cwds
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(cwd);
        !cwd_missing
            && !self
                .forget
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .any(|id| id == session_id)
    }
}

/// An ACP agent that speaks the protocol in-process: no network, no
/// subscription, no `npx`. It answers `initialize` and `session/new`, and for
/// every prompt awaits `gate` before streaming [`CHUNKS`] back as agent
/// message chunks and ending the turn.
///
/// `id_prefix` names the session ids it mints. Two stub agents given the same
/// prefix mint colliding ACP session ids on purpose — that is the case the daemon's
/// adapter-namespaced session id has to survive.
///
/// This one does **not** advertise `loadSession`, which is what keeps the
/// fallback path in every existing test: an adapter that cannot resume its own
/// sessions still works, and is exercised rather than assumed.
pub fn stub_agent(id_prefix: &'static str, gate: Option<Gate>) -> impl ConnectTo<Client> + use<> {
    build_stub_agent(
        id_prefix,
        gate,
        None,
        NewSessionLog::new(),
        CancelLog::new(),
        &CHUNKS,
        Pace::ONCE,
        false,
        None,
        None,
        TOOL_CALL_OUTPUT,
        None,
        None,
        PromptLog::new(),
        None,
    )
}

pub(crate) fn prompt_stub_agent(
    id_prefix: &'static str,
    gate: Option<Gate>,
    prompts: PromptLog,
) -> impl ConnectTo<Client> + use<> {
    build_stub_agent(
        id_prefix,
        gate,
        None,
        NewSessionLog::new(),
        CancelLog::new(),
        &CHUNKS,
        Pace::ONCE,
        false,
        None,
        None,
        TOOL_CALL_OUTPUT,
        None,
        None,
        prompts,
        None,
    )
}

/// The same stub, advertising the steering extension and answering it as
/// `steers` says. Its turns hold on `gate` like every other stub's, so a
/// steer can be sent into a turn that is genuinely still running.
pub(crate) fn steering_stub_agent(
    id_prefix: &'static str,
    gate: Option<Gate>,
    steers: SteerLog,
    prompts: PromptLog,
) -> impl ConnectTo<Client> + use<> {
    build_stub_agent(
        id_prefix,
        gate,
        None,
        NewSessionLog::new(),
        CancelLog::new(),
        &CHUNKS,
        Pace::ONCE,
        false,
        None,
        None,
        TOOL_CALL_OUTPUT,
        Some(steers),
        None,
        prompts,
        None,
    )
}

/// The same stub, recording the `cwd` each `session/new` carried into `news`.
///
/// `loads` is `Some` for the resume paths: a fallback starts a *fresh* session
/// after a load it was refused, so proving where that one runs needs one stub
/// that both answers `session/load` and records `session/new`.
pub(crate) fn logging_stub_agent(
    id_prefix: &'static str,
    gate: Option<Gate>,
    loads: Option<LoadLog>,
    news: NewSessionLog,
) -> impl ConnectTo<Client> + use<> {
    build_stub_agent(
        id_prefix,
        gate,
        loads,
        news,
        CancelLog::new(),
        &CHUNKS,
        Pace::ONCE,
        false,
        None,
        None,
        TOOL_CALL_OUTPUT,
        None,
        None,
        PromptLog::new(),
        None,
    )
}

/// The same stub, with its cancels observable.
///
/// A held turn it is asked to cancel ends as [`StopReason::Cancelled`] rather
/// than waiting for the gate — which is what a real agent does, and the only way
/// the daemon's forward is testable end to end rather than at the wire boundary.
pub(crate) fn cancellable_stub_agent(
    id_prefix: &'static str,
    gate: Option<Gate>,
    cancels: CancelLog,
) -> impl ConnectTo<Client> + use<> {
    build_stub_agent(
        id_prefix,
        gate,
        None,
        NewSessionLog::new(),
        cancels,
        &CHUNKS,
        Pace::ONCE,
        false,
        None,
        None,
        TOOL_CALL_OUTPUT,
        None,
        None,
        PromptLog::new(),
        None,
    )
}

/// A stub whose sessions mint fine but whose every turn fails: `session/prompt`
/// is answered with a JSON-RPC error carrying `message`.
///
/// The distinction that matters is against [`failing_runner`], which fails at
/// *bring-up* — there, no session ever exists. Here the adapter is up, the
/// session is bound and alive, and it is the turn that fails, which is the shape
/// an expired credential or a provider 429 actually has.
pub(crate) fn erroring_stub_agent(
    id_prefix: &'static str,
    message: &'static str,
) -> impl ConnectTo<Client> + use<> {
    build_stub_agent(
        id_prefix,
        None,
        None,
        NewSessionLog::new(),
        CancelLog::new(),
        &CHUNKS,
        Pace::ONCE,
        false,
        None,
        Some(message),
        TOOL_CALL_OUTPUT,
        None,
        None,
        PromptLog::new(),
        None,
    )
}

/// [`erroring_stub_runner`], whose turns fail only once `gate` opens: a turn
/// that is running until the test says it failed.
pub fn gated_erroring_stub_runner(
    id_prefix: &'static str,
    message: &'static str,
    gate: Gate,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let gate = gate.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                build_stub_agent(
                    id_prefix,
                    Some(gate),
                    None,
                    NewSessionLog::new(),
                    CancelLog::new(),
                    &CHUNKS,
                    Pace::ONCE,
                    false,
                    None,
                    Some(message),
                    TOOL_CALL_OUTPUT,
                    None,
                    None,
                    PromptLog::new(),
                    None,
                ),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// A stub that advertises `loadSession` and answers `session/load`, recording
/// what it was asked to resume into `loads`.
pub(crate) fn loadable_stub_agent(
    id_prefix: &'static str,
    gate: Option<Gate>,
    loads: LoadLog,
) -> impl ConnectTo<Client> + use<> {
    build_stub_agent(
        id_prefix,
        gate,
        Some(loads),
        NewSessionLog::new(),
        CancelLog::new(),
        &CHUNKS,
        Pace::ONCE,
        false,
        None,
        None,
        TOOL_CALL_OUTPUT,
        None,
        None,
        PromptLog::new(),
        None,
    )
}

/// [`MODES`], standing at the first.
fn declared_modes() -> SessionModeState {
    SessionModeState::new(
        MODES[0].0,
        MODES
            .iter()
            .map(|(id, name)| SessionMode::new(*id, *name))
            .collect(),
    )
}

/// Announces that the agent has moved itself to [`MODES`]`[1]`.
///
/// A notification, not an answer to anything: this is the agent changing its
/// own mode, which is the half of the vocabulary no client request produces.
fn raise_mode_change(peer: &ConnectionTo<Client>, session: SessionId) -> Result<()> {
    peer.send_notification(SessionNotification::new(
        session,
        SessionUpdate::CurrentModeUpdate(CurrentModeUpdate::new(MODES[1].0)),
    ))?;
    Ok(())
}

/// Counts each session's turns, so a stub mints a call id unique per session.
///
/// The daemon keys a call by its id for the whole session (ACP's rule), so a
/// stub reusing one every turn folds each later call into the first turn's.
#[derive(Clone, Default)]
struct TurnCounter(Arc<std::sync::Mutex<HashMap<String, u64>>>);

impl TurnCounter {
    fn next(&self, session: &SessionId) -> u64 {
        let mut turns = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let turn = turns.entry(session.to_string()).or_insert(0);
        *turn += 1;
        *turn
    }
}

/// The first turn keeps `base`, the id the tests assert against by name.
fn turn_call_id(base: &str, turn: u64) -> String {
    if turn <= 1 {
        base.to_string()
    } else {
        format!("{base}-{turn}")
    }
}

/// Raises the tool call every plain stub completes after streaming
/// [`CHUNKS`] and before ending the turn — a real call for a client to
/// render, not a mock one. See [`TOOL_CALL_ID`].
fn raise_tool_call(
    peer: &ConnectionTo<Client>,
    session: SessionId,
    output: &'static str,
    turn: u64,
) -> Result<()> {
    let id = turn_call_id(TOOL_CALL_ID, turn);
    peer.send_notification(SessionNotification::new(
        session.clone(),
        SessionUpdate::ToolCall(
            ToolCall::new(id.clone(), TOOL_CALL_TITLE)
                .kind(ToolKind::Read)
                .status(ToolCallStatus::Pending),
        ),
    ))?;
    peer.send_notification(SessionNotification::new(
        session,
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            id,
            ToolCallUpdateFields::new()
                .status(ToolCallStatus::Completed)
                .content(vec![output.to_string().into()]),
        )),
    ))?;
    Ok(())
}

/// Announces a plan and edits a file — what a coding agent actually does, and
/// the fixture the plan and diff entry kinds are demonstrated against.
///
/// The diff rides a *second* tool call rather than the one every stub raises:
/// the plain call's assertions are about output carrying forward, and hanging a
/// change on it would make every one of them about two things.
fn raise_changes(peer: &ConnectionTo<Client>, session: SessionId, turn: u64) -> Result<()> {
    peer.send_notification(SessionNotification::new(
        session.clone(),
        SessionUpdate::Plan(Plan::new(
            PLAN_STEPS
                .iter()
                .map(|(content, status)| {
                    PlanEntry::new(*content, PlanEntryPriority::High, status.clone())
                })
                .collect(),
        )),
    ))?;
    peer.send_notification(SessionNotification::new(
        session,
        SessionUpdate::ToolCall(
            ToolCall::new(turn_call_id("call_2", turn), format!("Edit {LONG_TOKEN}"))
                .kind(ToolKind::Edit)
                .status(ToolCallStatus::Completed)
                .content(vec![ToolCallContent::Diff(
                    Diff::new(LONG_TOKEN, DIFF_NEW_TEXT).old_text(DIFF_OLD_TEXT),
                )]),
        ),
    ))?;
    Ok(())
}

#[allow(
    clippy::too_many_lines,
    reason = "One `MatchDispatch` chain, one arm per ACP method the stub answers. Splitting it would mean threading the connection, the responder types and every captured log through helpers to save nothing: the length is the number of methods, and each arm is a handful of lines."
)]
#[allow(
    clippy::too_many_arguments,
    reason = "One parameter per behaviour a stub can be built with, each named at its handful of call sites by the wrapper that wants it. A parameter object would move the same fields behind a struct every wrapper then has to construct, and the wrappers are the readable surface — nothing calls this directly."
)]
fn build_stub_agent(
    id_prefix: &'static str,
    gate: Option<Gate>,
    loads: Option<LoadLog>,
    news: NewSessionLog,
    cancels: CancelLog,
    chunks: &'static [&'static str],
    pace: Pace,
    changes: bool,
    declares: Option<Declares>,
    prompt_error: Option<&'static str>,
    tool_output: &'static str,
    steers: Option<SteerLog>,
    wake: Option<Wake>,
    prompts: PromptLog,
    brief_for: Option<fn(&str) -> bool>,
) -> impl ConnectTo<Client> + use<> {
    let next_session = AtomicU64::new(1);
    let turns = TurnCounter::default();
    let advertises_load = loads
        .as_ref()
        .is_some_and(|log| log.verb != RebindVerbs::Resume);
    let advertises_resume = loads
        .as_ref()
        .is_some_and(|log| log.verb != RebindVerbs::Load);
    let (modes, config) = match declares {
        Some(Declares::Modes(log)) => (Some(log), None),
        Some(Declares::ConfigOptions(stub)) => (None, Some(stub)),
        None => (None, None),
    };
    let declares_modes = modes.is_some();
    let advertised_options = config.as_ref().is_some_and(|stub| stub.options.is_some());
    let signs_in_as_cursor = config
        .as_ref()
        .is_some_and(ConfigOptionsStub::signs_in_as_cursor);
    let advertises_steering = steers.is_some();
    let advertises_mcp_http = loads.as_ref().is_some_and(|log| log.advertises_mcp_http);
    let system_prompts = news.system_prompts.clone();
    let setups = news.setups.clone();
    let advertises_mcp_http = advertises_mcp_http || setups.takes_http;

    Agent.v1().name("stub-agent").on_receive_dispatch(
        async move |dispatch: v1::Dispatch, connection: v1::ConnectionTo<Client>| {
            let connection = connection.into_raw();
            let gate = gate.clone();
            let steer_gate = gate.clone();
            let loads = loads.clone();
            let resumes = loads.clone();
            let news = news.clone();
            let cancels = cancels.clone();
            let cancel_log = cancels.clone();
            let mode_log = modes.clone();
            let prompt_modes = modes.clone();
            let config = config.clone();
            let steers = steers.clone();
            let wake = wake.clone();
            let prompts = prompts.clone();
            let system_prompts = system_prompts.clone();
            let setups = setups.clone();
            MatchDispatch::new(dispatch.into_raw())
                .if_request(async |request: InitializeRequest, responder| {
                    let sessions =
                        setups.offering(system_prompts.offering(SessionCapabilities::new()));
                    let sessions = if advertises_resume {
                        sessions.resume(SessionResumeCapabilities::new())
                    } else {
                        sessions
                    };
                    let sessions = if advertised_options {
                        sessions.options(SessionOptionsCapabilities::new())
                    } else {
                        sessions
                    };
                    let response = InitializeResponse::new(request.protocol_version)
                        .agent_capabilities(
                            AgentCapabilities::new()
                                .load_session(advertises_load)
                                .session_capabilities(sessions)
                                .prompt_capabilities(prompts.capabilities.clone())
                                .mcp_capabilities(McpCapabilities::new().http(advertises_mcp_http)),
                        );
                    let response = if signs_in_as_cursor {
                        response.auth_methods(vec![v1::schema::AuthMethod::Agent(
                            v1::schema::AuthMethodAgent::new(
                                crate::acp::CURSOR_SIGN_IN,
                                "Cursor Login",
                            ),
                        )])
                    } else {
                        response
                    };
                    responder.respond(advertising_steering(response, advertises_steering))
                })
                .await
                .if_request(async |request: StopRequest, responder| {
                    let Some(wake) = &wake else {
                        return responder.respond_with_result(Err(
                            agent_client_protocol::Error::method_not_found(),
                        ));
                    };
                    responder.respond(wake.stop(request))
                })
                .await
                .if_request(async |request: TerminalCancelRequest, responder| {
                    let Some(wake) = &wake else {
                        return responder.respond_with_result(Err(
                            agent_client_protocol::Error::method_not_found(),
                        ));
                    };
                    responder.respond_with_result(wake.cancel_terminal(request))
                })
                .await
                .if_request(async |request: SteeringRequest, responder| {
                    // Unreachable unless advertised, or the negative test would pass wrongly.
                    let Some(steers) = steers else {
                        return responder.respond_with_result(Err(
                            agent_client_protocol::Error::method_not_found(),
                        ));
                    };
                    let reply = steers.reply();
                    let held = steers.held.clone();
                    steers.record(request);
                    if let Some(held) = held {
                        return connection.spawn(async move {
                            held.wait().await;
                            responder.respond(reply)
                        });
                    }
                    let Some(gate) = steer_gate.filter(|_| steers.ends_turn_first()) else {
                        return responder.respond(reply);
                    };
                    gate.open();
                    // A sleep: the stub cannot see the daemon's broadcast, and the turn's end must
                    // reach the client before this answer.
                    connection.spawn(async move {
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                        responder.respond(reply)
                    })
                })
                .await
                .if_request(async |request: NewSessionRequest, responder| {
                    if let Some(refusal) = news.record(&request) {
                        return responder.respond_with_result(Err(refusal));
                    }
                    if let Some(gate) = &news.held {
                        gate.wait().await;
                    }
                    if let Some(wake) = &wake {
                        wake.bind(connection.clone());
                    }
                    let n = next_session.fetch_add(1, Ordering::SeqCst);
                    let session = format!("{id_prefix}-{n}");
                    let options = config.as_ref().map(|config| {
                        config.declare(&session);
                        config.start(&session, &request.config_options)
                    });
                    let response = NewSessionResponse::new(session).config_options(options);
                    // The older mechanism: the daemon synthesises an option for it and sets it
                    // through `session/set_mode`.
                    let response = if declares_modes {
                        response.modes(declared_modes())
                    } else {
                        response
                    };
                    responder.respond(response)
                })
                .await
                .if_request(async |request: SessionOptionsRequest, responder| {
                    let Some(log) = config.as_ref().and_then(|stub| stub.options.as_ref()) else {
                        return responder.respond_with_result(Err(
                            agent_client_protocol::Error::method_not_found(),
                        ));
                    };
                    log.previews
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push(request.cwd.clone());
                    let choices = config.as_ref().map_or(&CONFIG_MODELS[..], |stub| stub.models);
                    let declares_a_mode = config.as_ref().is_some_and(|stub| stub.declares_a_mode);
                    responder.respond(SessionOptionsResponse::new().config_options(
                        StubSettings::new(choices, declares_a_mode).options(),
                    ),
                    )
                })
                .await
                .if_request(async |request: SetSessionConfigOptionRequest, responder| {
                    if let Some(log) = config.as_ref().and_then(|stub| stub.options.as_ref()) {
                        log.sets
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .push(request.config_id.to_string());
                    }
                    // Refused rather than left to `otherwise_ignore`, which drops
                    // the request and leaves a client waiting on a reply forever.
                    let Some(config) = config.as_ref() else {
                        return responder.respond_with_internal_error(
                            "this stub declares no configuration options",
                        );
                    };
                    if let Some(gate) = config.holding(&request.value) {
                        let config = config.clone();
                        return connection.spawn(async move {
                            gate.wait().await;
                            responder.respond_with_result(config.answer_set(&request))
                        });
                    }
                    responder.respond_with_result(config.answer_set(&request))
                })
                .await
                .if_request(async |request: SetSessionModeRequest, responder| {
                    // Answered only when modes are declared, or the negative test would pass
                    // wrongly.
                    if !declares_modes {
                        return Err(anyhow!("this stub declares no modes").into());
                    }
                    if let Some(log) = mode_log.as_ref() {
                        log.record(request.mode_id.to_string());
                        if log.announces_sets {
                            connection.send_notification(SessionNotification::new(
                                request.session_id.clone(),
                                SessionUpdate::CurrentModeUpdate(CurrentModeUpdate::new(
                                    request.mode_id.clone(),
                                )),
                            ))?;
                        }
                    }
                    responder.respond(SetSessionModeResponse::default())
                })
                .await
                .if_request(async |request: LoadSessionRequest, responder| {
                    // Unreachable unless advertised, or the negative test would pass wrongly.
                    let Some(loads) = loads.filter(|_| advertises_load) else {
                        return responder.respond_with_result(Err(
                            agent_client_protocol::Error::method_not_found(),
                        ));
                    };
                    loads
                        .servers
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(request.mcp_servers.clone());
                    system_prompts.record("session/load", request.system_prompt.as_ref());
                    setups.record(
                        "session/load",
                        &request.mcp_servers,
                        &request.additional_directories,
                    );
                    if loads.record(&request.session_id.to_string(), request.cwd.clone()) {
                        // A real agent replays the conversation before answering, on the channel
                        // the next turn arrives on.
                        for text in loads.replay() {
                            connection.send_notification(SessionNotification::new(
                                request.session_id.clone(),
                                SessionUpdate::AgentMessageChunk(ContentChunk::new(
                                    text.as_str().into(),
                                )),
                            ))?;
                        }
                        let response = LoadSessionResponse::new();
                        let response = if declares_modes {
                            response.modes(declared_modes())
                        } else {
                            response
                        };
                        responder.respond(response)
                    } else {
                        responder.respond_with_result(Err(
                            agent_client_protocol::Error::invalid_params().data("no such session"),
                        ))
                    }
                })
                .await
                .if_request(async |request: ResumeSessionRequest, responder| {
                    let Some(resumes) = resumes.filter(|_| advertises_resume) else {
                        return responder.respond_with_result(Err(
                            agent_client_protocol::Error::method_not_found(),
                        ));
                    };
                    resumes
                        .servers
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(request.mcp_servers.clone());
                    system_prompts.record("session/resume", request.system_prompt.as_ref());
                    setups.record(
                        "session/resume",
                        &request.mcp_servers,
                        &request.additional_directories,
                    );
                    if resumes.record(&request.session_id.to_string(), request.cwd.clone()) {
                        responder.respond(ResumeSessionResponse::new())
                    } else {
                        responder.respond_with_result(Err(
                            agent_client_protocol::Error::invalid_params().data("no such session"),
                        ))
                    }
                })
                .await
                .if_request(async |request: PromptRequest, responder| {
                    if let Some(config) = config.as_ref() {
                        config.record_turn(&request.session_id.to_string());
                    }
                    let brief = brief_for.is_some_and(|answers_briefly| {
                        matches!(request.prompt.as_slice(), [ContentBlock::Text(block)] if answers_briefly(&block.text))
                    });
                    prompts.record(request.prompt.clone());
                    // An agent refusing the turn outright (expired credential, 429, exhausted
                    // quota).
                    if let Some(message) = prompt_error {
                        let refusal = Err(agent_client_protocol::Error::internal_error().data(message));
                        return match gate {
                            Some(gate) => connection.spawn(async move {
                                gate.wait().await;
                                responder.respond_with_result(refusal)
                            }),
                            None => responder.respond_with_result(refusal),
                        };
                    }
                    // Spawned: a handler parked on the gate inside the dispatch loop could never
                    // receive the `session/cancel` that releases it.
                    let session = request.session_id.clone();
                    let turn = turns.next(&session);
                    let cancelled = cancels.gate_for(&session.to_string());
                    let cancels = cancels.clone();
                    let peer = connection.clone();
                    connection.spawn(async move {
                        if let Some(gate) = gate {
                            // Whichever lands first decides how the turn ends.
                            tokio::select! {
                                () = gate.wait() => {}
                                () = cancelled.wait() => {
                                    cancels.clear_gate(&session.to_string());
                                    return responder
                                        .respond(PromptResponse::new(StopReason::Cancelled));
                                }
                            }
                        }
                        if brief {
                            peer.send_notification(SessionNotification::new(
                                session.clone(),
                                SessionUpdate::AgentMessageChunk(ContentChunk::new(
                                    LIST_STRESS_BRIEF_REPLY.into(),
                                )),
                            ))?;
                            cancels.clear_gate(&session.to_string());
                            return responder.respond(PromptResponse::new(StopReason::EndTurn));
                        }
                        // A paced reply streams behind a finished step, which a
                        // client's streaming list case opens from the working line.
                        let paced = !pace.every.is_zero();
                        if paced {
                            raise_tool_call(&peer, session.clone(), tool_output, turn)?;
                        }
                        for chunk in chunks.iter().cycle().take(chunks.len() * pace.rounds) {
                            if !pace.every.is_zero() {
                                tokio::time::sleep(pace.every).await;
                            }
                            peer.send_notification(SessionNotification::new(
                                session.clone(),
                                SessionUpdate::AgentMessageChunk(ContentChunk::new(
                                    (*chunk).into(),
                                )),
                            ))?;
                        }
                        if !paced {
                            raise_tool_call(&peer, session.clone(), tool_output, turn)?;
                        }
                        if changes {
                            raise_changes(&peer, session.clone(), turn)?;
                        }
                        // The agent moving its own mode mid-turn, unasked.
                        if prompt_modes.is_some() {
                            raise_mode_change(&peer, session.clone())?;
                        }
                        cancels.clear_gate(&session.to_string());
                        responder.respond(PromptResponse::new(StopReason::EndTurn))
                    })
                })
                .await
                .if_notification(async |notification: CancelNotification| {
                    // A real agent stops the work; this one only has to end the
                    // turn the way a stopped one does.
                    cancel_log.record(notification.session_id.to_string());
                    cancels
                        .gate_for(&notification.session_id.to_string())
                        .open();
                    Ok(())
                })
                .await
                .if_response_to::<CreateElicitationRequest, _>(async |result, router| {
                    router.route_with_result(result)
                })
                .await
                .if_response_to::<RequestPermissionRequest, _>(async |result, router| {
                    router.route_with_result(result)
                })
                .await
                .if_request(async |_request: crate::acp::ListAvailableModels, responder| {
                    match config.as_ref().and_then(|stub| stub.catalogue.clone()) {
                        Some(ModelList::Answer(body)) => responder
                            .respond(crate::acp::ListedModelsReply(body.as_ref().clone())),
                        Some(ModelList::Stall) => connection.spawn(async move {
                            std::future::pending::<()>().await;
                            drop(responder);
                            Ok(())
                        }),
                        Some(ModelList::Refuse) | None => responder.respond_with_result(Err(
                            agent_client_protocol::Error::method_not_found(),
                        )),
                    }
                })
                .await
                .otherwise_ignore()
        },
        agent_client_protocol::on_receive_dispatch!(),
    )
}

/// What a permission-asking stub was told, in arrival order.
///
/// The claim under test is that the *daemon* selected nothing, so what the
/// agent received back has to be observable: an empty log after a turn was
/// driven means nobody answered, which is exactly the auto-approve responder
/// being gone.
#[derive(Clone, Debug, Default)]
pub struct PermissionLog {
    outcomes: Arc<std::sync::Mutex<Vec<RequestPermissionOutcome>>>,
}

impl PermissionLog {
    /// An empty log.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Every outcome handed back to the agent, in arrival order.
    #[must_use]
    pub fn outcomes(&self) -> Vec<RequestPermissionOutcome> {
        self.outcomes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The option ids handed back to the agent, in arrival order.
    #[must_use]
    pub fn selected(&self) -> Vec<String> {
        self.outcomes()
            .into_iter()
            .filter_map(|outcome| match outcome {
                RequestPermissionOutcome::Selected(selected) => {
                    Some(selected.option_id.to_string())
                }
                _ => None,
            })
            .collect()
    }

    fn record(&self, outcome: RequestPermissionOutcome) {
        self.outcomes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(outcome);
    }
}

/// The call id [`asking_stub_runner`] asks about, and reports the call under.
///
/// One constant rather than two literals: a test tying the permission entry to
/// the tool-call entry is asserting they carry the *same* id, and two spellings
/// of it would let that assertion pass by coincidence.
pub const PROPOSED_CALL_ID: &str = "tool-1";

/// What a request [`asking_stub_runner`] raises says about the call behind it.
///
/// Default is the adapter that described nothing — a title and a kind, which is
/// all ACP obliges it to send and the case every permission test predating the
/// carriage of content exercises. Give it content and the stub both *asks* with
/// it and *reports the call* with it afterwards, the duplication a real adapter
/// produces and the reason `tool_call_id` is on the wire.
#[derive(Debug, Clone, Default)]
pub struct StubProposal {
    /// What the call would write or run.
    pub content: Vec<ToolCallContent>,
    /// The files the call would touch.
    pub locations: Vec<ToolCallLocation>,
    /// Whether the call is reported, pending, right before permission for it is asked.
    pub announced: bool,
}

impl StubProposal {
    /// Nothing to say about the call — the request carries no content keys at
    /// all, rather than empty ones, so the fold sees what a terse adapter sends.
    fn is_silent(&self) -> bool {
        self.content.is_empty() && self.locations.is_empty()
    }
}

/// The proposal the describing stub raises: the file it means to write, the
/// prose it means to write it for, and the path it names.
///
/// One fixture rather than one per caller, because the Rust test and the
/// browser fixture assert about the *same* proposal from opposite ends of the
/// wire — the daemon's fold on one side, what the card drew on the other. Two
/// spellings of it would let either side pass against a change the other never
/// saw.
pub fn writing_main() -> StubProposal {
    StubProposal {
        content: vec![
            ToolCallContent::from("Replacing the entry point"),
            ToolCallContent::Diff(Diff::new("src/main.rs", "fn main() {}\n").old_text("")),
        ],
        locations: vec![ToolCallLocation::new("src/main.rs")],
        announced: false,
    }
}

/// A stub that asks permission before it will answer a prompt, recording what
/// it was told into `asked`.
///
/// The one stub whose turn *blocks* on the daemon rather than on a [`Gate`]: with the
/// auto-approve responder deleted, the prompt it is answering cannot finish
/// until some client sends `_sh.uniji/permission/respond`. That is what makes the
/// invariant testable rather than merely readable.
pub(crate) fn asking_stub_agent(
    id_prefix: &'static str,
    asked: PermissionLog,
    proposal: StubProposal,
) -> impl ConnectTo<Client> + use<> {
    let next_session = AtomicU64::new(1);
    let turns = TurnCounter::default();

    Agent.v1().name("asking-stub-agent").on_receive_dispatch(
        async move |dispatch: v1::Dispatch, connection: v1::ConnectionTo<Client>| {
            let connection = connection.into_raw();
            let asked = asked.clone();
            let proposal = proposal.clone();
            MatchDispatch::new(dispatch.into_raw())
                .if_request(async |request: InitializeRequest, responder| {
                    responder.respond(InitializeResponse::new(request.protocol_version))
                })
                .await
                .if_request(async |_request: NewSessionRequest, responder| {
                    let n = next_session.fetch_add(1, Ordering::SeqCst);
                    responder.respond(NewSessionResponse::new(format!("{id_prefix}-{n}")))
                })
                .await
                .if_request(async |request: PromptRequest, responder| {
                    // Spawned: a dispatch handler blocking on a response holds the loop that would
                    // deliver it, so `block_task` is legal only out here.
                    let asked = asked.clone();
                    let proposal = proposal.clone();
                    let session = request.session_id.clone();
                    let call_id = turn_call_id(PROPOSED_CALL_ID, turns.next(&session));
                    let peer = connection.clone();
                    connection.spawn(async move {
                        let mut fields = ToolCallUpdateFields::new()
                            .title("Write src/main.rs".to_string())
                            .kind(ToolKind::Edit);
                        if !proposal.is_silent() {
                            fields = fields
                                .content(proposal.content.clone())
                                .locations(proposal.locations.clone());
                        }
                        if proposal.announced {
                            peer.send_notification(SessionNotification::new(
                                session.clone(),
                                SessionUpdate::ToolCall(
                                    ToolCall::new(call_id.clone(), "Edit")
                                        .kind(ToolKind::Edit)
                                        .status(ToolCallStatus::Pending),
                                ),
                            ))?;
                        }
                        let answered = peer
                            .send_request(RequestPermissionRequest::new(
                                session.clone(),
                                ToolCallUpdate::new(call_id.clone(), fields),
                                vec![
                                    PermissionOption::new(
                                        "allow",
                                        "Allow",
                                        PermissionOptionKind::AllowOnce,
                                    ),
                                    PermissionOption::new(
                                        "always",
                                        "Always allow",
                                        PermissionOptionKind::AllowAlways,
                                    ),
                                    PermissionOption::new(
                                        "reject",
                                        "Reject",
                                        PermissionOptionKind::RejectOnce,
                                    ),
                                ],
                            ))
                            .block_task()
                            .await?;
                        asked.record(answered.outcome);
                        // The call itself, once it was allowed, re-sending the content
                        // the request carried, as a real adapter does.
                        if !proposal.is_silent() {
                            peer.send_notification(SessionNotification::new(
                                session.clone(),
                                SessionUpdate::ToolCall(
                                    ToolCall::new(call_id, "Write src/main.rs")
                                        .kind(ToolKind::Edit)
                                        .status(ToolCallStatus::Completed)
                                        .content(proposal.content.clone())
                                        .locations(proposal.locations.clone()),
                                ),
                            ))?;
                        }
                        for chunk in CHUNKS {
                            peer.send_notification(SessionNotification::new(
                                session.clone(),
                                SessionUpdate::AgentMessageChunk(ContentChunk::new(chunk.into())),
                            ))?;
                        }
                        responder.respond(PromptResponse::new(StopReason::EndTurn))
                    })
                })
                .await
                // This stub sends a request of its own, and `otherwise_ignore` would drop its
                // response, cancelling the agent's waiter.
                .if_response_to::<RequestPermissionRequest, _>(async |result, router| {
                    router.route_with_result(result)
                })
                .await
                .otherwise_ignore()
        },
        agent_client_protocol::on_receive_dispatch!(),
    )
}

/// A runner backing an adapter that asks permission on every prompt.
pub fn asking_stub_runner(
    id_prefix: &'static str,
    asked: PermissionLog,
    proposal: StubProposal,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let asked = asked.clone();
        let proposal = proposal.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                asking_stub_agent(id_prefix, asked, proposal),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// The ACP sessions a lifecycle stub was asked to close, delete, archive and unarchive.
#[derive(Clone, Debug, Default)]
pub struct LifecycleLog {
    closed: Arc<std::sync::Mutex<Vec<String>>>,
    deleted: Arc<std::sync::Mutex<Vec<String>>>,
    archived: Arc<std::sync::Mutex<Vec<String>>>,
    unarchived: Arc<std::sync::Mutex<Vec<String>>>,
}

impl LifecycleLog {
    /// An empty log.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The ACP sessions closed, in arrival order.
    #[must_use]
    pub fn closed(&self) -> Vec<String> {
        self.closed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The ACP sessions deleted, in arrival order.
    #[must_use]
    pub fn deleted(&self) -> Vec<String> {
        self.deleted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The ACP sessions archived, in arrival order.
    #[must_use]
    pub fn archived(&self) -> Vec<String> {
        self.archived
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The ACP sessions unarchived, in arrival order.
    #[must_use]
    pub fn unarchived(&self) -> Vec<String> {
        self.unarchived
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record(list: &std::sync::Mutex<Vec<String>>, session_id: String) {
        list.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(session_id);
    }
}

/// An agent advertising `sessionCapabilities.close` and `.delete` when
/// `advertises`, recording every `session/close` and `session/delete` either way.
pub(crate) fn lifecycle_stub_agent(
    id_prefix: &'static str,
    log: LifecycleLog,
    advertises: bool,
) -> impl ConnectTo<Client> + use<> {
    let next_session = AtomicU64::new(1);
    Agent.v1().name("lifecycle-stub-agent").on_receive_dispatch(
        async move |dispatch: v1::Dispatch, _: v1::ConnectionTo<Client>| {
            let log = log.clone();
            MatchDispatch::new(dispatch.into_raw())
                .if_request(async |request: InitializeRequest, responder| {
                    let sessions = if advertises {
                        SessionCapabilities::new()
                            .close(SessionCloseCapabilities::new())
                            .delete(SessionDeleteCapabilities::new())
                    } else {
                        SessionCapabilities::new()
                    };
                    responder.respond(
                        InitializeResponse::new(request.protocol_version).agent_capabilities(
                            AgentCapabilities::new().session_capabilities(sessions),
                        ),
                    )
                })
                .await
                .if_request(async |_request: NewSessionRequest, responder| {
                    let n = next_session.fetch_add(1, Ordering::SeqCst);
                    responder.respond(NewSessionResponse::new(format!("{id_prefix}-{n}")))
                })
                .await
                .if_request(async |_request: PromptRequest, responder| {
                    responder.respond(PromptResponse::new(StopReason::EndTurn))
                })
                .await
                .if_request(async |request: CloseSessionRequest, responder| {
                    LifecycleLog::record(&log.closed, request.session_id.to_string());
                    responder.respond(CloseSessionResponse::new())
                })
                .await
                .if_request(async |request: DeleteSessionRequest, responder| {
                    LifecycleLog::record(&log.deleted, request.session_id.to_string());
                    responder.respond(DeleteSessionResponse::new())
                })
                .await
                .otherwise_ignore()
        },
        agent_client_protocol::on_receive_dispatch!(),
    )
}

/// A runner whose agent advertises `session/close`
/// and `session/delete` when `advertises`, and records both either way in `log`.
pub fn lifecycle_stub_runner(
    id_prefix: &'static str,
    log: LifecycleLog,
    advertises: bool,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let log = log.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                lifecycle_stub_agent(id_prefix, log, advertises),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// An agent advertising `sessionCapabilities.close` and `.archive`, recording
/// every `session/close`, `session/archive` and `session/unarchive`.
pub(crate) fn archiving_stub_agent(
    id_prefix: &'static str,
    log: LifecycleLog,
) -> impl ConnectTo<Client> + use<> {
    let next_session = AtomicU64::new(1);
    Agent.v1().name("archiving-stub-agent").on_receive_dispatch(
        async move |dispatch: v1::Dispatch, _: v1::ConnectionTo<Client>| {
            let log = log.clone();
            MatchDispatch::new(dispatch.into_raw())
                .if_request(async |request: InitializeRequest, responder| {
                    responder.respond(
                        InitializeResponse::new(request.protocol_version).agent_capabilities(
                            AgentCapabilities::new().session_capabilities(
                                SessionCapabilities::new()
                                    .close(SessionCloseCapabilities::new())
                                    .archive(SessionArchiveCapabilities::new()),
                            ),
                        ),
                    )
                })
                .await
                .if_request(async |_request: NewSessionRequest, responder| {
                    let n = next_session.fetch_add(1, Ordering::SeqCst);
                    responder.respond(NewSessionResponse::new(format!("{id_prefix}-{n}")))
                })
                .await
                .if_request(async |_request: PromptRequest, responder| {
                    responder.respond(PromptResponse::new(StopReason::EndTurn))
                })
                .await
                .if_request(async |request: CloseSessionRequest, responder| {
                    LifecycleLog::record(&log.closed, request.session_id.to_string());
                    responder.respond(CloseSessionResponse::new())
                })
                .await
                .if_request(async |request: ArchiveSessionRequest, responder| {
                    LifecycleLog::record(&log.archived, request.session_id.to_string());
                    responder.respond(ArchiveSessionResponse::new())
                })
                .await
                .if_request(async |request: UnarchiveSessionRequest, responder| {
                    LifecycleLog::record(&log.unarchived, request.session_id.to_string());
                    responder.respond(UnarchiveSessionResponse::new())
                })
                .await
                .otherwise_ignore()
        },
        agent_client_protocol::on_receive_dispatch!(),
    )
}

/// A runner whose agent advertises `session/archive`, recording every archive
/// and unarchive in `log`.
pub fn archiving_stub_runner(id_prefix: &'static str, log: LifecycleLog) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let log = log.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                archiving_stub_agent(id_prefix, log),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// An agent whose login lapses during its first turn: it sends ACP's
/// `auth/status_update` reading `unauthenticated` and ends that turn, then
/// refuses every later prompt with `AUTH_REQUIRED`.
pub(crate) fn signing_out_stub_agent() -> impl ConnectTo<Client> + use<> {
    let prompts = AtomicU64::new(0);
    Agent
        .v1()
        .name("signing-out-stub-agent")
        .on_receive_dispatch(
            async move |dispatch: v1::Dispatch, cx: v1::ConnectionTo<Client>| {
                MatchDispatch::new(dispatch.into_raw())
                    .if_request(async |request: InitializeRequest, responder| {
                        responder.respond(InitializeResponse::new(request.protocol_version))
                    })
                    .await
                    .if_request(async |_request: NewSessionRequest, responder| {
                        responder.respond(NewSessionResponse::new("signed-in-1"))
                    })
                    .await
                    .if_request(async |_request: PromptRequest, responder| {
                        if prompts.fetch_add(1, Ordering::SeqCst) > 0 {
                            return responder.respond_with_result(Err(
                                agent_client_protocol::Error::auth_required(),
                            ));
                        }
                        cx.send_notification(AuthStatusUpdateNotification::new(
                            AuthState::Unauthenticated,
                        ))?;
                        responder.respond(PromptResponse::new(StopReason::EndTurn))
                    })
                    .await
                    .otherwise_ignore()
            },
            agent_client_protocol::on_receive_dispatch!(),
        )
}

/// A runner whose agent signs out during its first turn and refuses every later prompt.
pub fn signing_out_stub_runner() -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                signing_out_stub_agent(),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// The session a `session/fork` named, and its `_meta`.
pub type Forked = (String, Option<Meta>);

/// Every `session/fork` a [`forking_stub_runner`] answered: the session it
/// forked and the `_meta` it carried. Also what it was asked to close, how
/// many sessions it created, and the gate a `hold` prompt waits on.
#[derive(Clone, Debug)]
pub struct ForkLog {
    forks: Arc<std::sync::Mutex<Vec<Forked>>>,
    closed: Arc<std::sync::Mutex<Vec<String>>>,
    created: Arc<AtomicU64>,
    cancelled: Gate,
    released: Gate,
    refuses: bool,
    servers: Arc<std::sync::Mutex<Vec<Vec<McpServer>>>>,
    system_prompts: SystemPromptLog,
}

impl Default for ForkLog {
    fn default() -> Self {
        Self {
            system_prompts: SystemPromptLog::default(),
            servers: Arc::default(),
            forks: Arc::default(),
            closed: Arc::default(),
            created: Arc::default(),
            cancelled: Gate::closed(),
            released: Gate::closed(),
            refuses: false,
        }
    }
}

impl ForkLog {
    /// A log whose agent forks every session it is asked to.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A log whose agent offers and records `systemPrompt` through `system_prompts`.
    #[must_use]
    pub fn with_system_prompts(system_prompts: SystemPromptLog) -> Self {
        Self {
            system_prompts,
            ..Self::default()
        }
    }

    /// Each fork asked for: the source's ACP session id and the request's `_meta`.
    #[must_use]
    pub fn forks(&self) -> Vec<Forked> {
        self.forks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The ACP sessions closed, in arrival order.
    #[must_use]
    pub fn closed(&self) -> Vec<String> {
        self.closed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// A log whose agent refuses every `session/fork`.
    #[must_use]
    pub fn refusing() -> Self {
        Self {
            refuses: true,
            ..Self::default()
        }
    }

    /// Lets a `hold until released` turn end once it has been cancelled.
    pub fn release_held(&self) {
        self.released.open();
    }

    /// The `mcpServers` each `session/new` and `session/fork` carried, in
    /// arrival order.
    #[must_use]
    pub fn servers(&self) -> Vec<Vec<McpServer>> {
        self.servers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record_servers(&self, servers: &[McpServer]) {
        self.servers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(servers.to_vec());
    }

    /// `session/new` requests answered.
    #[must_use]
    pub fn created(&self) -> u64 {
        self.created.load(Ordering::SeqCst)
    }

    fn record_close(&self, session_id: String) {
        self.closed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(session_id);
    }

    fn record(&self, session_id: String, meta: Option<Meta>) {
        self.forks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((session_id, meta));
    }
}

/// An agent named `name` advertising `sessionCapabilities.fork` and `close`,
/// answering each prompt with one agent message stamped `am-<n>`, except a
/// `hold` prompt, which runs until `session/cancel`, and a
/// `hold until released` one, which also waits for [`ForkLog::release_held`].
pub(crate) fn forking_stub_agent(
    id_prefix: &'static str,
    name: String,
    log: ForkLog,
) -> impl ConnectTo<Client> + use<> {
    let next_session = Arc::new(AtomicU64::new(1));
    let next_message = Arc::new(AtomicU64::new(1));
    Agent.v1().name("forking-stub-agent").on_receive_dispatch(
        async move |dispatch: v1::Dispatch, connection: v1::ConnectionTo<Client>| {
            let connection = connection.into_raw();
            let log = log.clone();
            let name = name.clone();
            let next_session = next_session.clone();
            let next_message = next_message.clone();
            MatchDispatch::new(dispatch.into_raw())
                .if_request(async |request: InitializeRequest, responder| {
                    responder.respond(
                        InitializeResponse::new(request.protocol_version)
                            .agent_info(Implementation::new(name, "0.0.0"))
                            .agent_capabilities(
                                AgentCapabilities::new().session_capabilities(
                                    log.system_prompts.offering(
                                        SessionCapabilities::new()
                                            .fork(SessionForkCapabilities::new())
                                            .close(SessionCloseCapabilities::new()),
                                    ),
                                ),
                            ),
                    )
                })
                .await
                .if_request(async |request: NewSessionRequest, responder| {
                    log.record_servers(&request.mcp_servers);
                    log.system_prompts
                        .record("session/new", request.system_prompt.as_ref());
                    log.created.fetch_add(1, Ordering::SeqCst);
                    let n = next_session.fetch_add(1, Ordering::SeqCst);
                    responder.respond(NewSessionResponse::new(format!("{id_prefix}-{n}")))
                })
                .await
                .if_request(async |request: CloseSessionRequest, responder| {
                    log.record_close(request.session_id.to_string());
                    responder.respond(CloseSessionResponse::new())
                })
                .await
                .if_notification(async |_notification: CancelNotification| {
                    log.cancelled.open();
                    Ok(())
                })
                .await
                .if_request(async |request: ForkSessionRequest, responder| {
                    log.record_servers(&request.mcp_servers);
                    log.system_prompts
                        .record("session/fork", request.system_prompt.as_ref());
                    log.record(request.session_id.to_string(), request.meta);
                    if log.refuses {
                        return responder.respond_with_result(Err(
                            agent_client_protocol::Error::internal_error(),
                        ));
                    }
                    let n = next_session.fetch_add(1, Ordering::SeqCst);
                    responder.respond(ForkSessionResponse::new(format!("{id_prefix}-{n}")))
                })
                .await
                .if_request(async |request: PromptRequest, responder| {
                    let held = match request.prompt.as_slice() {
                        [ContentBlock::Text(block)] if block.text == "hold" => Some(None),
                        [ContentBlock::Text(block)] if block.text == "hold until released" => {
                            Some(Some(log.released.clone()))
                        }
                        _ => None,
                    };
                    if let Some(released) = held {
                        let cancelled = log.cancelled.clone();
                        connection.spawn(async move {
                            cancelled.wait().await;
                            if let Some(released) = released {
                                released.wait().await;
                            }
                            responder.respond(PromptResponse::new(StopReason::Cancelled))
                        })?;
                        return Ok(());
                    }
                    let n = next_message.fetch_add(1, Ordering::SeqCst);
                    connection.send_notification(SessionNotification::new(
                        request.session_id,
                        SessionUpdate::AgentMessageChunk(
                            ContentChunk::new("answered".into())
                                .message_id(MessageId::new(format!("am-{n}"))),
                        ),
                    ))?;
                    responder.respond(PromptResponse::new(StopReason::EndTurn))
                })
                .await
                .otherwise_ignore()
        },
        agent_client_protocol::on_receive_dispatch!(),
    )
}

/// A runner whose agent advertises `session/fork` and reports itself as `name`,
/// recording each fork in `log`.
pub fn forking_stub_runner(id_prefix: &'static str, name: String, log: ForkLog) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let log = log.clone();
        let name = name.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                forking_stub_agent(id_prefix, name, log),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// The client capabilities an agent was initialized with.
#[derive(Clone, Debug, Default)]
pub struct CapabilityLog {
    initialized: Arc<std::sync::Mutex<Option<ClientCapabilities>>>,
}

impl CapabilityLog {
    /// What `initialize` carried, or `None` before it arrived.
    #[must_use]
    pub fn client_capabilities(&self) -> Option<ClientCapabilities> {
        self.initialized
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record(&self, capabilities: ClientCapabilities) {
        *self
            .initialized
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(capabilities);
    }
}

/// What an eliciting stub was answered, and what its client declared.
#[derive(Clone, Debug, Default)]
pub struct ElicitationLog {
    responses: Arc<std::sync::Mutex<Vec<CreateElicitationResponse>>>,
    refusals: Arc<std::sync::Mutex<Vec<agent_client_protocol::Error>>>,
    /// The capabilities the stub's `initialize` carried.
    pub capabilities: CapabilityLog,
}

impl ElicitationLog {
    /// An empty log.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Every answer to an elicitation, in arrival order.
    #[must_use]
    pub fn responses(&self) -> Vec<CreateElicitationResponse> {
        self.responses
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Every error an elicitation was answered with, in arrival order.
    #[must_use]
    pub fn refusals(&self) -> Vec<agent_client_protocol::Error> {
        self.refusals
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Logs the answer and says it as the stub's reply text.
    fn note(
        &self,
        answer: Result<CreateElicitationResponse, agent_client_protocol::Error>,
    ) -> String {
        match answer {
            Ok(response) => {
                let text = format!(
                    "answered: {}",
                    serde_json::to_string(&response).unwrap_or_default()
                );
                self.responses
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(response);
                text
            }
            Err(error) => {
                let text = format!("refused: {}", error.message);
                self.refusals
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(error);
                text
            }
        }
    }
}

/// Which form an eliciting stub asks with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ElicitationShape {
    /// The form claude-agent-acp raises for `AskUserQuestion`.
    Claude,
    /// The form codex-acp raises, with its auto-resolution `_meta`.
    Codex,
    /// A number, an integer and a boolean property, which only a typed form carries.
    Typed,
    /// A companion naming a property the form does not have.
    DanglingCompanion,
    /// A property of a type no form control can show.
    Unrepresentable,
    /// A URL-mode request, which the daemon never advertises.
    Url,
    /// [`Self::Claude`]'s form scoped to a request rather than a session.
    RequestScoped,
    /// [`Self::Claude`]'s form, dropped unanswered after a short wait.
    Abandoning,
    /// Two elicitations raised in one turn and never answered by the agent's
    /// side; [`exiting_eliciting_runner`] exits under them.
    Exiting,
}

/// The tool call an eliciting stub scopes its elicitation to.
pub const ELICITATION_CALL_ID: &str = "tool-ask";
/// How a stub reports a typed failure: as a `session_info_update` before an
/// ordinary end, or as the `_meta` of the prompt response that ends the turn.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum FailureDelivery {
    /// A `session_info_update`, then an ordinary end.
    Update,
    /// The `_meta` of the prompt response.
    Response,
    /// An update between two idless text chunks of the same turn.
    BetweenChunks,
}

/// The `rate_limited` payload claude-agent-acp attaches, as it words it.
#[must_use]
pub(crate) fn rate_limited_failure() -> serde_json::Value {
    serde_json::json!({"jetbrains": {"air": {"version": 1, "sessionFailure": {
        "id": "turn-1:error", "revision": 1, "category": "limit", "severity": "error",
        "title": "Claude is temporarily rate limited.", "reason": "rate_limit",
        "actions": ["retry"]
    }}}})
}

/// A stub whose every turn reports [`rate_limited_failure`].
pub(crate) fn session_failure_stub_agent(
    delivery: FailureDelivery,
) -> impl ConnectTo<Client> + use<> {
    Agent
        .v1()
        .name("session-failure-stub-agent")
        .on_receive_dispatch(
            async move |dispatch: v1::Dispatch, cx: v1::ConnectionTo<Client>| {
                MatchDispatch::new(dispatch.into_raw())
                    .if_request(async |request: InitializeRequest, responder| {
                        responder.respond(InitializeResponse::new(request.protocol_version))
                    })
                    .await
                    .if_request(async |_request: NewSessionRequest, responder| {
                        responder.respond(NewSessionResponse::new("failing-1"))
                    })
                    .await
                    .if_request(async |request: PromptRequest, responder| {
                        let meta = stub_meta(rate_limited_failure());
                        match delivery {
                            FailureDelivery::Update => {
                                cx.send_notification(SessionNotification::new(
                                    request.session_id,
                                    SessionUpdate::SessionInfoUpdate(
                                        agent_client_protocol::v1::schema::SessionInfoUpdate::new()
                                            .meta(meta),
                                    ),
                                ))?;
                                responder.respond(PromptResponse::new(StopReason::EndTurn))
                            }
                            FailureDelivery::Response => responder
                                .respond(PromptResponse::new(StopReason::EndTurn).meta(meta)),
                            FailureDelivery::BetweenChunks => {
                                let chunk = |text: &str| {
                                    SessionNotification::new(
                                        request.session_id.clone(),
                                        SessionUpdate::AgentMessageChunk(ContentChunk::new(
                                            ContentBlock::from(text),
                                        )),
                                    )
                                };
                                cx.send_notification(chunk("before"))?;
                                cx.send_notification(SessionNotification::new(
                                    request.session_id.clone(),
                                    SessionUpdate::SessionInfoUpdate(
                                        agent_client_protocol::v1::schema::SessionInfoUpdate::new()
                                            .meta(meta),
                                    ),
                                ))?;
                                cx.send_notification(chunk("after"))?;
                                responder.respond(PromptResponse::new(StopReason::EndTurn))
                            }
                        }
                    })
                    .await
                    .otherwise_ignore()
            },
            agent_client_protocol::on_receive_dispatch!(),
        )
}

/// A runner whose agent ends each turn with a rate-limit failure, delivered as
/// `delivery` says.
pub fn session_failure_stub_runner(delivery: FailureDelivery) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                session_failure_stub_agent(delivery),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// claude-agent-acp's title for an `AskUserQuestion` call asking several questions.
pub const ELICITATION_CALL_TITLE: &str = "Asking for your input";
/// The message every stub elicitation carries.
pub const ELICITATION_MESSAGE: &str = "A few questions before I continue";
pub(crate) const ABANDON_AFTER: std::time::Duration = std::time::Duration::from_millis(200);

fn stub_meta(value: serde_json::Value) -> Meta {
    match value {
        serde_json::Value::Object(map) => map,
        _ => Meta::new(),
    }
}

fn claude_custom(target: &str) -> StringPropertySchema {
    StringPropertySchema::new()
        .title("Other".to_string())
        .description("Type your own answer… (optional).".to_string())
        .meta(stub_meta(serde_json::json!({
            "_askUserQuestionCustomAnswer": {"questionId": target, "isCustomAnswer": true}
        })))
}

fn titled(values: &[&str]) -> Vec<EnumOption> {
    values
        .iter()
        .map(|value| EnumOption::new(*value, *value))
        .collect()
}

fn claude_form() -> ElicitationSchema {
    let regions: Vec<String> = (1..=30).map(|n| format!("region-{n}")).collect();
    let regions: Vec<&str> = regions.iter().map(String::as_str).collect();
    ElicitationSchema::new()
        .property(
            "question_0",
            StringPropertySchema::new()
                .title("Store".to_string())
                .description("Which store?".to_string())
                .one_of(titled(&["Postgres", "SQLite"])),
            false,
        )
        .property("question_0_custom", claude_custom("question_0"), false)
        .property(
            "question_1",
            MultiSelectPropertySchema::titled(titled(&["Redis, not Memcached", "None"]))
                .title("Cache".to_string())
                .description("Which cache?".to_string()),
            false,
        )
        .property("question_1_custom", claude_custom("question_1"), false)
        .property(
            "question_2",
            StringPropertySchema::new()
                .title("Region".to_string())
                .description("Which region?".to_string())
                .one_of(titled(&regions)),
            false,
        )
        .property("question_2_custom", claude_custom("question_2"), false)
}

fn codex_form() -> ElicitationSchema {
    ElicitationSchema::new()
        .property(
            "store",
            StringPropertySchema::new()
                .title("Which store?".to_string())
                .description("Store".to_string())
                .one_of(vec![
                    EnumOption::new("Postgres", "Postgres"),
                    EnumOption::new("SQLite", "SQLite"),
                    EnumOption::new("Other", "Other")
                        .description("Provide a different answer in the note field.".to_string()),
                ])
                .meta(stub_meta(
                    serde_json::json!({"codex": {"isOther": true, "isSecret": false}}),
                )),
            true,
        )
        .property(
            "store_note",
            StringPropertySchema::new()
                .title("Additional answer or note".to_string())
                .meta(stub_meta(serde_json::json!({
                    "codex": {"questionId": "store", "role": "user_note", "isSecret": false}
                }))),
            false,
        )
        .property(
            "name",
            StringPropertySchema::new()
                .title("Project name".to_string())
                .description("Name".to_string())
                .meta(stub_meta(
                    serde_json::json!({"codex": {"isOther": false, "isSecret": false}}),
                )),
            true,
        )
}

fn typed_form() -> ElicitationSchema {
    ElicitationSchema::new()
        .property(
            "n",
            NumberPropertySchema::new().title("How many retries".to_string()),
            true,
        )
        .property(
            "count",
            IntegerPropertySchema::new().title("How many workers".to_string()),
            false,
        )
        .property(
            "ok",
            BooleanPropertySchema::new().title("Proceed".to_string()),
            false,
        )
}

fn dangling_companion_form() -> ElicitationSchema {
    ElicitationSchema::new()
        .property(
            "question_0",
            StringPropertySchema::new()
                .title("Store".to_string())
                .one_of(titled(&["Postgres", "SQLite"])),
            false,
        )
        .property("question_9_custom", claude_custom("question_9"), false)
}

fn unrepresentable_form() -> ElicitationSchema {
    let mut form = ElicitationSchema::new().property(
        "question_0",
        StringPropertySchema::new()
            .title("Store".to_string())
            .one_of(titled(&["Postgres", "SQLite"])),
        false,
    );
    form.properties.insert(
        "where".to_string(),
        ElicitationPropertySchema::Other(OtherElicitationPropertySchema::new(
            "object",
            std::collections::BTreeMap::new(),
        )),
    );
    form
}

fn stub_elicitation(
    shape: ElicitationShape,
    session: SessionId,
    call_id: String,
) -> CreateElicitationRequest {
    let scope = ElicitationSessionScope::new(session).tool_call_id(ToolCallId::new(call_id));
    let (schema, meta) = match shape {
        ElicitationShape::Url => {
            return CreateElicitationRequest::new(
                ElicitationUrlMode::new(scope, "url-1", "https://example.com/sign-in"),
                ELICITATION_MESSAGE,
            );
        }
        ElicitationShape::Claude
        | ElicitationShape::Abandoning
        | ElicitationShape::Exiting
        | ElicitationShape::RequestScoped => (claude_form(), None),
        ElicitationShape::Codex => (
            codex_form(),
            Some(stub_meta(
                serde_json::json!({"codex": {"autoResolutionMs": 60000}}),
            )),
        ),
        ElicitationShape::Typed => (typed_form(), None),
        ElicitationShape::DanglingCompanion => (dangling_companion_form(), None),
        ElicitationShape::Unrepresentable => (unrepresentable_form(), None),
    };
    CreateElicitationRequest::new(ElicitationFormMode::new(scope, schema), ELICITATION_MESSAGE)
        .meta(meta)
}

/// `request` scoped to `prompt`, the one request whose id the conductor between
/// stub and daemon lets through; it refuses any other `-32602`.
fn scoped_to_request(
    mut request: CreateElicitationRequest,
    prompt: v1::schema::RequestId,
) -> CreateElicitationRequest {
    if let v1::schema::ElicitationMode::Form(form) = &mut request.mode {
        form.scope = ElicitationRequestScope::new(prompt).into();
    }
    request
}

/// Streams `answered: <response JSON>` once answered, so a client test can read
/// the agent's side off the transcript.
pub(crate) fn eliciting_stub_agent(
    id_prefix: &'static str,
    asked: ElicitationLog,
    shape: ElicitationShape,
    ask_after: std::time::Duration,
) -> impl ConnectTo<Client> + use<> {
    eliciting_agent(id_prefix, asked, shape, ask_after, None)
}

/// With `steers`, the stub also serves steering, and once the form is answered
/// holds its turn until a steer arrives, so a steer sent after the answer lands
/// in the same turn.
fn eliciting_agent(
    id_prefix: &'static str,
    asked: ElicitationLog,
    shape: ElicitationShape,
    ask_after: std::time::Duration,
    steers: Option<SteerLog>,
) -> impl ConnectTo<Client> + use<> {
    let next_session = AtomicU64::new(1);
    let turns = TurnCounter::default();

    Agent.v1().name("eliciting-stub-agent").on_receive_dispatch(
        async move |dispatch: v1::Dispatch, connection: v1::ConnectionTo<Client>| {
            let connection = connection.into_raw();
            let asked = asked.clone();
            let steers = steers.clone();
            MatchDispatch::new(dispatch.into_raw())
                .if_request(async |request: InitializeRequest, responder| {
                    asked
                        .capabilities
                        .record(request.client_capabilities.clone());
                    responder.respond(advertising_steering(
                        InitializeResponse::new(request.protocol_version),
                        steers.is_some(),
                    ))
                })
                .await
                .if_request(async |request: SteeringRequest, responder| {
                    let Some(steers) = &steers else {
                        return responder.respond_with_result(Err(
                            agent_client_protocol::Error::method_not_found(),
                        ));
                    };
                    let reply = steers.reply();
                    steers.record(request);
                    responder.respond(reply)
                })
                .await
                .if_request(async |_request: NewSessionRequest, responder| {
                    let n = next_session.fetch_add(1, Ordering::SeqCst);
                    responder.respond(NewSessionResponse::new(format!("{id_prefix}-{n}")))
                })
                .await
                .if_request(async |request: PromptRequest, responder| {
                    let asked = asked.clone();
                    let held_for_steer = steers.clone();
                    let session = request.session_id.clone();
                    let call_id = turn_call_id(ELICITATION_CALL_ID, turns.next(&session));
                    let peer = connection.clone();
                    connection.spawn(async move {
                        // claude-agent-acp's `ensureToolCallEmitted`: the call the
                        // elicitation is scoped to surfaces first.
                        peer.send_notification(SessionNotification::new(
                            session.clone(),
                            SessionUpdate::ToolCall(
                                ToolCall::new(call_id.clone(), ELICITATION_CALL_TITLE)
                                    .kind(ToolKind::Other)
                                    .status(ToolCallStatus::Pending),
                            ),
                        ))?;
                        tokio::time::sleep(ask_after).await;
                        if shape == ElicitationShape::Exiting {
                            let first = peer.send_request(stub_elicitation(
                                shape,
                                session.clone(),
                                call_id.clone(),
                            ));
                            let second = peer.send_request(stub_elicitation(
                                shape,
                                session.clone(),
                                call_id,
                            ));
                            let _ = tokio::join!(first.block_task(), second.block_task());
                            return responder.respond(PromptResponse::new(StopReason::EndTurn));
                        }
                        let mut elicitation = stub_elicitation(shape, session.clone(), call_id);
                        if shape == ElicitationShape::RequestScoped {
                            elicitation =
                                scoped_to_request(elicitation, responder.id().clone().into());
                        }
                        let sent = peer.send_request(elicitation);
                        let text = if shape == ElicitationShape::Abandoning {
                            // Dropping it unanswered sends `$/cancel_request`:
                            // agent-client-protocol 2.2.0, src/concepts/cancellation.rs.
                            let _ = tokio::time::timeout(ABANDON_AFTER, sent.block_task()).await;
                            // Held open so the turn-end sweep cannot be what resolves it.
                            tokio::time::sleep(ABANDON_AFTER).await;
                            "abandoned".to_string()
                        } else {
                            asked.note(sent.block_task().await)
                        };
                        peer.send_notification(SessionNotification::new(
                            session.clone(),
                            SessionUpdate::AgentMessageChunk(ContentChunk::new(text.into())),
                        ))?;
                        if let Some(steers) = held_for_steer {
                            hold_until_steered(&steers).await;
                        }
                        responder.respond(PromptResponse::new(StopReason::EndTurn))
                    })
                })
                .await
                .if_response_to::<CreateElicitationRequest, _>(async |result, router| {
                    router.route_with_result(result)
                })
                .await
                .otherwise_ignore()
        },
        agent_client_protocol::on_receive_dispatch!(),
    )
}

/// How long a steering eliciting stub holds an answered turn open for its steer.
const STEER_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

async fn hold_until_steered(steers: &SteerLog) {
    let before = steers.received().len();
    let _ = tokio::time::timeout(STEER_WAIT, async {
        while steers.received().len() == before {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await;
}

/// Where the real adapter puts it: beside the capabilities, not inside them
/// (`crate::steer`).
fn advertising_steering(response: InitializeResponse, steering: bool) -> InitializeResponse {
    if !steering {
        return response;
    }
    response.meta(
        serde_json::json!({"steering": {"supported": true}})
            .as_object()
            .cloned()
            .unwrap_or_default(),
    )
}

/// An eliciting stub that also serves steering, answering each steer as
/// `steers` says, and holding an answered turn open until a steer arrives.
pub fn steering_eliciting_stub_runner(
    id_prefix: &'static str,
    shape: ElicitationShape,
    steers: SteerLog,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let steers = steers.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                eliciting_agent(
                    id_prefix,
                    ElicitationLog::new(),
                    shape,
                    std::time::Duration::ZERO,
                    Some(steers),
                ),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// A runner whose agent, once `ask_after` into each turn, raises an elicitation
/// shaped as `shape` and records the answer in `asked`.
pub fn eliciting_stub_runner(
    id_prefix: &'static str,
    asked: ElicitationLog,
    shape: ElicitationShape,
    ask_after: std::time::Duration,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let asked = asked.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                eliciting_stub_agent(id_prefix, asked, shape, ask_after),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// An [`ElicitationShape::Exiting`] adapter whose connection ends once both of
/// its elicitations are raised, as an adapter process exiting would.
pub fn exiting_eliciting_runner(id_prefix: &'static str, asked: ElicitationLog) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let asked = asked.clone();
        Box::pin(async move {
            let mut events = ctx.state.events_tx.subscribe();
            let both_raised = async move {
                let mut raised = 0;
                while raised < 2 {
                    if let Ok(SequencedEvent {
                        event: uniji_protocol::event::Event::ElicitationRequested(_),
                        ..
                    }) = events.recv().await
                    {
                        raised += 1;
                    }
                }
            };
            tokio::select! {
                result = run_agent_connection(
                    ctx.name,
                    ctx.generation,
                    eliciting_stub_agent(id_prefix, asked, ElicitationShape::Exiting, std::time::Duration::ZERO),
                    TraceLog::new(),
                    ctx.cmd_rx,
                    ctx.state,
                    ctx.ready,
                ) => result,
                () = both_raised => Ok(()),
            }
        }) as BoxFuture<'static, Result<()>>
    })
}

/// The plain stub agent used by tests that do not care about session ids.
#[cfg(test)]
pub(crate) fn plain_stub_agent() -> impl ConnectTo<Client> + use<> {
    stub_agent("stub-session", None)
}

/// A runner backing an adapter with an in-process stub agent.
///
/// `spawns` counts how many times the runner actually ran, which is how the
/// laziness claim is checked: a declared-but-unused adapter must leave it at
/// zero.
pub fn stub_runner(
    id_prefix: &'static str,
    gate: Option<Gate>,
    trace: TraceLog,
    spawns: Arc<AtomicUsize>,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let gate = gate.clone();
        let trace = trace.clone();
        let spawns = spawns.clone();
        Box::pin(async move {
            spawns.fetch_add(1, Ordering::SeqCst);
            run_agent_connection(
                ctx.name,
                ctx.generation,
                stub_agent(id_prefix, gate),
                trace,
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// A runner backing an adapter that records the `cwd` each `session/new`
/// carried into `news` — where the sessions it was asked for actually run.
///
/// `loads` decides whether it advertises `loadSession`, so one runner serves
/// both the fresh path and the two resume fallbacks.
pub fn logging_stub_runner(
    id_prefix: &'static str,
    loads: Option<LoadLog>,
    news: NewSessionLog,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let loads = loads.clone();
        let news = news.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                logging_stub_agent(id_prefix, None, loads, news),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// A runner backing an adapter that advertises the steering extension and
/// answers it as `steers` says.
pub fn steering_stub_runner(
    id_prefix: &'static str,
    gate: Option<Gate>,
    steers: SteerLog,
    prompts: PromptLog,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let gate = gate.clone();
        let steers = steers.clone();
        let prompts = prompts.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                steering_stub_agent(id_prefix, gate, steers, prompts),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// [`stub_runner`] whose agent declares `prompts`' capabilities and records
/// every prompt in it.
pub fn prompt_stub_runner(
    id_prefix: &'static str,
    gate: Option<Gate>,
    prompts: PromptLog,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let gate = gate.clone();
        let prompts = prompts.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                prompt_stub_agent(id_prefix, gate, prompts),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// A runner backing an adapter whose held turns can be cancelled, recording
/// what it was asked to cancel into `cancels`.
pub fn cancellable_stub_runner(
    id_prefix: &'static str,
    gate: Option<Gate>,
    cancels: CancelLog,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let gate = gate.clone();
        let cancels = cancels.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                cancellable_stub_agent(id_prefix, gate, cancels),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// [`cancellable_stub_runner`]'s stub, answering every prompt with one line and
/// no tool call.
pub fn brief_stub_runner(id_prefix: &'static str, gate: Option<Gate>) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let gate = gate.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                build_stub_agent(
                    id_prefix,
                    gate,
                    None,
                    NewSessionLog::new(),
                    CancelLog::new(),
                    &CHUNKS,
                    Pace::ONCE,
                    false,
                    None,
                    None,
                    TOOL_CALL_OUTPUT,
                    None,
                    None,
                    PromptLog::new(),
                    Some(|_| true),
                ),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// [`cancellable_stub_runner`]'s stub, which `wake` can also make start a turn
/// on its own.
pub fn waking_stub_runner(
    id_prefix: &'static str,
    gate: Option<Gate>,
    cancels: CancelLog,
    wake: Wake,
    prompts: PromptLog,
    steers: Option<SteerLog>,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let gate = gate.clone();
        let cancels = cancels.clone();
        let wake = wake.clone();
        let prompts = prompts.clone();
        let steers = steers.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                build_stub_agent(
                    id_prefix,
                    gate,
                    None,
                    NewSessionLog::new(),
                    cancels,
                    &CHUNKS,
                    Pace::ONCE,
                    false,
                    None,
                    None,
                    TOOL_CALL_OUTPUT,
                    steers,
                    Some(wake),
                    prompts,
                    None,
                ),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// A tape player's `--pace`, with its `--scale` and `--cap-ms`.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum TapePace {
    /// At the recorded cadence, scaled.
    Recorded {
        /// The factor each recorded gap is multiplied by.
        scale: f64,
        /// `None` keeps the player's own cap on a gap; `Some(0)` is uncapped.
        cap_ms: Option<u64>,
    },
    /// Every frame as soon as it is due, with no gap.
    None,
}

impl TapePace {
    /// The recorded cadence, unscaled, under the player's own cap.
    pub const RECORDED: Self = Self::Recorded {
        scale: 1.0,
        cap_ms: None,
    };
}

/// The command line that has `player` play `tape` at `pace`: a file is played,
/// a directory served, each tape a model, so a prompt-only tape needs no recorded setup.
///
/// Refuses a missing tape or player here because `command_runner`'s preflight
/// only fires at the first session.
///
/// # Errors
///
/// When `tape` is neither a file nor a directory, its path is not UTF-8, or
/// `player` is not on `PATH`.
pub fn tape_command(tape: &Path, pace: TapePace, player: &str) -> Result<String> {
    let verb = if tape.is_dir() {
        "serve"
    } else if tape.is_file() {
        "play"
    } else {
        bail!(
            "no tape at {}: pass a recorded `.tape.jsonl` or a directory of tapes",
            tape.display()
        );
    };
    if crate::preflight::resolve_program(player).is_none() {
        bail!("the tape player {player} is not on PATH");
    }
    let path = tape
        .to_str()
        .ok_or_else(|| anyhow!("the tape path {} is not UTF-8", tape.display()))?;
    let mut command = format!("{player} {verb} {}", shell_words::quote(path));
    match pace {
        TapePace::None => command.push_str(" --pace none"),
        TapePace::Recorded { scale, cap_ms } => {
            write!(command, " --pace recorded --scale {scale}")?;
            if let Some(cap) = cap_ms {
                write!(command, " --cap-ms {cap}")?;
            }
        }
    }
    Ok(command)
}

/// `player` playing `tape`, spawned through the daemon's real subprocess path
/// rather than an in-process stub.
///
/// # Errors
///
/// As [`tape_command`].
pub fn tape_runner(tape: &Path, pace: TapePace, player: &str) -> Result<AdapterRunner> {
    Ok(crate::acp::command_runner(
        tape_command(tape, pace, player)?,
        PathBuf::from("/nonexistent/uniji.sock"),
        tape_spawn(),
    ))
}

/// `UNIJI_TAPE_HOST` names a built `uniji` binary to play tapes through an
/// adapter host instead of as the daemon's own child.
pub fn tape_spawn() -> crate::hosted::AdapterSpawn {
    use std::sync::atomic::{AtomicU64, Ordering};
    // Every harness starts its generations at 1, so two runners sharing a
    // hosts dir would bind the same socket path.
    static RUNNERS: AtomicU64 = AtomicU64::new(0);
    match std::env::var_os("UNIJI_TAPE_HOST") {
        Some(program) => crate::hosted::AdapterSpawn::Hosted {
            program: program.into(),
            hosts_dir: std::env::temp_dir().join(format!(
                "uniji-tape-hosts-{}-{}",
                std::process::id(),
                RUNNERS.fetch_add(1, Ordering::Relaxed)
            )),
            idle_timeout: std::time::Duration::from_secs(1),
        },
        None => crate::hosted::AdapterSpawn::Direct,
    }
}

/// An adapter host relaying a stub agent, in process: a runtime of its own
/// stands for the host's process, so it outlives any daemon a test drops.
#[derive(Debug)]
pub struct HostedStub {
    socket: PathBuf,
    agents: Arc<AtomicUsize>,
    runtime: Option<tokio::runtime::Runtime>,
}

impl HostedStub {
    /// # Panics
    ///
    /// If the host's runtime or socket cannot be made.
    #[must_use]
    pub fn start(hosts_dir: &Path, adapter: &str, generation: u64, gate: Option<Gate>) -> Self {
        Self::with_kit(
            hosts_dir,
            adapter,
            generation,
            HostedKit {
                gate,
                ..HostedKit::default()
            },
        )
    }

    /// # Panics
    ///
    /// As [`Self::start`].
    #[must_use]
    // A fixture for tests, where a host that cannot bind is a broken test; `# Panics` says so.
    #[allow(clippy::expect_used)]
    pub fn with_kit(hosts_dir: &Path, adapter: &str, generation: u64, kit: HostedKit) -> Self {
        use tokio_util::compat::{TokioAsyncReadCompatExt as _, TokioAsyncWriteCompatExt as _};

        std::fs::create_dir_all(hosts_dir).expect("the hosts dir");
        let socket = crate::hosted::host_paths(hosts_dir, adapter, generation).socket;
        let _ = std::fs::remove_file(&socket);
        let _ = std::fs::remove_file(crate::host_ack::ack_path(&socket));
        let status = crate::host::status_path(&socket);
        let _ = std::fs::remove_file(&status);
        let listeners = [&socket, &status].map(|path| {
            let listener = std::os::unix::net::UnixListener::bind(path).expect("the host binds");
            listener
                .set_nonblocking(true)
                .expect("a nonblocking listener");
            listener
        });
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("the host's runtime");
        let agents = Arc::new(AtomicUsize::new(0));
        let identity = crate::host::attach::HostIdentity {
            adapter: adapter.to_string(),
            generation,
            command: kit.command.clone(),
        };
        let started = agents.clone();
        runtime.spawn(async move {
            let [daemon, status] = listeners;
            let (Ok(daemon), Ok(status)) = (
                tokio::net::UnixListener::from_std(daemon),
                tokio::net::UnixListener::from_std(status),
            ) else {
                return;
            };
            let listeners = crate::host::relay::HostListeners { daemon, status };
            let (to_adapter, agent_in) = tokio::io::duplex(1 << 16);
            let (agent_out, from_adapter) = tokio::io::duplex(1 << 16);
            started.fetch_add(1, Ordering::SeqCst);
            let agent = build_stub_agent(
                "hosted",
                kit.gate,
                None,
                NewSessionLog::new(),
                kit.cancels,
                &CHUNKS,
                Pace::ONCE,
                false,
                None,
                kit.prompt_error,
                TOOL_CALL_OUTPUT,
                None,
                kit.wake,
                kit.prompts,
                None,
            );
            tokio::spawn(agent.connect_to(agent_client_protocol::ByteStreams::new(
                agent_out.compat_write(),
                agent_in.compat(),
            )));
            let timing = crate::host::relay::RelayTiming {
                first_attach: std::time::Duration::from_secs(60),
                idle: std::time::Duration::from_secs(60),
                replay_cap: kit
                    .replay_cap
                    .unwrap_or(crate::host::replay::REPLAY_CAP_BYTES),
            };
            let _ = crate::host::relay::relay(
                &listeners,
                from_adapter,
                to_adapter,
                std::future::pending(),
                identity,
                timing,
            )
            .await;
        });
        Self {
            socket,
            agents,
            runtime: Some(runtime),
        }
    }

    /// The socket a daemon attaches to.
    #[must_use]
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// How many agents the host has started; one per host.
    #[must_use]
    pub fn agents_started(&self) -> usize {
        self.agents.load(Ordering::SeqCst)
    }
}

/// A host on another wire version that speaks only the frames frozen across
/// versions: it answers `_sh.uniji/attach`, replays the turn ends it holds on
/// `_sh.uniji/resume`, and pushes later ones, on a runtime of its own as
/// [`HostedStub`] has.
#[derive(Debug)]
pub struct ForeignHost {
    socket: PathBuf,
    ended: Arc<std::sync::Mutex<Vec<String>>>,
    live: tokio::sync::broadcast::Sender<String>,
    other_frames: Arc<AtomicUsize>,
    _runtime: tokio::runtime::Runtime,
}

impl ForeignHost {
    /// # Panics
    ///
    /// If the host's runtime or socket cannot be made.
    #[must_use]
    // A fixture for tests, where a host that cannot bind is a broken test; `# Panics` says so.
    #[allow(clippy::expect_used)]
    pub fn start(
        hosts_dir: &Path,
        adapter: &str,
        generation: u64,
        wire_version: u32,
        turns: Vec<String>,
        asking: Vec<String>,
    ) -> Self {
        std::fs::create_dir_all(hosts_dir).expect("the hosts dir");
        let socket = crate::hosted::host_paths(hosts_dir, adapter, generation).socket;
        let _ = std::fs::remove_file(&socket);
        let listener = std::os::unix::net::UnixListener::bind(&socket).expect("the host binds");
        listener
            .set_nonblocking(true)
            .expect("a nonblocking listener");
        let attached = crate::host::attach::Attached {
            wire_version,
            adapter: adapter.to_string(),
            generation,
            command: Vec::new(),
            sessions: turns.clone(),
            turns,
            unprompted: Vec::new(),
            cancelled: Vec::new(),
            asking,
            overflowed: false,
        };
        let ended = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (live, _) = tokio::sync::broadcast::channel(16);
        let other_frames = Arc::new(AtomicUsize::new(0));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("the host's runtime");
        let peer = ForeignPeer {
            attached,
            ended: ended.clone(),
            live: live.clone(),
            other_frames: other_frames.clone(),
        };
        runtime.spawn(async move {
            let Ok(listener) = tokio::net::UnixListener::from_std(listener) else {
                return;
            };
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(peer.clone().serve(stream));
            }
        });
        Self {
            socket,
            ended,
            live,
            other_frames,
            _runtime: runtime,
        }
    }

    /// The socket a daemon attaches to.
    #[must_use]
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// Ends `acp_session_id`'s turn. Its end stays held and listed in `turns`,
    /// as a host keeps an end nobody acknowledged.
    pub fn end_turn(&self, acp_session_id: &str) {
        self.ended
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(acp_session_id.to_string());
        let _ = self.live.send(turn_ended(acp_session_id));
    }

    /// Asks a person something on `acp_session_id`, as an agent mid-turn would.
    pub fn ask(&self, acp_session_id: &str) {
        let request = serde_json::json!({
            "jsonrpc": "2.0", "id": "ask-1", "method": "session/request_permission",
            "params": {"sessionId": acp_session_id},
        });
        let _ = self.live.send(format!(
            "{request}
"
        ));
    }

    /// Frames other than `_sh.uniji/attach` and `_sh.uniji/resume`.
    #[must_use]
    pub fn frames_beyond_the_handshake(&self) -> usize {
        self.other_frames.load(Ordering::SeqCst)
    }
}

fn turn_ended(acp_session_id: &str) -> String {
    let frame = serde_json::json!({
        "jsonrpc": "2.0", "method": crate::host::attach::TURN_ENDED_METHOD,
        "params": {"sessionId": acp_session_id, "stopReason": "end_turn"},
    });
    format!(
        "{frame}
"
    )
}

#[derive(Clone)]
struct ForeignPeer {
    attached: crate::host::attach::Attached,
    ended: Arc<std::sync::Mutex<Vec<String>>>,
    live: tokio::sync::broadcast::Sender<String>,
    other_frames: Arc<AtomicUsize>,
}

impl ForeignPeer {
    async fn serve(self, stream: tokio::net::UnixStream) {
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _};

        let mut pushed_lines = self.live.subscribe();
        let (read, mut write) = stream.into_split();
        let mut lines = tokio::io::BufReader::new(read).lines();
        loop {
            let out = tokio::select! {
                line = lines.next_line() => {
                    let Ok(Some(line)) = line else { return };
                    self.answer(&line)
                }
                pushed = pushed_lines.recv() => match pushed {
                    Ok(line) => line,
                    Err(_) => return,
                },
            };
            if write.write_all(out.as_bytes()).await.is_err() {
                return;
            }
        }
    }

    fn answer(&self, line: &str) -> String {
        let frame: serde_json::Value = serde_json::from_str(line).unwrap_or_default();
        if frame["method"] == crate::host::attach::ATTACH_METHOD {
            let result = serde_json::to_value(&self.attached).unwrap_or_default();
            let answer = serde_json::json!({"jsonrpc": "2.0", "id": frame["id"], "result": result});
            return format!(
                "{answer}
"
            );
        }
        if frame["method"] == crate::host::attach::RESUME_METHOD {
            return self
                .ended
                .lock()
                .map(|ended| ended.iter().map(|acp| turn_ended(acp)).collect())
                .unwrap_or_default();
        }
        self.other_frames.fetch_add(1, Ordering::SeqCst);
        String::new()
    }
}

/// What a hosted stub is built with.
#[derive(Clone, Debug, Default)]
pub struct HostedKit {
    /// Holds every turn open until it opens.
    pub gate: Option<Gate>,
    /// Lets a test start a turn on the stub unprompted.
    pub wake: Option<Wake>,
    /// Records every prompt the stub is sent.
    pub prompts: PromptLog,
    /// The host's replay buffer, in bytes, when not the default.
    pub replay_cap: Option<usize>,
    /// Refuses every prompt with this error's data, once the gate opens.
    pub prompt_error: Option<&'static str>,
    /// The adapter command the host reports on attach.
    pub command: Vec<String>,
    /// Records every `session/cancel` the stub is sent.
    pub cancels: CancelLog,
}

/// A runner whose every connection goes through a fresh [`HostedStub`] built
/// from `kit`, kept in `hosts` so the hosts outlive the daemon that spawned them.
pub fn kit_hosted_stub_runner(
    hosts_dir: PathBuf,
    hosts: Arc<std::sync::Mutex<Vec<HostedStub>>>,
    kit: HostedKit,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let hosts_dir = hosts_dir.clone();
        let hosts = hosts.clone();
        let kit = kit.clone();
        Box::pin(async move {
            let host = HostedStub::with_kit(&hosts_dir, &ctx.name, ctx.generation, kit);
            let socket = host.socket().to_path_buf();
            hosts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(host);
            let stream = tokio::net::UnixStream::connect(&socket).await?;
            crate::acp::run_host_connection(ctx, stream, &socket)
                .await
                .0
        }) as BoxFuture<'static, Result<()>>
    })
}

/// The start-up sequence `run` follows, over `sessions_dir`, short of
/// re-attaching: restore the session list and seed the counters from it.
pub async fn boot_restored(
    sessions_dir: &Path,
    adapters: Vec<(String, AdapterRunner)>,
) -> (Arc<SharedState>, crate::restore::Unsettled) {
    let specs = advertised(&adapters);
    boot_restored_declaring(sessions_dir, adapters, specs).await
}

/// What a daemon does with its adapter hosts as it shuts down.
pub fn leave_hosts(state: &SharedState) {
    state.adapters.host_acks.stop_all();
}

/// [`boot_restored`], with the adapters declared as `specs` says.
pub async fn boot_restored_declaring(
    sessions_dir: &Path,
    adapters: Vec<(String, AdapterRunner)>,
    specs: Vec<uniji_protocol::initialize::AdvertisedAgent>,
) -> (Arc<SharedState>, crate::restore::Unsettled) {
    let (restored, unsettled) = crate::restore::restore_unsettled(sessions_dir).await;
    let (state, _events) =
        harness_keeping_tokens_declaring(sessions_dir.to_path_buf(), adapters, specs);
    state.adapters.seed_generations(&restored.generations);
    *state.sessions.lock().await = restored.sessions;
    state
        .next_label
        .store(restored.next_label, Ordering::SeqCst);
    state.sequences.seed(restored.sequences).await;
    (state, unsettled)
}

impl Drop for HostedStub {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// A runner backing an adapter whose every turn is the shape a client's list
/// finds hard to place: a tall markdown payload, a plan, a diff, and a tool
/// output wider than the column.
///
/// A row within a line of its estimate cannot show a per-row placement
/// bias. `changes` is on because a plan row and a diff row are measured
/// differently again.
pub fn list_stress_stub_runner(id_prefix: &'static str, pace: Pace) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                build_stub_agent(
                    id_prefix,
                    None,
                    None,
                    NewSessionLog::new(),
                    CancelLog::new(),
                    &LIST_STRESS_CHUNKS,
                    pace,
                    true,
                    None,
                    None,
                    WIDE_TOOL_OUTPUT,
                    None,
                    None,
                    PromptLog::new(),
                    Some(list_stress_answers_briefly),
                ),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// A runner backing an adapter that declares [`MODES`] and can be switched
/// between them.
///
/// Same stub otherwise. It answers `session/set_mode`, recording what it was
/// asked for in `modes`, and moves itself to `MODES[1]` mid-turn — so both
/// halves of the vocabulary are reachable from one fixture: the change a client
/// asks for, and the one the agent makes on its own.
pub fn modes_stub_runner(id_prefix: &'static str, modes: ModeLog) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let modes = modes.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                build_stub_agent(
                    id_prefix,
                    None,
                    None,
                    NewSessionLog::new(),
                    CancelLog::new(),
                    &CHUNKS,
                    Pace::ONCE,
                    false,
                    Some(Declares::Modes(modes)),
                    None,
                    TOOL_CALL_OUTPUT,
                    None,
                    None,
                    PromptLog::new(),
                    None,
                ),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// A runner backing an adapter that declares `configOptions` the ACP v1 way —
/// a model, an effort, a `model_config` boolean and one uncategorised select,
/// the shape the Claude adapter declares — and answers
/// `session/set_config_option` with the whole set.
pub fn config_options_stub_runner(id_prefix: &'static str) -> AdapterRunner {
    config_options_stub_runner_declaring(id_prefix, &CONFIG_MODELS)
}

/// [`config_options_stub_runner`] with `models` as its model select.
pub fn config_options_stub_runner_declaring(
    id_prefix: &'static str,
    models: &'static [(&'static str, &'static str)],
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        // Per connection, as its session ids are: a respawned adapter mints
        // `stub-session-1` again and must not inherit the old one's values.
        let config = ConfigOptionsStub::declaring(models);
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                build_stub_agent(
                    id_prefix,
                    None,
                    None,
                    NewSessionLog::new(),
                    CancelLog::new(),
                    &CHUNKS,
                    Pace::ONCE,
                    false,
                    Some(Declares::ConfigOptions(config)),
                    None,
                    TOOL_CALL_OUTPUT,
                    None,
                    None,
                    PromptLog::new(),
                    None,
                ),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// [`config_options_stub_runner`] over `config`, which a test builds with
/// [`ConfigOptionsStub::advertising_options`] to read what the agent was asked.
pub fn session_options_stub_runner(
    id_prefix: &'static str,
    config: ConfigOptionsStub,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let config = config.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                build_stub_agent(
                    id_prefix,
                    None,
                    None,
                    NewSessionLog::new(),
                    CancelLog::new(),
                    &CHUNKS,
                    Pace::ONCE,
                    false,
                    Some(Declares::ConfigOptions(config)),
                    None,
                    TOOL_CALL_OUTPUT,
                    None,
                    None,
                    PromptLog::new(),
                    None,
                ),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// A runner backing an adapter that can resume its own sessions.
///
/// The counterpart to [`stub_runner`]: same stub, but advertising `loadSession`
/// and answering `session/load`, so the resume path is reachable without a real
/// adapter.
pub fn loadable_stub_runner(
    id_prefix: &'static str,
    loads: LoadLog,
    trace: TraceLog,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let loads = loads.clone();
        let trace = trace.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                loadable_stub_agent(id_prefix, None, loads),
                trace,
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// [`loadable_stub_runner`] crossed with [`modes_stub_runner`]: it resumes its
/// own sessions and declares [`MODES`] on `session/load`'s reply as well as on
/// `session/new`'s.
#[cfg(test)]
pub(crate) fn loadable_modes_stub_runner(
    id_prefix: &'static str,
    loads: LoadLog,
    modes: ModeLog,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let loads = loads.clone();
        let modes = modes.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                build_stub_agent(
                    id_prefix,
                    None,
                    Some(loads),
                    NewSessionLog::new(),
                    CancelLog::new(),
                    &CHUNKS,
                    Pace::ONCE,
                    false,
                    Some(Declares::Modes(modes)),
                    None,
                    TOOL_CALL_OUTPUT,
                    None,
                    None,
                    PromptLog::new(),
                    None,
                ),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// A runner backing a working adapter that exits when `stop` opens — the
/// adapter process dying out from under its live sessions.
///
/// `hold` is the stub agent's own prompt gate, so the two together reach the
/// case neither does alone: an adapter dying with a turn genuinely in flight,
/// rather than one whose sessions were all idle when it went.
pub fn stoppable_runner(id_prefix: &'static str, hold: Option<Gate>, stop: Gate) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let hold = hold.clone();
        let stop = stop.clone();
        Box::pin(async move {
            let ready = ctx.ready.clone();
            tokio::select! {
                result = run_agent_connection(
                    ctx.name,
                    ctx.generation,
                    stub_agent(id_prefix, hold),
                    TraceLog::new(),
                    ctx.cmd_rx,
                    ctx.state,
                    ready,
                ) => result,
                () = stop.wait() => Err(anyhow!("adapter process exited")),
            }
        }) as BoxFuture<'static, Result<()>>
    })
}

/// `runner`'s adapter, which exits when `stop` opens.
pub fn exiting_runner(runner: AdapterRunner, stop: Gate) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let stop = stop.clone();
        let running = runner(ctx);
        Box::pin(async move {
            tokio::select! {
                result = running => result,
                () = stop.wait() => Err(anyhow!("adapter process exited")),
            }
        }) as BoxFuture<'static, Result<()>>
    })
}

/// Like [`stoppable_runner`], but only the *first* connection dies: any
/// respawn runs normally. Models an adapter that crashed once and came back,
/// which is where the old connection's cleanup must not touch the new
/// connection's sessions.
pub fn dies_once_runner(id_prefix: &'static str, stop: Gate) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let stop = stop.clone();
        let doomed = ctx.generation == 1;
        Box::pin(async move {
            let ready = ctx.ready.clone();
            tokio::select! {
                result = run_agent_connection(
                    ctx.name,
                    ctx.generation,
                    stub_agent(id_prefix, None),
                    TraceLog::new(),
                    ctx.cmd_rx,
                    ctx.state,
                    ready,
                ) => result,
                () = stop.wait(), if doomed => Err(anyhow!("adapter process exited")),
            }
        }) as BoxFuture<'static, Result<()>>
    })
}

/// A runner backing a live adapter whose every turn fails, answering
/// `session/prompt` with an error carrying `message`.
///
/// The case `last_error` was added for: an adapter that is up and a session
/// that is bound, failing every turn. Distinct from [`failing_runner`], which
/// never gets a session at all.
pub fn erroring_stub_runner(id_prefix: &'static str, message: &'static str) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                erroring_stub_agent(id_prefix, message),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}

/// Who said a message in a seeded transcript.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
// A seeding test matches both speakers to build the message, and there is no third.
#[allow(clippy::exhaustive_enums)]
pub enum Speaker {
    /// The person.
    User,
    /// The agent.
    Agent,
}

/// A user message saying `text`, built once its entry id is known.
pub fn user_text(text: &str) -> impl FnOnce(EntryId) -> entry::EntryBody + use<> {
    let block = v2::ContentBlock::from(text);
    move |id| {
        entry::EntryBody::UserMessage(
            v2::UserMessage::new(format!("msg-{id}")).content(vec![block]),
        )
    }
}

/// An agent message saying `text`, built once its entry id is known.
pub fn agent_text(text: &str) -> impl FnOnce(EntryId) -> entry::EntryBody + use<> {
    let block = v2::ContentBlock::from(text);
    move |id| {
        entry::EntryBody::AgentMessage(
            v2::AgentMessage::new(format!("msg-{id}")).content(vec![block]),
        )
    }
}

/// `None` for every entry that is not a user or agent message.
pub fn said(entry: &entry::TranscriptEntry) -> Option<(&'static str, String)> {
    match &entry.body {
        entry::EntryBody::UserMessage(_)
        | entry::EntryBody::SessionMessage(_)
        | entry::EntryBody::AgentMessage(_) => {
            Some((entry.body.session_update(), entry.body.text()?))
        }
        _ => None,
    }
}

/// Ends `session_id`'s turn as the agent ending it would, for a test that records the turn's
/// entries itself.
///
/// # Panics
///
/// When the session is not in the session list or has no agent bound.
pub async fn end_session_turn(
    state: &Arc<SharedState>,
    session_id: &str,
    ending: crate::turn_end::Ending,
) {
    let held = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| Some((Arc::clone(&entry.transcript), entry.turn.clone()?)));
    let Some((transcript, turns)) = held else {
        panic!("{session_id} is not held with an agent bound");
    };
    crate::turn_end::end(
        state,
        &session_id.to_string(),
        &transcript,
        &turns,
        ending,
        || {},
    )
    .await;
}

/// A runner standing in for an adapter whose command cannot be run at all —
/// the deliberately failing adapter.
pub fn failing_runner() -> AdapterRunner {
    Arc::new(|_ctx: AdapterCtx| {
        Box::pin(async { Err(anyhow!("adapter command failed to start")) })
            as BoxFuture<'static, Result<()>>
    })
}

/// A runner whose bring-up fails with a message the tests can look for —
/// a deliberately-bogus adapter command, without a subprocess.
pub fn named_failing_runner(message: &'static str) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let message = message.to_string();
        Box::pin(async move {
            // The ready signal is never raised: bring-up never got there.
            let _ = ctx;
            Err(anyhow!("{message}"))
        }) as BoxFuture<'static, Result<()>>
    })
}

/// A daemon `SharedState` wired to `adapters`, plus a subscribed event
/// stream. The sessions dir deliberately does not exist: transcript
/// persistence is best-effort and silently no-ops, so tests touch no disk.
pub fn harness(
    adapters: Vec<(String, AdapterRunner)>,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    let specs = advertised(&adapters);
    harness_with_specs(adapters, specs)
}

/// A harness that also declares what the adapters were started with, for the
/// tests that read the handshake's advertisement.
pub fn harness_with_specs(
    adapters: Vec<(String, AdapterRunner)>,
    specs: Vec<uniji_protocol::initialize::AdvertisedAgent>,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    build(nowhere(), adapters, specs, default_roots())
}

/// [`harness`] reading session titles and colours from `session_meta`.
pub fn harness_with_session_meta(
    adapters: Vec<(String, AdapterRunner)>,
    session_meta: crate::session_meta::SessionMeta,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    let specs = advertised(&adapters);
    let sessions_dir = nowhere();
    let push = crate::push::Push::new(
        sessions_dir.with_file_name("push.json"),
        crate::push::Timings::default(),
    );
    build_with_push(
        sessions_dir,
        adapters,
        specs,
        default_roots(),
        push,
        crate::extension::Extensions::default(),
        session_meta,
    )
}

/// A harness whose browsable roots are directories the test made.
///
/// The directory-listing tests need a root they control; every other test
/// takes `default_roots`, which is production's own no-config default. Takes
/// no adapters, because nothing about browsing involves one.
///
/// # Panics
///
/// If a root does not resolve — a test naming a directory it did not create.
// A fixture for tests, where a root that does not resolve is a broken test; `# Panics` says so.
#[allow(clippy::expect_used)]
pub fn harness_rooted(
    roots: &[PathBuf],
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    // One adapter that is never started: a registry needs a member, and
    // listing a directory never reaches for one.
    let adapters = vec![("stub".to_string(), failing_runner())];
    let specs = advertised(&adapters);
    let roots = crate::browse::Roots::resolve_visible(roots).expect("test roots resolve");
    build(nowhere(), adapters, specs, roots)
}

/// What a daemon started with no configuration browses: its own directory.
///
/// Falls back to no roots at all if even that cannot be resolved, so a harness
/// never fails to build over a surface the test under it is not exercising —
/// production goes through [`crate::browse::Roots::resolve`] and stops instead.
fn default_roots() -> crate::browse::Roots {
    crate::browse::Roots::resolve_visible(&[]).unwrap_or_default()
}

/// # Panics
///
/// If a root does not resolve.
// A fixture for tests, where a root that does not resolve is a broken test; `# Panics` says so.
#[allow(clippy::expect_used)]
pub fn harness_rooted_at(
    sessions_dir: PathBuf,
    adapters: Vec<(String, AdapterRunner)>,
    roots: &[PathBuf],
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    let specs = advertised(&adapters);
    let roots = crate::browse::Roots::resolve_visible(roots).expect("test roots resolve");
    build(sessions_dir, adapters, specs, roots)
}

/// Like [`harness`], but persisting to a real directory — for the tests that
/// assert what actually lands on disk.
pub fn harness_at(
    sessions_dir: PathBuf,
    adapters: Vec<(String, AdapterRunner)>,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    let specs = advertised(&adapters);
    build(sessions_dir, adapters, specs, default_roots())
}

/// A runner is a closure, not a command line, so there is no command to
/// advertise — the names alone stand in.
fn advertised(
    adapters: &[(String, AdapterRunner)],
) -> Vec<uniji_protocol::initialize::AdvertisedAgent> {
    adapters
        .iter()
        .map(|(name, _)| {
            uniji_protocol::initialize::AdvertisedAgent::new(name.clone(), String::new())
        })
        .collect()
}

/// A sessions dir that cannot exist, so persistence silently no-ops and the
/// test touches no disk. Unique per harness: two tests must never be able to
/// observe each other's transcripts if one of them ever does create it.
fn nowhere() -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let unique = NEXT.fetch_add(1, Ordering::SeqCst);
    PathBuf::from(format!("/nonexistent/uniji-test-{unique}"))
}

/// A daemon that pushes, persisting under `data_dir` as production does.
///
/// # Panics
///
/// If the sessions directory cannot be made.
// A fixture for tests, where an unmakeable sessions directory is a broken test; `# Panics` says so.
#[allow(clippy::expect_used)]
pub fn harness_pushing(
    data_dir: &Path,
    adapters: Vec<(String, AdapterRunner)>,
    timings: crate::push::Timings,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    let instance = uniji_config::Instance::at(data_dir);
    let sessions_dir = instance.sessions_dir();
    std::fs::create_dir_all(&sessions_dir).expect("a sessions directory");
    let specs = advertised(&adapters);
    let push = crate::push::Push::new(instance.push_file(), timings);
    let (state, events) = build_with_push(
        sessions_dir,
        adapters,
        specs,
        default_roots(),
        push,
        crate::extension::Extensions::default(),
        crate::session_meta::SessionMeta::default(),
    );
    state.push.start();
    (state, events)
}

fn build(
    sessions_dir: PathBuf,
    adapters: Vec<(String, AdapterRunner)>,
    specs: Vec<uniji_protocol::initialize::AdvertisedAgent>,
    roots: crate::browse::Roots,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    let push = crate::push::Push::new(
        sessions_dir.with_file_name("push.json"),
        crate::push::Timings::default(),
    );
    build_with_push(
        sessions_dir,
        adapters,
        specs,
        roots,
        push,
        crate::extension::Extensions::default(),
        crate::session_meta::SessionMeta::default(),
    )
}

/// Like [`harness_at`], with session tokens kept beside `sessions_dir` as the
/// daemon keeps them, for the tests that restart a daemon over the same disk.
pub fn harness_keeping_tokens(
    sessions_dir: PathBuf,
    adapters: Vec<(String, AdapterRunner)>,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    let specs = advertised(&adapters);
    harness_keeping_tokens_declaring(sessions_dir, adapters, specs)
}

fn harness_keeping_tokens_declaring(
    sessions_dir: PathBuf,
    adapters: Vec<(String, AdapterRunner)>,
    specs: Vec<uniji_protocol::initialize::AdvertisedAgent>,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    let push = crate::push::Push::new(
        sessions_dir.with_file_name("push.json"),
        crate::push::Timings::default(),
    );
    let extensions = crate::extension::Extensions::beside_sessions(&sessions_dir);
    build_with_push(
        sessions_dir,
        adapters,
        specs,
        default_roots(),
        push,
        extensions,
        crate::session_meta::SessionMeta::default(),
    )
}

// A fixture for tests, where adapters a registry refuses are a broken test.
#[allow(clippy::expect_used)]
fn build_with_push(
    sessions_dir: PathBuf,
    adapters: Vec<(String, AdapterRunner)>,
    specs: Vec<uniji_protocol::initialize::AdvertisedAgent>,
    roots: crate::browse::Roots,
    push: crate::push::Push,
    extensions: crate::extension::Extensions,
    session_meta: crate::session_meta::SessionMeta,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    let commands_file = sessions_dir.with_file_name("commands.json");
    let state = SharedState::new(crate::state::Parts {
        extensions,
        command_record: uniji_server::command_record::CommandRecord::open(commands_file),
        session_meta,
        roots,
        ..crate::state::Parts::new(
            sessions_dir,
            AdapterRegistry::new(adapters).expect("registry builds"),
            specs,
            push,
            semver::Version::parse(env!("CARGO_PKG_VERSION"))
                .expect("the crate's version is semver"),
        )
    });
    let events_rx = state.events_tx.subscribe();

    (state, events_rx)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use tempfile::TempDir;

    use super::fixture_git;

    fn plain_git(dir: &Path, args: &[&str]) -> String {
        let out = fixture_git(dir).args(args).output().expect("git runs");
        assert!(
            out.status.success(),
            "git {args:?} failed in {}",
            dir.display()
        );
        String::from_utf8(out.stdout).expect("utf-8")
    }

    /// One test per module whose fixtures write a repository.
    const FIXTURE_TESTS: [&str; 2] = [
        "checkpoint::tests::a_rewind_that_fails_part_way_names_the_path_and_leaves_no_silent_loss",
        "worktree::removal_tests::a_removal_that_fails_part_way_is_reported_with_the_worktree_path",
    ];

    /// A fixture-driven test re-run in a child whose environment targets
    /// `decoy`, as git's own hooks do. The child, not this process, carries the
    /// poison: `set_var` is unsafe in edition 2024 and would race the other tests.
    #[test]
    fn a_hook_environment_cannot_reach_the_host_repository() {
        let decoy = TempDir::new().expect("a temp dir");
        plain_git(decoy.path(), &["init", "-q"]);
        std::fs::write(decoy.path().join("f"), "x").expect("a file");
        plain_git(decoy.path(), &["add", "f"]);
        plain_git(
            decoy.path(),
            &[
                "-c",
                "user.name=d",
                "-c",
                "user.email=d@d",
                "commit",
                "-qm",
                "d",
            ],
        );
        let config = decoy.path().join(".git/config");
        let config_before = std::fs::read_to_string(&config).expect("the config");
        let commits_before = plain_git(decoy.path(), &["rev-list", "--count", "HEAD"]);

        let out = std::process::Command::new(std::env::current_exe().expect("this test binary"))
            .args(FIXTURE_TESTS)
            .arg("--exact")
            .env("GIT_DIR", decoy.path().join(".git"))
            .env("GIT_WORK_TREE", decoy.path())
            .env("GIT_INDEX_FILE", decoy.path().join(".git/index"))
            .env("GIT_CONFIG", &config)
            .env("GIT_AUTHOR_NAME", "poison")
            .env("GIT_COMMITTER_NAME", "poison")
            .output()
            .expect("the child test runs");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && stdout.contains(&format!("{} passed", FIXTURE_TESTS.len())),
            "the fixture test did not run green: {stdout}"
        );

        assert_eq!(
            plain_git(decoy.path(), &["rev-list", "--count", "HEAD"]),
            commits_before
        );
        assert_eq!(
            std::fs::read_to_string(&config).expect("the config"),
            config_before
        );
    }
}
