//! `uniji run` — one prompt, streamed to a writer, then exit.
//!
//! The scripting surface: no terminal is taken over, nothing but the agent's
//! reply reaches the output, and the exit status says whether the turn
//! completed. It reaches its daemon through uniji-client, the same way the
//! terminal interface does, so a scripted run reuses — or brings up — exactly
//! the daemon an interactive one would have.
//!
//! Output is written to a caller-supplied sink rather than straight to the
//! process's stdout, which is what lets a test assert on the bytes instead of
//! on a terminal.

use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Result, bail};
use tokio::io::AsyncWriteExt as _;
use tokio::signal::unix::{Signal, SignalKind, signal};

use uniji_client::daemon::{self, Connection};
use uniji_client::questions::Questions;
use uniji_client::{DaemonWriter, LineReader};
use uniji_protocol::elicitation::{
    CreateElicitationResponse, ElicitationAction, ElicitationRequestedNotification,
    RespondElicitationRequest,
};
use uniji_protocol::entry::v2::{
    PermissionOption, PermissionOptionKind, RequestPermissionOutcome, SelectedPermissionOutcome,
};
use uniji_protocol::entry::{EntryBody, EntryId};
use uniji_protocol::envelope::{Envelope, RequestId, ResponsePayload, RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::permission::{
    PermissionRequestedNotification, RespondPermissionRequest, permission_allows,
};
use uniji_protocol::prompt::{
    CancelSessionNotification, PromptRequest, PromptRequestExt, STOP_ERROR, StateUpdateNotification,
};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, NewSessionRequest, NewSessionResponse,
    OpenSessionRequest, ResumeSessionRequest, SessionId, SessionInfo, SessionState,
};

use crate::exit::{ExitKind, Failure, classify};
use crate::terminal::{Output, on_stderr, shown};

/// The session a `uniji run` prompt goes to.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Target {
    /// A session minted for this prompt.
    New {
        /// `None` is the daemon's default adapter.
        agent: Option<String>,
        /// Absolute: the daemon refuses a relative one, so the caller reads it
        /// against its own directory first.
        cwd: PathBuf,
        /// Asks for an unattended session, which keeps the pushes that need a person.
        unattended: bool,
    },
    /// A session that already exists. One with a turn in flight is refused:
    /// the protocol carries no turn identity, so that turn's reply would read as
    /// this prompt's.
    Continue(SessionId),
}

impl Target {
    pub(crate) fn new_session(
        agent: Option<String>,
        cwd: PathBuf,
        unattended: bool,
    ) -> NewSessionRequest {
        let request = NewSessionRequest {
            cwd: Some(cwd),
            config_options: Vec::new(),
            ..NewSessionRequest::default()
        }
        .with_adapter(agent);
        if unattended {
            request.with_unattended(true)
        } else {
            request
        }
    }
}

/// What a waiting run does when its session asks a person something.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Permissions {
    /// A permission request fails the run, cancelling the turn when the session
    /// declares cancel; a question is cancelled and the turn continues.
    Fail,
    /// Both are left for another client to answer.
    Wait,
    /// A permission request is answered allow-once, or with the first allowing
    /// option when none is allow-once; a question is cancelled.
    AllowAll,
}

/// What a waiting `uniji run` is asked to do: one prompt, its reply streamed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrintRequest {
    /// The prompt's text.
    pub prompt: String,
    /// The session it goes to.
    pub target: Target,
    /// What the run does when the session asks a person something.
    pub permissions: Permissions,
    /// How long the run may take before it times out, cancelling the turn when
    /// the session declares cancel.
    pub timeout: Option<Duration>,
}

/// How long a turn cancelled over a permission request is given to end before
/// the run exits anyway.
const CANCELLED_TURN_GRACE: Duration = Duration::from_secs(10);

/// Runs one prompt against `instance`'s daemon and streams the agent's reply into
/// `out`.
///
/// Returns once the turn ends. Every failure carries its exit kind
/// ([`crate::exit`]).
///
/// A running daemon must serve `wanted`'s adapters.
///
/// # Errors
///
/// When no daemon answers, the session cannot be opened, the prompt is refused, or the
/// turn fails.
pub async fn run(
    instance: &uniji_config::Instance,
    wanted: &daemon::Wanted,
    request: PrintRequest,
    out: &mut impl Output,
) -> Result<()> {
    run_reporting(instance, wanted, request, out, &mut Seen::default()).await
}

/// What a run learned of its session, filled as it goes so a failed run still has it.
#[derive(Debug, Default)]
pub(crate) struct Seen {
    pub(crate) session_id: Option<SessionId>,
    pub(crate) stop_reason: Option<String>,
    /// The reply's last newline came from the run, not the agent.
    pub(crate) appended_newline: bool,
}

/// [`run`], also filling `seen`.
pub(crate) async fn run_reporting(
    instance: &uniji_config::Instance,
    wanted: &daemon::Wanted,
    request: PrintRequest,
    out: &mut impl Output,
    seen: &mut Seen,
) -> Result<()> {
    run_reporting_on(connect(instance, wanted), request, out, seen).await
}

/// [`run_reporting`] over whatever `connection` resolves to, such as an
/// in-process core's.
pub(crate) async fn run_reporting_on(
    connection: impl Future<Output = Result<Connection>>,
    request: PrintRequest,
    out: &mut impl Output,
    seen: &mut Seen,
) -> Result<()> {
    let mut interrupt = Interrupt::install()?;
    let limit = request
        .timeout
        .map(|timeout| tokio::time::Instant::now() + timeout);
    let setup = open_target(connection, request.target, &mut seen.session_id);
    let (mut writer, mut lines, session_id, row, mut questions) = tokio::select! {
        opened = setup => opened?,
        () = interrupt.recv() => return Err(Failure::error(ExitKind::Interrupted, "interrupted")),
        () = sleep_until(limit) => return Err(Failure::error(ExitKind::TimedOut, "timed out")),
    };

    let mut printer = TurnPrinter::new(session_id.clone(), out, request.permissions);
    if let Some(row) = &row {
        printer.read_row(row);
    }
    let (prompt_id, _) = writer
        .send(ClientRequest::Prompt(PromptRequest::text(
            session_id,
            request.prompt,
        )))
        .await?;
    let ended = printer
        .stream_turn(
            (&mut lines, &mut questions),
            &mut writer,
            &prompt_id,
            &mut interrupt,
            limit,
        )
        .await;
    seen.stop_reason = printer.stop_reason.take();
    seen.appended_newline = printer.appended_newline;
    ended
}

type Opened = (
    DaemonWriter,
    Reader,
    SessionId,
    Option<SessionInfo>,
    Questions,
);

/// Connects, then creates or opens the session and reads its row.
async fn open_target(
    connection: impl Future<Output = Result<Connection>>,
    target: Target,
    opened: &mut Option<SessionId>,
) -> Result<Opened> {
    let Connection {
        mut writer,
        mut lines,
        initialized,
        ..
    } = connection.await?;

    let continuing = matches!(target, Target::Continue(_));
    let session_id = match target {
        Target::Continue(session_id) => attach_session(&mut writer, &mut lines, session_id).await?,
        Target::New {
            agent,
            cwd,
            unattended,
        } => {
            let params = print_session_params(Target::new_session(agent, cwd, unattended));
            create_session(&mut writer, &mut lines, params).await?
        }
    };
    *opened = Some(session_id.clone());
    let every = crate::session::every_session(&initialized);
    let mut questions = Questions::default();
    let reading = (&mut lines, &mut questions);
    let row = session_row(&mut writer, reading, every, &session_id).await?;
    if continuing && row.as_ref().is_some_and(has_turn_in_flight) {
        return Err(Failure::error(
            ExitKind::SessionBusy,
            format!("session {session_id} has a turn in flight"),
        ));
    }
    Ok((writer, lines, session_id, row, questions))
}

pub(crate) async fn connect(
    instance: &uniji_config::Instance,
    wanted: &daemon::Wanted,
) -> Result<Connection> {
    daemon::connect_or_spawn(instance, wanted)
        .await
        .map_err(|error| classify(ExitKind::NoDaemon, error))
}

fn has_turn_in_flight(row: &SessionInfo) -> bool {
    row.status().has_turn()
}

/// Read after the resume, so the session's pending questions may arrive first: each is held for
/// the turn loop to answer once withdrawn.
async fn session_row(
    writer: &mut DaemonWriter,
    (lines, questions): (&mut Reader, &mut Questions),
    every: ListSessionsRequest,
    session_id: &SessionId,
) -> Result<Option<SessionInfo>> {
    let (id, _) = writer.send(ClientRequest::ListSessions(every)).await?;
    let answered = loop {
        let Some(line) = lines.next_line().await? else {
            return Err(Failure::error(
                ExitKind::NoDaemon,
                "the daemon closed the connection before answering",
            ));
        };
        if line.trim().is_empty() {
            continue;
        }
        if let Some(Envelope::Response {
            id: Some(answered),
            payload,
        }) = questions.unasked(&line, writer).await?
            && answered == id
        {
            break payload;
        }
    };
    match answered {
        ResponsePayload::Result(result) => {
            Ok(serde_json::from_value::<ListSessionsResponse>(result)?
                .sessions
                .into_iter()
                .find(|row| row.id == *session_id))
        }
        ResponsePayload::Error(error) => bail!("the daemon refused to list its sessions: {error}"),
        _ => bail!("the daemon answered `session/list` with an unknown payload"),
    }
}

/// SIGINT and SIGTERM, caught so the run can cancel its turn before exiting.
struct Interrupt {
    interrupt: Signal,
    terminate: Signal,
}

impl Interrupt {
    fn install() -> Result<Self> {
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
        })
    }

    async fn recv(&mut self) {
        tokio::select! {
            _ = self.interrupt.recv() => {}
            _ = self.terminate.recv() => {}
        }
    }
}

/// A scripted run has nobody to reach, unless it asked to be unattended: that one
/// reaches a person when it needs one.
fn print_session_params(params: NewSessionRequest) -> NewSessionRequest {
    if params.uniji().is_unattended() {
        params
    } else {
        params.with_notify(false)
    }
}

/// An unknown adapter arrives as `INVALID_PARAMS` with reason `unknownAgent`, one
/// that did not start or exited as `AGENT_UNAVAILABLE`.
pub(crate) fn refusal(error: &RpcError, doing: &str) -> anyhow::Error {
    if let Some(id) = unknown_session(error) {
        return crate::exit::no_session(id).context(doing.to_string());
    }
    let kind =
        if error.code == error_code::AGENT_UNAVAILABLE || error.reason() == Some("unknownAgent") {
            ExitKind::AgentUnavailable
        } else {
            ExitKind::Failed
        };
    Failure::error(kind, format!("{doing}: {error}"))
}

/// `-32002` with `data.sessionId` also means a session not active on the connection, which
/// a verb that resumes before acting never meets.
fn unknown_session(error: &RpcError) -> Option<&str> {
    if error.code != error_code::RESOURCE_NOT_FOUND {
        return None;
    }
    error.data.as_ref()?.get("sessionId")?.as_str()
}

pub(crate) async fn create_session(
    writer: &mut DaemonWriter,
    lines: &mut Reader,
    params: NewSessionRequest,
) -> Result<SessionId> {
    let (id, _) = writer.send(ClientRequest::NewSession(params)).await?;

    match await_response(lines, &id).await? {
        ResponsePayload::Result(result) => {
            let created: NewSessionResponse = serde_json::from_value(result)?;
            Ok(created.session_id.to_string())
        }
        // The adapter failing to start arrives here rather than at connect
        // time: adapters are spawned on first use, and this is that use.
        ResponsePayload::Error(error) => Err(refusal(&error, "could not start a session")),
        _ => bail!("the daemon answered `session/new` with an unknown payload"),
    }
}

/// Attaches to an existing session. Its transcript comes back with the reply
/// and is deliberately dropped: a scripted run prints the answer to *this*
/// prompt, not the history it is continuing. It is resumed too: a session takes a prompt only
/// on a connection it is active on.
pub(crate) async fn attach_session(
    writer: &mut DaemonWriter,
    lines: &mut Reader,
    session_id: SessionId,
) -> Result<SessionId> {
    let (id, _) = writer
        .send(ClientRequest::OpenSession(OpenSessionRequest {
            session_id,
            limit: None,
        }))
        .await?;

    let session_id = match await_response(lines, &id).await? {
        ResponsePayload::Result(result) => opened_session_id(result)?,
        ResponsePayload::Error(error) => {
            return Err(refusal(&error, "could not open that session"));
        }
        _ => bail!("the daemon answered `session/open` with an unknown payload"),
    };
    let (id, _) = writer
        .send(ClientRequest::Resume(ResumeSessionRequest::of(
            session_id.clone(),
        )))
        .await?;
    match await_response(lines, &id).await? {
        ResponsePayload::Result(_) => Ok(session_id),
        ResponsePayload::Error(error) => Err(refusal(&error, "could not resume that session")),
        _ => bail!("the daemon answered `session/resume` with an unknown payload"),
    }
}

/// Reads only the id, so an entry the transcript holds that this build cannot
/// read never fails the attach.
fn opened_session_id(mut result: serde_json::Value) -> Result<SessionId> {
    match result.get_mut("sessionId").map(serde_json::Value::take) {
        Some(id) => Ok(serde_json::from_value(id)?),
        None => bail!("the daemon's `session/open` reply names no session"),
    }
}

pub(crate) type Reader = LineReader;

/// Reads until the reply to `id`. Only for requests made before the prompt:
/// nothing this run prints can arrive yet.
pub(crate) async fn await_response(lines: &mut Reader, id: &RequestId) -> Result<ResponsePayload> {
    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        if let Envelope::Response {
            id: Some(response_id),
            payload,
        } = serde_json::from_str::<Envelope>(&line)?
            && response_id == *id
        {
            return Ok(payload);
        }
    }

    Err(Failure::error(
        ExitKind::NoDaemon,
        "the daemon closed the connection before answering",
    ))
}

/// `None` for a notification this build does not know, or one whose params do
/// not decode — a client has to tolerate a newer daemon streaming more.
fn decode_event(method: &str, params: Option<serde_json::Value>) -> Option<Event> {
    Event::from_notification(method, params?)?.ok()
}

/// Turns this session's events into bytes on the sink.
pub(crate) struct TurnPrinter<'a, W> {
    session_id: SessionId,
    out: &'a mut W,
    /// Entries whose body is agent prose. The stream says what an entry *is*,
    /// so a `transcript_append` is printed by checking this set rather than by
    /// re-deriving the entry's role from whichever transcript event opened it
    /// most recently — the re-derivation a tool call landing mid-message used
    /// to break.
    agent_entries: HashSet<EntryId>,
    /// Whether anything has been written, and whether it ended in a newline —
    /// together they decide the single trailing newline at the end of the turn.
    wrote: Option<bool>,
    permissions: Permissions,
    /// Whether the session's row declares `session/cancel`.
    cancellable: bool,
    stop_reason: Option<String>,
    appended_newline: bool,
}

/// Why a turn stopped.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Ended,
    Failed(String),
    AdapterExited,
}

/// What feeding one event to the printer asked of its caller.
///
/// A third state rather than a side effect inside `absorb`: the answer has to
/// go back over the socket, and keeping the decision pure is what lets the
/// policy be exercised without one.
#[derive(Debug, PartialEq)]
enum Absorbed {
    /// Nothing more to do; keep reading.
    Continue,
    /// Send this answer, then keep reading.
    Answer(RespondPermissionRequest),
    /// Send this cancel to an elicitation, then keep reading.
    Dismiss(RespondElicitationRequest),
    /// A permission was asked for, by the tool named, and nobody will answer.
    PermissionNeeded(String),
    /// The turn is over.
    Done(Outcome),
}

/// The option `--dangerously-allow-all` answers with.
///
/// **`allow_once`, never `allow_always`**, falling back to the first
/// allow-shaped option only when the agent offered no once-variant.
/// `allow_always` asks the *agent* to remember, so a scripted run would quietly
/// widen what later interactive sessions do — persistent state written from a
/// non-interactive context that Uniji, holding no policy, can neither see nor
/// undo.
///
/// `None` when nothing offered would allow the call. The run then fails as it
/// would without the flag rather than picking a rejection.
fn allow_once_option(options: &[PermissionOption]) -> Option<&PermissionOption> {
    options
        .iter()
        .find(|option| option.kind == PermissionOptionKind::AllowOnce)
        .or_else(|| {
            options
                .iter()
                .find(|option| permission_allows(&option.kind))
        })
}

/// A run that has decided to stop, waiting for its cancelled turn to end.
struct Stopping {
    failure: anyhow::Error,
    /// `None` waits for as long as the turn takes.
    deadline: Option<tokio::time::Instant>,
}

enum Stop {
    Now(anyhow::Error),
    AfterTurn(Stopping),
}

impl<'a, W: Output> TurnPrinter<'a, W> {
    fn new(session_id: SessionId, out: &'a mut W, permissions: Permissions) -> Self {
        Self {
            session_id,
            out,
            agent_entries: HashSet::new(),
            wrote: None,
            permissions,
            cancellable: false,
            stop_reason: None,
            appended_newline: false,
        }
    }

    fn read_row(&mut self, row: &SessionInfo) {
        self.cancellable = row.uniji.capabilities.cancel.is_some();
    }

    /// Reads until this session's turn ends, then finishes the output.
    async fn stream_turn(
        &mut self,
        (lines, questions): (&mut Reader, &mut Questions),
        writer: &mut DaemonWriter,
        prompt_id: &RequestId,
        interrupt: &mut Interrupt,
        limit: Option<tokio::time::Instant>,
    ) -> Result<()> {
        let mut stopping: Option<Stopping> = None;
        loop {
            let deadline = stopping.as_ref().and_then(|stop| stop.deadline);
            let line = tokio::select! {
                line = lines.next_line() => line?,
                () = interrupt.recv() => {
                    if stopping.is_some() {
                        self.finish().await?;
                        return Err(Failure::error(ExitKind::Interrupted, "interrupted"));
                    }
                    let stop = self.cancel_turn(writer, ExitKind::Interrupted, "interrupted", None);
                    stopping = Some(self.settle(stop.await?).await?);
                    continue;
                }
                () = sleep_until(limit), if stopping.is_none() => {
                    let grace = Some(tokio::time::Instant::now() + CANCELLED_TURN_GRACE);
                    let stop = self.cancel_turn(writer, ExitKind::TimedOut, "timed out", grace);
                    stopping = Some(self.settle(stop.await?).await?);
                    continue;
                }
                () = sleep_until(deadline) => {
                    let Some(stop) = stopping.take() else { continue };
                    self.finish().await?;
                    return Err(stop.failure);
                }
            };
            let Some(line) = line else {
                self.finish().await?;
                return Err(stopping.map_or_else(
                    || {
                        Failure::error(
                            ExitKind::NoDaemon,
                            "the daemon closed the connection before the turn ended",
                        )
                    },
                    |stop| stop.failure,
                ));
            };
            if line.trim().is_empty() {
                continue;
            }
            let Some(envelope) = questions.unasked(&line, writer).await? else {
                continue;
            };
            let event = match envelope {
                Envelope::Response {
                    id: Some(id),
                    payload: ResponsePayload::Error(error),
                } if id == *prompt_id => {
                    self.finish().await?;
                    return Err(refusal(&error, "the daemon refused the prompt"));
                }
                Envelope::Notification { method, params } => decode_event(&method, params),
                _ => None,
            };
            let Some(event) = event else {
                continue;
            };

            match self.absorb(event).await? {
                Absorbed::Done(outcome) => {
                    self.finish().await?;
                    if let Some(stop) = stopping {
                        return Err(stop.failure);
                    }
                    return match outcome {
                        Outcome::Ended => Ok(()),
                        Outcome::Failed(message) => {
                            Err(Failure::error(ExitKind::TurnFailed, message))
                        }
                        Outcome::AdapterExited => Err(Failure::adapter_exited()),
                    };
                }
                Absorbed::Answer(answer) => {
                    writer
                        .send(ClientRequest::RespondPermission(answer))
                        .await?;
                }
                Absorbed::Dismiss(dismissal) => {
                    writer
                        .send(ClientRequest::RespondElicitation(dismissal))
                        .await?;
                }
                Absorbed::PermissionNeeded(tool) if stopping.is_none() => {
                    let stop = self.permission_needed(writer, &tool).await?;
                    stopping = Some(self.settle(stop).await?);
                }
                Absorbed::PermissionNeeded(_) | Absorbed::Continue => {}
            }
        }
    }

    /// A stop that cannot wait for the turn finishes the output and fails the run.
    async fn settle(&mut self, stop: Stop) -> Result<Stopping> {
        match stop {
            Stop::Now(failure) => {
                self.finish().await?;
                Err(failure)
            }
            Stop::AfterTurn(stopping) => Ok(stopping),
        }
    }

    async fn cancel(&self, writer: &mut DaemonWriter) -> Result<()> {
        writer
            .send_cancel(CancelSessionNotification::new(self.session_id.clone()))
            .await?;
        Ok(())
    }

    /// Without a declared cancel the request stays pending for the next client.
    async fn permission_needed(&self, writer: &mut DaemonWriter, tool: &str) -> Result<Stop> {
        if !self.cancellable {
            return Ok(Stop::Now(Failure::error(
                ExitKind::RequiresAction,
                format!(
                    "{tool} needs permission; the request is still pending in session {}",
                    self.session_id
                ),
            )));
        }
        self.cancel(writer).await?;
        Ok(Stop::AfterTurn(Stopping {
            failure: Failure::error(
                ExitKind::RequiresAction,
                format!("{tool} needs permission; the turn was cancelled"),
            ),
            deadline: Some(tokio::time::Instant::now() + CANCELLED_TURN_GRACE),
        }))
    }

    /// An interrupt passes no deadline: a second signal is how a person stops waiting.
    async fn cancel_turn(
        &self,
        writer: &mut DaemonWriter,
        kind: ExitKind,
        cause: &str,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Stop> {
        if !self.cancellable {
            return Ok(Stop::Now(Failure::error(
                kind,
                format!(
                    "{cause}; the session declares no cancel, so the turn runs on in session {}",
                    self.session_id
                ),
            )));
        }
        self.cancel(writer).await?;
        Ok(Stop::AfterTurn(Stopping {
            failure: Failure::error(kind, format!("{cause}; the turn was cancelled")),
            deadline,
        }))
    }

    /// Feeds one event in, writing whatever part of it belongs on the sink.
    ///
    /// Everything is filtered by session id first: the daemon broadcasts every
    /// event to every promoted client, so an unfiltered reader would splice
    /// another session's turn into this one's output.
    async fn absorb(&mut self, event: Event) -> Result<Absorbed> {
        match event {
            // Answering another session's request would have a script approve an interactive
            // session's tool call.
            Event::PermissionRequested(params) if params.session_id == self.session_id => {
                return Ok(self.answer(params));
            }
            Event::ElicitationRequested(params)
                if params.session_id == self.session_id
                    && self.permissions != Permissions::Wait =>
            {
                return Ok(dismiss(params));
            }
            Event::SessionChanged(params) if params.session.id == self.session_id => {
                if *params.session.status() == SessionState::Lost {
                    return Ok(Absorbed::Done(Outcome::AdapterExited));
                }
                self.read_row(&params.session);
            }
            Event::TranscriptEntry(params) if params.session_id == self.session_id => {
                // The person's prompt and the agent's reasoning are entries too, and printing
                // either would corrupt the pipe.
                match &params.entry.body {
                    EntryBody::AgentMessage(_) => {
                        self.agent_entries.insert(params.entry.id);
                        self.write(&params.entry.body.text().unwrap_or_default())
                            .await?;
                    }
                    EntryBody::PlanUpdate(update) => {
                        if let uniji_protocol::entry::v2::PlanUpdateContent::Markdown(plan) =
                            &update.plan
                        {
                            if self.wrote == Some(false) {
                                self.write("\n").await?;
                            }
                            self.write(&plan.content).await?;
                        }
                    }
                    _ => {}
                }
            }
            Event::TranscriptAppend(params)
                if params.session_id == self.session_id
                    && self.agent_entries.contains(&params.entry_id) =>
            {
                if params.content["type"] == "text"
                    && let Some(text) = params.content["text"].as_str()
                {
                    self.write(text).await?;
                }
            }
            // Tool calls have their own rendering surfaces. `uniji run`'s output
            // is the agent's answer, so a call's progress is not part of it.
            Event::TranscriptUpdate(params) if params.session_id == self.session_id => {}
            // A turn that failed, or that its adapter's death ended, is not an
            // answer: `uniji run` exits on the outcome, so it must not read as `Ended`.
            Event::StateUpdate(params)
                if params.session_id == self.session_id && params.stop_reason.is_some() =>
            {
                self.stop_reason.clone_from(&params.stop_reason);
                return Ok(Absorbed::Done(turn_outcome(&params)));
            }
            _ => {}
        }

        Ok(Absorbed::Continue)
    }

    /// What this run does about one permission request for its own session.
    /// Nothing is ever answered on a person's behalf without the flag.
    fn answer(&self, request: PermissionRequestedNotification) -> Absorbed {
        let tool = if request.title.is_empty() {
            "a tool".to_string()
        } else {
            request.title.clone()
        };
        match self.permissions {
            Permissions::Wait => Absorbed::Continue,
            Permissions::Fail => Absorbed::PermissionNeeded(tool),
            Permissions::AllowAll => match allow_once_option(&request.options) {
                Some(option) => Absorbed::Answer(RespondPermissionRequest {
                    permission_id: request.permission_id,
                    outcome: RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(
                        option.option_id.clone(),
                    )),
                }),
                None => Absorbed::PermissionNeeded(tool),
            },
        }
    }

    /// Flushed per chunk: the reply is meant to stream, and a buffered pipe
    /// would hand it over all at once at exit.
    async fn write(&mut self, text: &str) -> Result<()> {
        if text.is_empty() {
            return Ok(());
        }
        let text = shown(text, self.out.is_terminal());
        self.out.write_all(text.as_bytes()).await?;
        self.out.flush().await?;
        self.wrote = Some(text.ends_with('\n'));
        Ok(())
    }

    /// One trailing newline, and only when the reply did not already end in
    /// one — a reply is a line of output, but a run that printed nothing must
    /// not print a blank line either.
    async fn finish(&mut self) -> Result<()> {
        if self.wrote == Some(false) {
            self.out.write_all(b"\n").await?;
            self.wrote = Some(true);
            self.appended_newline = true;
        }
        self.out.flush().await?;
        Ok(())
    }
}

/// The agent reads `cancel` as a form no client was shown.
fn dismiss(request: ElicitationRequestedNotification) -> Absorbed {
    eprintln!(
        "uniji: cancelled a question from the agent: {}",
        on_stderr(&request.message)
    );
    Absorbed::Dismiss(RespondElicitationRequest {
        elicitation_id: request.elicitation_id,
        response: CreateElicitationResponse::new(ElicitationAction::Cancel),
    })
}

async fn sleep_until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

/// How a turn ended: an adapter that exited, a failure, or an ordinary end.
fn turn_outcome(ended: &StateUpdateNotification) -> Outcome {
    match &ended.error {
        Some(error) if error.code == error_code::AGENT_UNAVAILABLE => Outcome::AdapterExited,
        Some(error) => Outcome::Failed(error.detailed()),
        None if ended.stop_reason.as_deref() == Some(STOP_ERROR) => {
            Outcome::Failed("the turn failed".to_string())
        }
        None => Outcome::Ended,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_print_session_asks_not_to_notify() {
        assert!(
            !super::print_session_params(uniji_protocol::session::NewSessionRequest::default())
                .uniji()
                .notifies()
        );
    }

    #[test]
    fn an_unattended_print_session_keeps_the_pushes_that_need_a_person() {
        let asked = super::print_session_params(
            uniji_protocol::session::NewSessionRequest::default().with_unattended(true),
        )
        .uniji();
        assert!(asked.notifies() && asked.is_unattended());
    }

    #[test]
    fn attaching_survives_an_unreadable_transcript_entry() {
        let result = serde_json::json!({
            "sessionId": "s1",
            "transcript": [
                {"id": 1, "body": 7},
                {"id": 2, "body": {"sessionUpdate": "_sh.uniji/unknown"}},
            ],
        });
        assert_eq!(super::opened_session_id(result).expect("an id"), "s1");
    }

    #[test]
    fn a_reply_naming_no_session_is_refused() {
        assert!(super::opened_session_id(serde_json::json!({"transcript": []})).is_err());
    }

    use uniji_protocol::entry::{
        BodyPatch, TranscriptAppendNotification, TranscriptEntry, TranscriptEntryNotification,
        TranscriptUpdateNotification, v2,
    };
    use uniji_protocol::envelope::RpcError;
    use uniji_protocol::prompt::{STOP_ERROR, StateUpdateNotification};
    use uniji_protocol::session::SessionChangedNotification;

    #[derive(Clone, Copy)]
    enum Speaker {
        User,
        Agent,
    }
    use serde_json::json;

    use super::*;

    fn lost(session: &str) -> Event {
        Event::SessionChanged(SessionChangedNotification {
            session: serde_json::from_value(json!({
                "sessionId": session, "title": "t", "cwd": null,
                "_meta": {"sh.uniji/session": {
                    "capabilities": {}, "promptCapabilities": {}, "agent": "stub",
                    "createdAt": 1, "state": "_sh.uniji/lost",
                    "lastError": "adapter process exited",
                }},
            }))
            .expect("a row"),
        })
    }

    fn recorded(session: &str, id: EntryId, body: EntryBody) -> Event {
        Event::TranscriptEntry(TranscriptEntryNotification {
            session_id: session.to_string(),
            entry: TranscriptEntry {
                id,
                turn: 0,
                recorded_at: 0,
                updated_at: 0,
                body,
            },
        })
    }

    fn message(session: &str, id: EntryId, role: Speaker, text: &str) -> Event {
        let content = vec![v2::ContentBlock::from(text)];
        let message_id = format!("m{id}");
        recorded(
            session,
            id,
            match role {
                Speaker::User => {
                    EntryBody::UserMessage(v2::UserMessage::new(message_id).content(content))
                }
                Speaker::Agent => {
                    EntryBody::AgentMessage(v2::AgentMessage::new(message_id).content(content))
                }
            },
        )
    }

    fn thought(session: &str, id: EntryId, text: &str) -> Event {
        recorded(
            session,
            id,
            EntryBody::AgentThought(
                v2::AgentThought::new(format!("t{id}")).content(vec![v2::ContentBlock::from(text)]),
            ),
        )
    }

    fn call(id: EntryId, title: &str, status: v2::ToolCallStatus) -> EntryBody {
        EntryBody::ToolCallUpdate(
            v2::ToolCallUpdate::new(format!("call_{id}"))
                .title(title)
                .kind(v2::ToolKind::Read)
                .status(status),
        )
    }

    fn append(session: &str, entry_id: EntryId, text: &str) -> Event {
        Event::TranscriptAppend(TranscriptAppendNotification {
            session_id: session.to_string(),
            entry_id,
            target: uniji_protocol::entry::ChunkTarget {
                session_update: "agent_message_chunk".to_string(),
                id_key: "messageId".to_string(),
                id: "m".to_string(),
            },
            content: json!({"type": "text", "text": text}),
            at: 0,
        })
    }

    /// Feeds `events` to a printer for `ours` and returns what reached the sink.
    async fn printed(ours: &str, events: Vec<Event>) -> String {
        let mut sink = Vec::new();
        let mut printer = TurnPrinter::new(ours.to_string(), &mut sink, Permissions::Fail);
        for event in events {
            printer.absorb(event).await.expect("absorbs");
        }
        printer.finish().await.expect("finishes");
        String::from_utf8(sink).expect("utf-8")
    }

    /// A markdown plan is the agent's answer to a planning turn, and codex-acp
    /// sent it as message text before the plan capability was declared.
    #[tokio::test]
    async fn a_markdown_plan_is_printed_on_a_line_of_its_own() {
        let plan = EntryBody::PlanUpdate(v2::PlanUpdate::new(v2::PlanUpdateContent::markdown(
            "plan-1",
            "## Plan\n- widen the body\n",
        )));
        let printed = printed(
            "s1",
            vec![
                message("s1", 1, Speaker::Agent, "Here is the plan:"),
                recorded("s1", 2, plan),
            ],
        )
        .await;

        assert_eq!(printed, "Here is the plan:\n## Plan\n- widen the body\n");
    }

    /// `uniji run` prints the agent's answer, not its reasoning and not the
    /// user's own prompt echoed back.
    #[tokio::test]
    async fn only_the_agents_text_is_printed() {
        let printed = printed(
            "s1",
            vec![
                message("s1", 1, Speaker::User, "what is 2+2?"),
                thought("s1", 2, "the user wants arithmetic"),
                message("s1", 3, Speaker::Agent, "4"),
            ],
        )
        .await;

        assert_eq!(
            printed, "4\n",
            "the prompt and the agent's thinking must never reach a pipe"
        );
    }

    /// The fold this task deletes: the printer used to re-derive which entry
    /// an append belonged to by tracking the entry most recently opened. It
    /// reads the body now, so a thought opening between an agent message and
    /// its continuation changes nothing.
    #[tokio::test]
    async fn a_chunk_continuing_the_agent_survives_a_thought_opening_after_it() {
        let printed = printed(
            "s1",
            vec![
                message("s1", 1, Speaker::Agent, "the answer"),
                thought("s1", 2, "checking"),
                append("s1", 1, " is 4"),
            ],
        )
        .await;

        assert_eq!(printed, "the answer is 4\n");
    }

    /// A tool call is not the agent's prose, so it does not reach the sink —
    /// but it must not corrupt the prose around it either. The tool call also
    /// progresses through a `TranscriptUpdate`, which must stay silent too.
    #[tokio::test]
    async fn a_tool_call_between_chunks_is_not_printed_as_agent_text() {
        let printed = printed(
            "s1",
            vec![
                message("s1", 1, Speaker::Agent, "Reading "),
                recorded(
                    "s1",
                    2,
                    call(2, "Read src/lib.rs", v2::ToolCallStatus::Pending),
                ),
                Event::TranscriptUpdate(TranscriptUpdateNotification {
                    session_id: "s1".to_string(),
                    entry_id: 2,
                    body: BodyPatch::whole(&call(
                        2,
                        "Read src/lib.rs",
                        v2::ToolCallStatus::Completed,
                    )),
                    at: 0,
                }),
                append("s1", 1, "the file now."),
            ],
        )
        .await;

        assert_eq!(printed, "Reading the file now.\n");
    }

    /// Every client is streamed every session's events, so the filter is what
    /// keeps another session's turn out of this run's stdout.
    #[tokio::test]
    async fn another_sessions_output_never_reaches_the_sink() {
        let printed = printed(
            "s1",
            vec![
                message("s2", 1, Speaker::Agent, "not ours"),
                append("s2", 1, " either"),
                message("s1", 1, Speaker::Agent, "ours"),
            ],
        )
        .await;

        assert_eq!(printed, "ours\n");
    }

    #[tokio::test]
    async fn chunks_are_concatenated_verbatim() {
        let printed = printed(
            "s1",
            vec![
                message("s1", 1, Speaker::Agent, "hello"),
                message("s1", 2, Speaker::Agent, " from "),
                message("s1", 3, Speaker::Agent, "the stub"),
            ],
        )
        .await;

        assert_eq!(
            printed, "hello from the stub\n",
            "a streamed reply is one line of output, not one line per chunk"
        );
    }

    #[tokio::test]
    async fn a_reply_that_already_ends_in_a_newline_gains_no_second_one() {
        let printed = printed("s1", vec![message("s1", 1, Speaker::Agent, "done\n")]).await;
        assert_eq!(printed, "done\n");
    }

    async fn appended_newline(events: Vec<Event>) -> bool {
        let mut sink = Vec::new();
        let mut printer = TurnPrinter::new("s1".to_string(), &mut sink, Permissions::Fail);
        for event in events {
            printer.absorb(event).await.expect("absorbs");
        }
        printer.finish().await.expect("finishes");
        printer.appended_newline
    }

    #[tokio::test]
    async fn only_a_newline_the_run_added_is_marked_as_its_own() {
        assert!(appended_newline(vec![message("s1", 1, Speaker::Agent, "done")]).await);
        assert!(!appended_newline(vec![message("s1", 1, Speaker::Agent, "done\n")]).await);
        assert!(!appended_newline(vec![]).await);
    }

    /// A run whose agent said nothing prints nothing at all — a lone blank
    /// line is noise in a pipe.
    #[tokio::test]
    async fn a_silent_turn_prints_nothing() {
        assert_eq!(printed("s1", vec![]).await, "");
    }

    use tokio::io::AsyncWrite;

    struct Tty(Vec<u8>);

    impl AsyncWrite for Tty {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::pin::Pin::new(&mut self.0).poll_write(cx, buf)
        }

        fn poll_flush(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.0).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.0).poll_shutdown(cx)
        }
    }

    impl Output for Tty {
        fn is_terminal(&self) -> bool {
            true
        }
    }

    const CLIPBOARD_WRITE: &str = "copied\x1b]52;c;aGVsbG8=\x07";

    #[tokio::test]
    async fn a_terminal_never_receives_an_escape_from_the_agent() {
        let mut sink = Tty(Vec::new());
        let mut printer = TurnPrinter::new("s1".to_string(), &mut sink, Permissions::Fail);
        printer
            .absorb(message("s1", 1, Speaker::Agent, CLIPBOARD_WRITE))
            .await
            .expect("absorbs");
        printer.finish().await.expect("finishes");
        assert!(!sink.0.contains(&0x1b));
        assert_eq!(
            String::from_utf8(sink.0).expect("utf-8"),
            "copied\\x1b]52;c;aGVsbG8=\\x07\n"
        );
    }

    #[tokio::test]
    async fn a_pipe_keeps_the_agent_bytes() {
        let printed = printed(
            "s1",
            vec![message("s1", 1, Speaker::Agent, CLIPBOARD_WRITE)],
        )
        .await;
        assert_eq!(printed, format!("{CLIPBOARD_WRITE}\n"));
    }

    #[tokio::test]
    async fn a_turn_ending_is_the_only_success_outcome() {
        let mut sink = Vec::new();
        let mut printer = TurnPrinter::new("s1".to_string(), &mut sink, Permissions::Fail);

        let outcome = printer
            .absorb(Event::StateUpdate(StateUpdateNotification::turn_ended(
                "s1".to_string(),
                "end_turn".to_string(),
                None,
            )))
            .await
            .expect("absorbs");
        assert!(matches!(outcome, Absorbed::Done(Outcome::Ended)));
    }

    /// ...but not every turn ending is one. A turn the adapter's death closed
    /// carries a reply that never arrived, and a run that reported it as a
    /// clean finish would exit 0 on a truncated answer.
    #[tokio::test]
    async fn a_turn_closed_by_the_adapter_dying_fails_the_run() {
        let mut sink = Vec::new();
        let mut printer = TurnPrinter::new("s1".to_string(), &mut sink, Permissions::Fail);

        let outcome = printer
            .absorb(Event::StateUpdate(StateUpdateNotification::turn_ended(
                "s1".to_string(),
                STOP_ERROR.to_string(),
                Some(RpcError::agent_unavailable("adapter exited")),
            )))
            .await
            .expect("absorbs");
        assert!(matches!(outcome, Absorbed::Done(Outcome::AdapterExited)));
    }

    /// ...and another session ending its turn must not end ours.
    #[tokio::test]
    async fn another_sessions_turn_ending_is_ignored() {
        let mut sink = Vec::new();
        let mut printer = TurnPrinter::new("s1".to_string(), &mut sink, Permissions::Fail);

        let outcome = printer
            .absorb(Event::StateUpdate(StateUpdateNotification::turn_ended(
                "s2".to_string(),
                "end_turn".to_string(),
                None,
            )))
            .await
            .expect("absorbs");
        assert_eq!(outcome, Absorbed::Continue);
    }

    /// An agent's generic message keeps the reason it put in `data`.
    #[tokio::test]
    async fn a_failed_turn_reports_the_agents_error_detail() {
        let mut sink = Vec::new();
        let mut printer = TurnPrinter::new("s1".to_string(), &mut sink, Permissions::Fail);

        let outcome = printer
            .absorb(Event::StateUpdate(StateUpdateNotification::turn_ended(
                "s1".to_string(),
                STOP_ERROR.to_string(),
                Some(
                    RpcError::internal_error("Internal error")
                        .with_data("the credential expired".into()),
                ),
            )))
            .await
            .expect("absorbs");
        assert_eq!(
            outcome,
            Absorbed::Done(Outcome::Failed(
                "Internal error: the credential expired".to_string()
            ))
        );
    }

    #[tokio::test]
    async fn a_failed_turn_and_a_dead_adapter_both_fail_the_run() {
        for event in [
            Event::StateUpdate(StateUpdateNotification::turn_ended(
                "s1".to_string(),
                STOP_ERROR.to_string(),
                Some(RpcError::new(-32603, "turn failed")),
            )),
            lost("s1"),
        ] {
            let mut sink = Vec::new();
            let mut printer = TurnPrinter::new("s1".to_string(), &mut sink, Permissions::Fail);
            let outcome = printer.absorb(event).await.expect("absorbs");
            assert!(
                matches!(
                    outcome,
                    Absorbed::Done(Outcome::Failed(_) | Outcome::AdapterExited)
                ),
                "a failure must not be reported as a completed turn"
            );
        }
    }

    #[tokio::test]
    async fn an_adapter_exit_reads_the_same_whichever_frame_arrives_first() {
        let exited = || lost("s1");
        let turn_ended = || {
            Event::StateUpdate(StateUpdateNotification::turn_ended(
                "s1".to_string(),
                STOP_ERROR.to_string(),
                Some(RpcError::agent_unavailable(
                    "the agent went away before the prompt reached it",
                )),
            ))
        };
        let expected = Absorbed::Done(Outcome::AdapterExited);
        for (first, second) in [(exited(), turn_ended()), (turn_ended(), exited())] {
            let mut sink = Vec::new();
            let mut printer = TurnPrinter::new("s1".to_string(), &mut sink, Permissions::Fail);
            assert_eq!(printer.absorb(first).await.expect("absorbs"), expected);
            assert_eq!(printer.absorb(second).await.expect("absorbs"), expected);
        }
    }

    fn option(id: &str, kind: PermissionOptionKind) -> PermissionOption {
        PermissionOption::new(id, id, kind)
    }

    fn answer(option_id: &str) -> Absorbed {
        Absorbed::Answer(RespondPermissionRequest {
            permission_id: "perm-1".to_string(),
            outcome: RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(option_id)),
        })
    }

    fn requested(session: &str, options: Vec<PermissionOption>) -> Event {
        Event::PermissionRequested(PermissionRequestedNotification {
            session_id: session.to_string(),
            permission_id: "perm-1".to_string(),
            title: String::new(),
            description: None,
            subject: None,
            options,
            meta: None,
        })
    }

    /// What the run does about `request`, with the flag set or not.
    async fn absorbed(permissions: Permissions, ours: &str, event: Event) -> Absorbed {
        let mut sink = Vec::new();
        let mut printer = TurnPrinter::new(ours.to_string(), &mut sink, permissions);
        printer.absorb(event).await.expect("absorbs")
    }

    /// An unattended run that answered for itself would be the auto-approve
    /// this frame deleted, moved one process to the left.
    #[tokio::test]
    async fn without_the_flag_a_permission_request_fails_the_run_unanswered() {
        let offered = || {
            requested(
                "s1",
                vec![
                    option("allow", PermissionOptionKind::AllowOnce),
                    option("reject", PermissionOptionKind::RejectOnce),
                ],
            )
        };
        assert_eq!(
            absorbed(Permissions::Fail, "s1", offered()).await,
            Absorbed::PermissionNeeded("a tool".to_string())
        );
        assert_eq!(
            absorbed(Permissions::Wait, "s1", offered()).await,
            Absorbed::Continue
        );
    }

    /// `allow_once`, never `allow_always` — the latter asks the *agent* to
    /// remember, so a scripted run would quietly widen what later interactive
    /// sessions do.
    #[tokio::test]
    async fn the_flag_answers_allow_once_even_when_allow_always_was_offered_first() {
        let absorbed = absorbed(
            Permissions::AllowAll,
            "s1",
            requested(
                "s1",
                vec![
                    option("always", PermissionOptionKind::AllowAlways),
                    option("once", PermissionOptionKind::AllowOnce),
                    option("reject", PermissionOptionKind::RejectOnce),
                ],
            ),
        )
        .await;
        assert_eq!(
            absorbed,
            answer("once"),
            "the once-variant wins regardless of the order the agent offered them"
        );
    }

    /// ...falling back to the first allow-shaped option only when no
    /// once-variant exists at all.
    #[tokio::test]
    async fn an_agent_offering_no_once_variant_falls_back_to_the_first_allow_shaped_one() {
        let absorbed = absorbed(
            Permissions::AllowAll,
            "s1",
            requested(
                "s1",
                vec![
                    option("reject", PermissionOptionKind::RejectOnce),
                    option("always", PermissionOptionKind::AllowAlways),
                ],
            ),
        )
        .await;
        assert_eq!(absorbed, answer("always"));
    }

    /// Picking a rejection on a script's behalf would be as much a choice
    /// nobody made as approving would be.
    #[tokio::test]
    async fn a_request_with_no_allow_shaped_option_fails_the_run_unanswered() {
        let absorbed = absorbed(
            Permissions::AllowAll,
            "s1",
            requested(
                "s1",
                vec![
                    option("reject", PermissionOptionKind::RejectOnce),
                    option("never", PermissionOptionKind::RejectAlways),
                ],
            ),
        )
        .await;
        assert_eq!(absorbed, Absorbed::PermissionNeeded("a tool".to_string()));
    }

    /// The filter that keeps a script from approving an interactive session's
    /// tool call. Every client is streamed every session's requests, so this is
    /// the whole defence.
    #[tokio::test]
    async fn another_sessions_permission_request_is_never_answered() {
        let absorbed = absorbed(
            Permissions::AllowAll,
            "s1",
            requested("s2", vec![option("allow", PermissionOptionKind::AllowOnce)]),
        )
        .await;
        assert_eq!(
            absorbed,
            Absorbed::Continue,
            "a `uniji run` must not answer for a session it is not driving"
        );
    }

    fn elicited(session: &str) -> Event {
        Event::ElicitationRequested(
            serde_json::from_value(json!({
                "sessionId": session,
                "elicitationId": "e1",
                "mode": "form",
                "message": "Which branch?",
                "requestedSchema": {"type": "object", "properties": {}},
            }))
            .expect("an elicitation"),
        )
    }

    #[tokio::test]
    async fn a_question_is_cancelled_unless_the_run_waits() {
        for permissions in [Permissions::Fail, Permissions::AllowAll] {
            let Absorbed::Dismiss(dismissal) = absorbed(permissions, "s1", elicited("s1")).await
            else {
                panic!("{permissions:?} answers the question");
            };
            assert_eq!(dismissal.response.action, ElicitationAction::Cancel);
        }
        assert_eq!(
            absorbed(Permissions::Wait, "s1", elicited("s1")).await,
            Absorbed::Continue
        );
        assert_eq!(
            absorbed(Permissions::Fail, "s1", elicited("s2")).await,
            Absorbed::Continue
        );
    }

    /// ...but somebody else's failed turn does not.
    #[tokio::test]
    async fn another_sessions_failed_turn_is_ignored() {
        let mut sink = Vec::new();
        let mut printer = TurnPrinter::new("s1".to_string(), &mut sink, Permissions::Fail);

        let outcome = printer
            .absorb(Event::StateUpdate(StateUpdateNotification::turn_ended(
                "s2".to_string(),
                STOP_ERROR.to_string(),
                Some(RpcError::new(-32603, "not ours")),
            )))
            .await
            .expect("absorbs");
        assert_eq!(outcome, Absorbed::Continue);
    }
}
