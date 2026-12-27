//! `uniji session-mcp`: the MCP server the daemon hands each session for the
//! tools that act on the session itself, speaking MCP to the agent on stdio and
//! uniji-protocol to the daemon.

mod args;
mod listing;
mod reply;
mod wording;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, Implementation, ServerCapabilities, ServerConfig};
use rmcp::{ServerHandler, ServiceExt, tool, tool_handler, tool_router};
use uniji_protocol::daemon::{
    ArchiveSelfOutcome, ArchiveSelfRequest, ArchiveSelfResponse, AskModeRequest, AttachSelfRequest,
    AttachSelfResponse, CloseSelfRequest, DaemonRequest, ForkSelfRequest, ListSelfRequest,
    NeedsUserRequest, SendSelfRequest, SendSelfResponse, SetSelfTitleRequest, StartSelfRequest,
};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ForkSessionResponse, ListSessionsResponse, NewSessionResponse, SessionInfo,
    SetSessionTitleResponse,
};
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionConfigOption, SessionOptionsRequest, SessionOptionsResponse,
};
use uniji_server::SESSION_TOKEN_ENV;

use crate::daemon_link::{Link, Refusal, SOCKET_ENV, answered};
use crate::exit::{ExitKind, exit_kind};
use crate::session::{Preview, Until};
use crate::tool_schema::slimmed;
use args::{
    ArchiveArgs, AttachArgs, CloseArgs, ForkArgs, GetArgs, ListArgs, ReadReplyArgs, RenameArgs,
    RequestAttentionArgs, SendArgs, StartArgs, UntilArg, WaitArgs,
};
use listing::{details, listing, started_in};
use reply::{last_reply, turns_answer};
use wording::{
    ARCHIVE, ATTACH, ATTENTION_REQUESTED, CLOSE, FORK, GET, LIST, NOTICE_COMING, READ_REPLY,
    RENAME, REQUEST_ATTENTION, SEND, SESSION_INSTRUCTIONS, START, WAIT,
};

/// Below the tool-call limit of the clients that set one shortest.
const DEFAULT_WAIT_SECS: u64 = 50;

#[derive(Debug)]
pub(crate) struct Environment {
    pub(crate) socket: PathBuf,
    pub(crate) token: String,
}

/// # Errors
///
/// When either variable is unset, naming it.
pub(crate) fn from_env(var: impl Fn(&str) -> Option<String>) -> Result<Environment> {
    let socket = var(SOCKET_ENV).with_context(|| format!("{SOCKET_ENV} is not set"))?;
    let token =
        var(SESSION_TOKEN_ENV).with_context(|| format!("{SESSION_TOKEN_ENV} is not set"))?;
    Ok(Environment {
        socket: PathBuf::from(socket),
        token,
    })
}

/// Serves MCP on stdio until the agent closes it.
///
/// # Errors
///
/// When the daemon cannot be reached or refuses the handshake.
pub(crate) async fn run(environment: Environment) -> Result<()> {
    let server = SessionServer::connect(&environment.socket, environment.token).await?;
    server
        .serve(rmcp::transport::stdio())
        .await?
        .waiting()
        .await?;
    Ok(())
}

/// Reads one variable of the process's environment.
type Environ = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

#[derive(Clone)]
pub(crate) struct SessionServer {
    socket: PathBuf,
    link: Arc<Link>,
    token: String,
    env: Environ,
    tool_router: ToolRouter<Self>,
}

impl SessionServer {
    /// # Errors
    ///
    /// When the daemon cannot be reached or refuses the handshake.
    pub(crate) async fn connect(socket: &Path, token: String) -> Result<Self> {
        Ok(Self {
            socket: socket.to_path_buf(),
            link: Arc::new(Link::connect(socket).await?),
            token,
            env: Arc::new(crate::read_env),
            tool_router: slimmed(Self::tool_router()),
        })
    }

    async fn call(&self, request: &DaemonRequest) -> Result<serde_json::Value, String> {
        self.link
            .call_method(request.method(), request.params())
            .await
    }

    async fn sessions(&self, archived: bool) -> Result<Vec<SessionInfo>, String> {
        Ok(self.listing_as_caller(archived).await?.1)
    }

    /// The session bound to the token, refused once it is unbound, and every listed session.
    async fn listing_as_caller(
        &self,
        archived: bool,
    ) -> Result<(Option<String>, Vec<SessionInfo>), String> {
        let request = DaemonRequest::ListSelf(ListSelfRequest {
            token: self.token.clone(),
            archived: archived.then_some(true),
        });
        let mut listed = self.call(&request).await?;
        let caller = listed
            .as_object_mut()
            .and_then(|members| members.remove("caller"))
            .and_then(|caller| caller.as_str().map(str::to_string));
        let sessions = serde_json::from_value::<ListSessionsResponse>(listed)
            .map_err(|error| error.to_string())?
            .sessions;
        Ok((caller, sessions))
    }

    /// Checks the token is still bound and that `id` is another session's.
    async fn other_session(&self, id: &str) -> Result<(), String> {
        let (caller, _) = self.listing_as_caller(false).await?;
        if caller.as_deref() == Some(id) {
            return Err("a session cannot wait on or read itself".to_string());
        }
        Ok(())
    }

    /// The calling session's directory, refused once the token is unbound.
    async fn caller_cwd(&self) -> Result<Option<PathBuf>, String> {
        let (caller, sessions) = self.listing_as_caller(false).await?;
        Ok(sessions
            .into_iter()
            .find(|session| Some(&session.id) == caller.as_ref())
            .and_then(|session| session.cwd))
    }

    /// The model, effort and mode asked for, checked against the agent's preview.
    async fn starting_values(
        &self,
        args: &StartArgs,
    ) -> Result<Vec<InitialSessionConfigOption>, String> {
        if args.asked().is_empty() {
            return Ok(Vec::new());
        }
        let cwd = match &args.cwd {
            Some(cwd) => Some(PathBuf::from(cwd)),
            None => self.caller_cwd().await?,
        };
        let chosen = crate::session::starting_values(
            args.asked(),
            &mut Previewing {
                link: &self.link,
                agent: args.agent.clone(),
                cwd,
            },
        )
        .await
        .map_err(|error| format!("{error:#}"))?;
        chosen
            .map(|chosen| crate::session::starting_options(&chosen))
            .ok_or_else(|| unvouched(args))
    }

    async fn start_later(&self, at: &str, args: StartArgs) -> Result<String, String> {
        let caller_cwd = self.caller_cwd().await?;
        let cwd = args
            .cwd
            .map(PathBuf::from)
            .or(caller_cwd)
            .ok_or("this session has no directory: give cwd")?;
        if !cwd.is_absolute() {
            return Err(format!("cwd {} is not absolute", cwd.display()));
        }
        if let Some(mode) = args.mode.as_deref() {
            let config_options = self.scheduled_mode(args.agent.clone(), mode, &cwd).await;
            let ask = DaemonRequest::AskMode(AskModeRequest {
                token: self.token.clone(),
                config_options,
            });
            self.link
                .call_refusable(ask.method(), ask.params())
                .await
                .map_err(|refusal| refusal.message)?;
        }
        let request = crate::session::StartRequest {
            agent: args.agent,
            cwd,
            title: args.title,
            worktree: args.worktree.unwrap_or(false),
            unattended: args.unattended.unwrap_or(false),
            model: args.model,
            effort: args.effort,
            mode: args.mode,
            prompt: args.prompt,
        };
        let instance = instance_at(
            &self.socket,
            uniji_config::Instance::resolve(None, None).ok(),
        )
        .ok_or("the daemon's socket has no directory")?;
        crate::session::later::schedule(at, &request, &instance, &*self.env)
            .await
            .and_then(|later| crate::document::render(&later))
            .map_err(|error| format!("{error:#}"))
    }

    /// The mode as the agent's preview names it, or as given when the preview cannot say.
    async fn scheduled_mode(
        &self,
        agent: Option<String>,
        mode: &str,
        cwd: &Path,
    ) -> Vec<InitialSessionConfigOption> {
        let asked = crate::session::Asked {
            model: None,
            effort: None,
            mode: Some(mode),
        };
        let previewed = crate::session::starting_values(
            asked,
            &mut Previewing {
                link: &self.link,
                agent,
                cwd: Some(cwd.to_path_buf()),
            },
        )
        .await;
        match previewed {
            Ok(Some(chosen)) => crate::session::starting_options(&chosen),
            _ => vec![InitialSessionConfigOption::new(
                "mode",
                uniji_protocol::session_options::SessionConfigOptionValue::id(mode),
            )],
        }
    }

    async fn start(&self, mut args: StartArgs) -> Result<String, String> {
        let notify = args.notify_on_finish == Some(true);
        if let Some(at) = args.at.take() {
            if notify {
                return Err(
                    "a session started later has no parent to notify: leave out \
                            notify_on_finish or at"
                        .to_string(),
                );
            }
            return self.start_later(&at, args).await;
        }
        let config_options = self.starting_values(&args).await?;
        let request = DaemonRequest::StartSelf(StartSelfRequest {
            token: self.token.clone(),
            adapter: args.agent,
            cwd: args.cwd,
            worktree: args.worktree,
            title: args.title,
            prompt: args.prompt,
            config_options,
            unattended: args.unattended,
            notify_on_finish: args.notify_on_finish,
        });
        let answer = self
            .link
            .call_refusable(request.method(), request.params())
            .await
            .map_err(start_refused)?;
        let started: NewSessionResponse =
            serde_json::from_value(answer).map_err(|error| error.to_string())?;
        let answer = started_in(&started.session_id.to_string(), self.sessions(false).await);
        Ok(if notify {
            format!("{answer} {NOTICE_COMING}")
        } else {
            answer
        })
    }
}

/// The instance `socket` belongs to: `usual` when it is that one, since a socket's path has lost
/// the links a supervisor job is found by.
fn instance_at(
    socket: &Path,
    usual: Option<uniji_config::Instance>,
) -> Option<uniji_config::Instance> {
    usual
        .filter(|usual| usual.socket() == socket)
        .or_else(|| socket.parent().map(uniji_config::Instance::at))
}

struct Previewing<'a> {
    link: &'a Link,
    agent: Option<String>,
    cwd: Option<PathBuf>,
}

impl Preview for Previewing<'_> {
    async fn options(
        &mut self,
        starting: Vec<InitialSessionConfigOption>,
    ) -> Result<Vec<SessionConfigOption>> {
        let preview = SessionOptionsRequest {
            cwd: self.cwd.clone(),
            ..SessionOptionsRequest::default()
        }
        .with_adapter(self.agent.clone())
        .with_starting_values(starting);
        let answer = self
            .link
            .call(ClientRequest::SessionOptions(preview))
            .await
            .map_err(anyhow::Error::msg)?;
        Ok(serde_json::from_value::<SessionOptionsResponse>(answer)?.config_options)
    }
}

fn unvouched(args: &StartArgs) -> String {
    let asked: Vec<String> = [
        ("model", &args.model),
        ("effort", &args.effort),
        ("mode", &args.mode),
    ]
    .into_iter()
    .filter_map(|(name, value)| Some(format!("{name} {}", value.as_ref()?)))
    .collect();
    format!(
        "the agent's preview does not offer {} before a session runs; start without them, or \
         with `uniji session start --model <model> --effort <effort> --mode <mode>`, which \
         checks them on the running \
         session",
        asked.join(" with ")
    )
}

/// A step after the session exists can fail; the answer still names the session.
fn start_refused(refusal: Refusal) -> String {
    match refusal
        .data
        .as_ref()
        .and_then(|data| data.get("sessionId"))
        .and_then(serde_json::Value::as_str)
    {
        Some(id) => format!("Started session {id}, but {}", refusal.message),
        None => refusal.message,
    }
}

#[tool_router]
impl SessionServer {
    #[tool(description = ARCHIVE)]
    async fn archive_session(&self, Parameters(args): Parameters<ArchiveArgs>) -> CallToolResult {
        let other = args.id.clone();
        let request = DaemonRequest::ArchiveSelf(ArchiveSelfRequest {
            token: self.token.clone(),
            session_id: args.id,
            note: args.note,
            force: args.force,
        });
        answered(self.call(&request).await.and_then(|value| {
            let result: ArchiveSelfResponse =
                serde_json::from_value(value).map_err(|error| error.to_string())?;
            Ok(match result.outcome {
                ArchiveSelfOutcome::Armed => {
                    "This session archives when this turn ends.".to_string()
                }
                ArchiveSelfOutcome::Archived => match &other {
                    Some(id) => format!("Archived session {id}."),
                    None => "This session is archived.".to_string(),
                },
                ArchiveSelfOutcome::Checking => format!(
                    "Nothing is archived yet. Check this first, then call archive_session \
                     again with a note saying what you found: {}",
                    result.prompt.unwrap_or_default()
                ),
                ArchiveSelfOutcome::Other(outcome) => {
                    format!("The archive was answered {outcome}.")
                }
            })
        }))
    }

    #[tool(description = RENAME)]
    async fn rename_session(&self, Parameters(args): Parameters<RenameArgs>) -> CallToolResult {
        let request = DaemonRequest::SetSelfTitle(SetSelfTitleRequest {
            token: self.token.clone(),
            title: args.title,
        });
        answered(self.call(&request).await.and_then(|value| {
            let kept: SetSessionTitleResponse =
                serde_json::from_value(value).map_err(|error| error.to_string())?;
            Ok(format!("This session is titled {}.", kept.title))
        }))
    }

    #[tool(description = FORK)]
    async fn fork_session(&self, Parameters(args): Parameters<ForkArgs>) -> CallToolResult {
        let request = DaemonRequest::ForkSelf(ForkSelfRequest {
            token: self.token.clone(),
            title: args.title,
        });
        answered(self.call(&request).await.and_then(|value| {
            let fork: ForkSessionResponse =
                serde_json::from_value(value).map_err(|error| error.to_string())?;
            Ok(format!("Forked into session {}.", fork.session_id))
        }))
    }

    #[tool(description = START)]
    async fn start_session(&self, Parameters(args): Parameters<StartArgs>) -> CallToolResult {
        answered(self.start(args).await)
    }

    #[tool(description = WAIT)]
    async fn wait_session(&self, Parameters(args): Parameters<WaitArgs>) -> CallToolResult {
        let until = match args.until {
            Some(UntilArg::RequiresAction) => Until::RequiresAction,
            Some(UntilArg::Idle) | None => Until::Idle,
        };
        let timeout = Duration::from_secs(args.timeout.unwrap_or(DEFAULT_WAIT_SECS));
        let id = &args.id;
        let timed_out = || {
            format!(
                "The timeout passed with session {id} still working; call again to keep waiting."
            )
        };
        let waited = tokio::time::timeout(timeout, async {
            self.other_session(id).await?;
            let mut out = Vec::new();
            let waited =
                crate::session::wait(&self.socket, id, until, Some(timeout), false, &mut out).await;
            match waited {
                Ok(()) => Ok(format!("Session {id}'s turn ended.")),
                Err(error) => match exit_kind(&error) {
                    ExitKind::RequiresAction => Ok(format!("{error:#}.")),
                    ExitKind::TimedOut => Ok(timed_out()),
                    _ => Err(format!("{error:#}")),
                },
            }
        })
        .await;
        answered(waited.unwrap_or_else(|_| Ok(timed_out())))
    }

    #[tool(description = READ_REPLY)]
    async fn read_reply(&self, Parameters(args): Parameters<ReadReplyArgs>) -> CallToolResult {
        if let Err(refused) = self.other_session(&args.id).await {
            return answered(Err(refused));
        }
        let read = match args.turns {
            Some(count) => crate::session::last_turns(&self.socket, &args.id, count)
                .await
                .map(|turns| turns_answer(&turns, &args.id)),
            None => last_reply(&self.socket, &args.id).await,
        };
        answered(read.map_err(|error| format!("{error:#}")))
    }

    #[tool(description = CLOSE)]
    async fn close_session(&self, Parameters(args): Parameters<CloseArgs>) -> CallToolResult {
        let request = DaemonRequest::CloseSelf(CloseSelfRequest {
            token: self.token.clone(),
            session_id: args.id.clone(),
        });
        answered(self.call(&request).await.map(|_| {
            format!(
                "Closed session {}; the next prompt starts its agent again.",
                args.id
            )
        }))
    }

    #[tool(description = SEND)]
    async fn send_message(&self, Parameters(args): Parameters<SendArgs>) -> CallToolResult {
        let request = DaemonRequest::SendSelf(SendSelfRequest {
            token: self.token.clone(),
            session_id: args.id.clone(),
            message: args.message,
        });
        answered(self.call(&request).await.and_then(|value| {
            let sent: SendSelfResponse =
                serde_json::from_value(value).map_err(|error| error.to_string())?;
            Ok(if sent.queued {
                format!(
                    "Sent to session {}; it queues behind the turn running there.",
                    args.id
                )
            } else {
                format!("Sent to session {}.", args.id)
            })
        }))
    }

    #[tool(description = ATTACH)]
    async fn attach_file(&self, Parameters(args): Parameters<AttachArgs>) -> CallToolResult {
        let request = DaemonRequest::AttachSelf(AttachSelfRequest {
            token: self.token.clone(),
            path: args.path,
        });
        answered(self.call(&request).await.and_then(|value| {
            let attached: AttachSelfResponse =
                serde_json::from_value(value).map_err(|error| error.to_string())?;
            let link = attached.link;
            Ok(match link.mime_type {
                Some(mime_type) => {
                    format!("Attached {} ({}) to this turn.", link.name, mime_type.0)
                }
                None => format!("Attached {} to this turn.", link.name),
            })
        }))
    }

    #[tool(description = LIST)]
    async fn list_sessions(&self, Parameters(args): Parameters<ListArgs>) -> CallToolResult {
        answered(
            self.sessions(args.archived.unwrap_or(false))
                .await
                .and_then(|sessions| listing(sessions, args.cwd.as_deref())),
        )
    }

    #[tool(description = GET)]
    async fn get_session(&self, Parameters(args): Parameters<GetArgs>) -> CallToolResult {
        answered(
            self.listing_as_caller(true)
                .await
                .and_then(|(caller, sessions)| {
                    details(&sessions, args.id.as_deref(), caller.as_deref())
                }),
        )
    }

    #[tool(description = REQUEST_ATTENTION)]
    async fn request_attention(
        &self,
        Parameters(args): Parameters<RequestAttentionArgs>,
    ) -> CallToolResult {
        let request = DaemonRequest::NeedsUser(NeedsUserRequest {
            token: self.token.clone(),
            reason: args.reason,
            details: None,
        });
        answered(
            self.call(&request)
                .await
                .map(|_| ATTENTION_REQUESTED.to_string()),
        )
    }
}

// `tool_handler` generates async trait methods with nothing to await (rmcp-macros 3.8).
#[allow(clippy::unused_async_trait_impl)]
#[tool_handler(router = self.tool_router)]
impl ServerHandler for SessionServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("uniji", env!("CARGO_PKG_VERSION")))
            .with_instructions(SESSION_INSTRUCTIONS)
    }
}

#[cfg(test)]
mod get_session_tests;

#[cfg(test)]
mod read_reply_tests;

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    use rmcp::model::{CallToolRequestParams, CallToolResult, ClientConfig};
    use rmcp::service::RunningService;
    use rmcp::{ClientHandler, RoleClient, ServiceExt};
    use uniji_daemon::state::SharedState;
    use uniji_daemon::testing::Gate;
    use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
    use uniji_protocol::request::ClientRequest;
    use uniji_protocol::session::{
        ListSessionsRequest, ListSessionsResponse, NewSessionRequest, NewSessionResponse,
        SessionId, SessionInfo, SettingValue,
    };

    use super::listing::LISTED;
    use super::*;
    use crate::session::later::tests::StubCroniji;

    #[derive(Debug, Clone, Default)]
    pub(super) struct Agent;

    impl ClientHandler for Agent {
        fn get_info(&self) -> ClientConfig {
            ClientConfig::default()
        }
    }

    pub(super) struct Daemon {
        _dir: tempfile::TempDir,
        socket: PathBuf,
        pub(super) state: Arc<SharedState>,
        pub(super) session_id: SessionId,
        pub(super) gate: Gate,
    }

    pub(super) async fn daemon() -> Daemon {
        let gate = Gate::closed();
        let runner = uniji_daemon::testing::stub_runner(
            "stub-session",
            Some(gate.clone()),
            uniji_daemon::proxy::TraceLog::new(),
            Arc::new(AtomicUsize::new(0)),
        );
        daemon_on(runner, gate).await
    }

    async fn daemon_on(runner: uniji_daemon::adapter::AdapterRunner, gate: Gate) -> Daemon {
        let dir = tempfile::tempdir().expect("tempdir");
        let adapters = vec![("stub".to_string(), runner)];
        let (state, _events) =
            uniji_daemon::testing::harness_at(dir.path().join("sessions"), adapters);
        let socket = dir.path().join("uniji.sock");
        let listener = uniji_daemon::ipc::bind(&socket).expect("binds");
        tokio::spawn(uniji_daemon::ipc::serve_on(listener, state.clone()));
        let created = uniji_daemon::ipc::handle_request(
            ClientRequest::NewSession(NewSessionRequest::default()),
            &state,
        )
        .await
        .expect("the stub starts");
        let session_id = serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
        Daemon {
            _dir: dir,
            socket,
            state,
            session_id,
            gate,
        }
    }

    async fn agent(socket: &Path, token: &str) -> RunningService<RoleClient, Agent> {
        agent_in(socket, token, Arc::new(crate::read_env)).await
    }

    async fn agent_in(
        socket: &Path,
        token: &str,
        env: Environ,
    ) -> RunningService<RoleClient, Agent> {
        let mut server = SessionServer::connect(socket, token.to_string())
            .await
            .expect("connects");
        server.env = env;
        let (server_side, agent_side) = tokio::io::duplex(64 * 1024);
        tokio::spawn(async move {
            if let Ok(running) = server.serve(server_side).await {
                let _ = running.waiting().await;
            }
        });
        Agent.serve(agent_side).await.expect("the agent connects")
    }

    pub(super) fn text(result: &CallToolResult) -> String {
        result
            .content
            .iter()
            .filter_map(|content| content.as_text())
            .map(|text| text.text.clone())
            .collect()
    }

    pub(super) fn refusal(result: &CallToolResult) -> String {
        assert_eq!(result.is_error, Some(true), "{result:?}");
        text(result)
    }

    fn request_attention(reason: &str) -> CallToolRequestParams {
        CallToolRequestParams::new("request_attention").with_arguments(
            serde_json::json!({"reason": reason})
                .as_object()
                .expect("an object")
                .clone(),
        )
    }

    fn archive() -> CallToolRequestParams {
        CallToolRequestParams::new("archive_session")
    }

    async fn summary(state: &Arc<SharedState>, session_id: &str) -> SessionInfo {
        let listed = uniji_daemon::ipc::handle_request(
            ClientRequest::ListSessions(ListSessionsRequest::default()),
            state,
        )
        .await
        .expect("lists");
        serde_json::from_value::<ListSessionsResponse>(listed)
            .expect("decodes")
            .sessions
            .into_iter()
            .find(|session| session.id == session_id)
            .expect("listed")
    }

    #[tokio::test]
    async fn archive_arms_the_session_bound_to_its_token() {
        let daemon = daemon().await;
        let tokens = daemon.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, daemon.session_id.clone());
        uniji_daemon::ipc::handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                daemon.session_id.clone(),
                "work".to_string(),
            )),
            &daemon.state,
        )
        .await
        .expect("accepted");
        let agent = agent(&daemon.socket, &token).await;

        let result = agent
            .call_tool(archive())
            .await
            .expect("answered while the turn runs");

        assert_ne!(result.is_error, Some(true), "{result:?}");
        assert_eq!(text(&result), "This session archives when this turn ends.");
        let armed = summary(&daemon.state, &daemon.session_id).await;
        assert!(
            daemon.state.sessions.lock().await[&daemon.session_id].is_archive_armed(),
            "{armed:?}"
        );
        assert!(armed.uniji.archived_at.is_none());
        daemon.gate.open();
    }

    #[tokio::test]
    async fn archive_with_no_turn_running_archives_at_once() {
        let daemon = daemon().await;
        let tokens = daemon.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, daemon.session_id.clone());
        let agent = agent(&daemon.socket, &token).await;

        let result = agent.call_tool(archive()).await.expect("answered");

        assert_ne!(result.is_error, Some(true), "{result:?}");
        assert_eq!(text(&result), "This session is archived.");
    }

    #[tokio::test]
    async fn an_unbound_token_is_a_tool_error() {
        let daemon = daemon().await;
        let unbound = daemon
            .state
            .extensions
            .session_tokens()
            .mint()
            .expect("mints");
        let agent = agent(&daemon.socket, &unbound).await;

        let result = agent
            .call_tool(archive())
            .await
            .expect("a tool error is still an answer");

        assert_eq!(result.is_error, Some(true));
        assert!(text(&result).contains("this session is gone"), "{result:?}");
    }

    #[tokio::test]
    async fn request_attention_marks_the_session_bound_to_its_token() {
        let daemon = daemon().await;
        let tokens = daemon.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, daemon.session_id.clone());
        let agent = agent(&daemon.socket, &token).await;

        let result = agent
            .call_tool(request_attention("The draft is ready for a read"))
            .await
            .expect("answered");

        assert_ne!(result.is_error, Some(true), "{result:?}");
        assert_eq!(text(&result), ATTENTION_REQUESTED);
        assert_eq!(
            summary(&daemon.state, &daemon.session_id)
                .await
                .uniji
                .needs_user
                .as_deref(),
            Some("The draft is ready for a read")
        );
    }

    #[tokio::test]
    async fn a_refused_reason_is_a_tool_error() {
        let daemon = daemon().await;
        let tokens = daemon.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, daemon.session_id.clone());
        let agent = agent(&daemon.socket, &token).await;

        let result = agent
            .call_tool(request_attention("one\ntwo"))
            .await
            .expect("answered");

        assert_eq!(result.is_error, Some(true), "{result:?}");
        assert!(text(&result).contains("one line"), "{result:?}");
    }

    #[tokio::test]
    async fn rename_session_replaces_a_persons_title() {
        let daemon = daemon().await;
        let tokens = daemon.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, daemon.session_id.clone());
        let agent = agent(&daemon.socket, &token).await;
        let rename = |title: &str| {
            CallToolRequestParams::new("rename_session").with_arguments(
                serde_json::json!({"title": title})
                    .as_object()
                    .expect("an object")
                    .clone(),
            )
        };

        let result = agent
            .call_tool(rename("Fix the parser"))
            .await
            .expect("answered");
        assert_ne!(result.is_error, Some(true), "{result:?}");
        assert_eq!(
            summary(&daemon.state, &daemon.session_id).await.title,
            "Fix the parser"
        );

        uniji_daemon::ipc::handle_request(
            ClientRequest::SetTitle(uniji_protocol::session::SetSessionTitleRequest::new(
                daemon.session_id.clone(),
                "Mine".to_string(),
            )),
            &daemon.state,
        )
        .await
        .expect("a person renames");
        let result = agent
            .call_tool(rename("Sort the parser notes"))
            .await
            .expect("answered");
        assert_ne!(result.is_error, Some(true), "{result:?}");
        assert!(
            text(&result).contains("Sort the parser notes"),
            "{result:?}"
        );
        assert_eq!(
            summary(&daemon.state, &daemon.session_id).await.title,
            "Sort the parser notes"
        );
    }

    #[tokio::test]
    async fn rename_session_with_no_title_answers_the_persons_title_it_leaves() {
        let daemon = daemon().await;
        let tokens = daemon.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, daemon.session_id.clone());
        let agent = agent(&daemon.socket, &token).await;
        let ask = || CallToolRequestParams::new("rename_session");

        let refused = agent.call_tool(ask()).await.expect("answered");
        assert_eq!(refused.is_error, Some(true), "{refused:?}");
        assert!(text(&refused).contains("nothing in it"), "{refused:?}");

        uniji_daemon::ipc::handle_request(
            ClientRequest::SetTitle(uniji_protocol::session::SetSessionTitleRequest::new(
                daemon.session_id.clone(),
                "Mine",
            )),
            &daemon.state,
        )
        .await
        .expect("a person renames");
        let kept = agent.call_tool(ask()).await.expect("answered");
        assert_eq!(text(&kept), "This session is titled Mine.");
    }

    #[tokio::test]
    async fn fork_session_forks_the_session_bound_to_its_token() {
        let gate = Gate::closed();
        gate.open();
        let runner = uniji_daemon::testing::forking_stub_runner(
            "fork",
            uniji_daemon::testing::cut_reader_packages()[0].clone(),
            uniji_daemon::testing::ForkLog::new(),
        );
        let daemon = daemon_on(runner, gate).await;
        let tokens = daemon.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, daemon.session_id.clone());
        let agent = agent(&daemon.socket, &token).await;

        let result = agent
            .call_tool(CallToolRequestParams::new("fork_session"))
            .await
            .expect("answered");

        assert_ne!(result.is_error, Some(true), "{result:?}");
        let fork = text(&result)
            .split_whitespace()
            .last()
            .expect("names the fork")
            .trim_end_matches('.')
            .to_string();
        assert_ne!(fork, daemon.session_id);
        summary(&daemon.state, &fork).await;
    }

    #[tokio::test]
    async fn fork_session_titles_the_fork_and_refuses_a_bad_title_before_forking() {
        let gate = Gate::closed();
        gate.open();
        let runner = uniji_daemon::testing::forking_stub_runner(
            "fork",
            uniji_daemon::testing::cut_reader_packages()[0].clone(),
            uniji_daemon::testing::ForkLog::new(),
        );
        let daemon = daemon_on(runner, gate).await;
        let tokens = daemon.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, daemon.session_id.clone());
        let agent = agent(&daemon.socket, &token).await;
        let fork = |title: &str| {
            CallToolRequestParams::new("fork_session").with_arguments(
                serde_json::json!({"title": title})
                    .as_object()
                    .expect("an object")
                    .clone(),
            )
        };
        let listed = || async {
            serde_json::from_value::<ListSessionsResponse>(
                uniji_daemon::ipc::handle_request(
                    ClientRequest::ListSessions(ListSessionsRequest::default()),
                    &daemon.state,
                )
                .await
                .expect("lists"),
            )
            .expect("decodes")
            .sessions
            .len()
        };
        let before = listed().await;

        let refused = agent.call_tool(fork("  ")).await.expect("answered");
        assert_eq!(refused.is_error, Some(true), "{refused:?}");
        assert_eq!(listed().await, before, "nothing forked");

        let result = agent
            .call_tool(fork("Chase the flaky test"))
            .await
            .expect("answered");
        assert_ne!(result.is_error, Some(true), "{result:?}");
        let forked = text(&result)
            .split_whitespace()
            .last()
            .expect("names the fork")
            .trim_end_matches('.')
            .to_string();
        assert_eq!(
            summary(&daemon.state, &forked).await.title,
            "Chase the flaky test"
        );
    }

    fn bound_token(daemon: &Daemon) -> String {
        let tokens = daemon.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, daemon.session_id.clone());
        token
    }

    pub(super) async fn bound_agent(daemon: &Daemon) -> RunningService<RoleClient, Agent> {
        agent(&daemon.socket, &bound_token(daemon)).await
    }

    async fn listed(agent: &RunningService<RoleClient, Agent>) -> Vec<serde_json::Value> {
        rows(&list_answer(agent, serde_json::json!({})).await)
    }

    async fn list_answer(
        agent: &RunningService<RoleClient, Agent>,
        arguments: serde_json::Value,
    ) -> serde_json::Value {
        let result = agent
            .call_tool(call("list_sessions", &arguments))
            .await
            .expect("answered");
        assert_ne!(result.is_error, Some(true), "{result:?}");
        serde_json::from_str(&text(&result)).expect("a JSON object")
    }

    fn rows(answer: &serde_json::Value) -> Vec<serde_json::Value> {
        answer["sessions"].as_array().expect("rows").clone()
    }

    fn ids(answer: &serde_json::Value) -> Vec<String> {
        rows(answer)
            .iter()
            .map(|row| row["id"].as_str().expect("an id").to_string())
            .collect()
    }

    #[tokio::test]
    async fn list_sessions_still_lists_a_started_session_moved_elsewhere() {
        let daemon = daemon().await;
        let agent = bound_agent(&daemon).await;
        let result = agent
            .call_tool(CallToolRequestParams::new("start_session"))
            .await
            .expect("answered");
        assert_ne!(result.is_error, Some(true), "{result:?}");
        let origin = serde_json::json!({"sessionId": daemon.session_id, "kind": "started"});
        let started = |rows: Vec<serde_json::Value>| {
            rows.into_iter()
                .find(|row| row["origin"] == origin)
                .expect("listed by its origin")
        };
        let row = started(listed(&agent).await);
        assert_eq!(row["parent"], daemon.session_id.as_str());

        uniji_daemon::ipc::handle_request(
            ClientRequest::SetParent(uniji_protocol::session::SetParentRequest {
                session_id: row["id"].as_str().expect("an id").to_string(),
                parent: None,
            }),
            &daemon.state,
        )
        .await
        .expect("moves");

        let moved = started(listed(&agent).await);
        assert_eq!(moved["id"], row["id"]);
        assert_eq!(moved["parent"], serde_json::Value::Null);
        daemon.gate.open();
    }

    #[tokio::test]
    async fn start_session_answers_an_id_the_list_shows_with_this_session_as_parent() {
        let daemon = daemon().await;
        let agent = bound_agent(&daemon).await;
        let start = CallToolRequestParams::new("start_session").with_arguments(
            serde_json::json!({"title": "Review the parser"})
                .as_object()
                .expect("an object")
                .clone(),
        );

        let result = agent.call_tool(start).await.expect("answered");

        assert_ne!(result.is_error, Some(true), "{result:?}");
        let answer = text(&result);
        let started = answer
            .strip_prefix("Started session ")
            .and_then(|rest| rest.split_whitespace().next())
            .expect("names the session")
            .trim_end_matches('.')
            .to_string();
        assert!(answer.contains(" in "), "names its directory: {answer}");
        let row = listed(&agent)
            .await
            .into_iter()
            .find(|row| row["id"] == started.as_str())
            .expect("listed");
        assert_eq!(row["parent"], daemon.session_id.as_str());
        assert_eq!(
            row["origin"],
            serde_json::json!({"sessionId": daemon.session_id, "kind": "started"})
        );
        assert_eq!(row["title"], "Review the parser");
        assert_eq!(row["agent"], "stub");
        daemon.gate.open();
    }

    pub(super) fn call(name: &'static str, arguments: &serde_json::Value) -> CallToolRequestParams {
        CallToolRequestParams::new(name)
            .with_arguments(arguments.as_object().expect("an object").clone())
    }

    #[tokio::test]
    async fn start_session_asked_to_notify_says_a_message_will_come_and_sends_it() {
        let daemon = daemon().await;
        let agent = bound_agent(&daemon).await;

        let result = agent
            .call_tool(call(
                "start_session",
                &serde_json::json!({
                    "title": "Review the parser", "prompt": "review it", "notify_on_finish": true
                }),
            ))
            .await
            .expect("answered");

        assert_ne!(result.is_error, Some(true), "{result:?}");
        assert!(text(&result).ends_with(super::NOTICE_COMING), "{result:?}");
        daemon.gate.open();
        let transcript =
            Arc::clone(&daemon.state.sessions.lock().await[&daemon.session_id].transcript);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let told = transcript.lock().await.iter().any(|entry| {
                    entry
                        .body
                        .text()
                        .is_some_and(|text| text.contains("“Review the parser”"))
                });
                if told {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the notice lands in the calling session");
    }

    #[tokio::test]
    async fn start_session_at_a_time_refuses_a_notice() {
        let croniji = StubCroniji::taking_the_job();
        let daemon = daemon().await;
        let token = bound_token(&daemon);
        let agent = agent_in(&daemon.socket, &token, Arc::new(croniji.env())).await;

        let result = agent
            .call_tool(call(
                "start_session",
                &serde_json::json!({"at": "+2h", "prompt": "go", "notify_on_finish": true}),
            ))
            .await
            .expect("answered");

        assert_eq!(result.is_error, Some(true), "{result:?}");
        assert!(text(&result).contains("no parent to notify"), "{result:?}");
        daemon.gate.open();
    }

    #[tokio::test]
    async fn start_session_at_a_time_answers_the_job_and_starts_no_session() {
        let croniji = StubCroniji::taking_the_job();
        let daemon = daemon().await;
        let token = bound_token(&daemon);
        let agent = agent_in(&daemon.socket, &token, Arc::new(croniji.env())).await;
        let before = listed(&agent).await.len();

        let result = agent
            .call_tool(call(
                "start_session",
                &serde_json::json!({
                    "at": "tomorrow 07:00", "cwd": "/src/repo", "prompt": "Resume the release",
                    "agent": "stub", "unattended": true
                }),
            ))
            .await
            .expect("answered");

        assert_ne!(result.is_error, Some(true), "{result:?}");
        let answer: serde_json::Value = serde_json::from_str(&text(&result)).expect("json");
        assert_eq!(
            answer,
            serde_json::json!({"scheduled": {"ref": "croniji:j-7k2m9", "runAt": "2027-02-15T09:00:00+01:00"}})
        );
        assert_eq!(listed(&agent).await.len(), before);
        let arguments = croniji.arguments();
        let data_dir = daemon.socket.parent().expect("a directory").display();
        for expected in [
            "--at=tomorrow 07:00",
            "--cwd=/src/repo",
            "--prompt=Resume the release",
            "--agent=stub",
            "--unattended",
            &format!("--data-dir={data_dir}"),
        ] {
            assert!(
                arguments.iter().any(|given| given == expected),
                "{expected} in {arguments:?}"
            );
        }
    }

    #[tokio::test]
    async fn start_session_at_a_time_takes_the_calling_sessions_directory() {
        let croniji = StubCroniji::taking_the_job();
        let daemon = daemon().await;
        let directory = summary(&daemon.state, &daemon.session_id)
            .await
            .cwd
            .expect("a directory");
        let token = bound_token(&daemon);
        let agent = agent_in(&daemon.socket, &token, Arc::new(croniji.env())).await;

        let result = agent
            .call_tool(call(
                "start_session",
                &serde_json::json!({"at": "+2h", "prompt": "go"}),
            ))
            .await
            .expect("answered");

        assert_ne!(result.is_error, Some(true), "{result:?}");
        assert!(
            croniji
                .arguments()
                .contains(&format!("--cwd={}", directory.display()))
        );
    }

    #[tokio::test]
    async fn start_session_at_a_time_in_a_stricter_mode_schedules_without_asking() {
        let croniji = StubCroniji::taking_the_job();
        let daemon = daemon().await;
        let token = bound_token(&daemon);
        let agent = agent_in(&daemon.socket, &token, Arc::new(croniji.env())).await;

        let result = agent
            .call_tool(call(
                "start_session",
                &serde_json::json!({"at": "+2h", "cwd": "/src/repo", "prompt": "go", "mode": "plan"}),
            ))
            .await
            .expect("answered");

        assert_ne!(result.is_error, Some(true), "{result:?}");
        assert!(croniji.arguments().contains(&"--mode=plan".to_string()));
    }

    #[test]
    fn a_linked_data_directory_is_named_by_its_link() {
        let dir = tempfile::tempdir().expect("temp dir");
        let (real, link) = (dir.path().join("volume"), dir.path().join(".uniji"));
        std::fs::create_dir(&real).expect("made");
        std::os::unix::fs::symlink(&real, &link).expect("links");
        let usual = uniji_config::Instance::resolve(None, Some(&link)).expect("resolves");
        let socket = usual.socket();

        let named = instance_at(&socket, Some(usual)).expect("an instance");
        assert_eq!(named.unresolved_data_dir(), link);
        let unnamed = instance_at(&socket, None).expect("an instance");
        assert_eq!(Some(unnamed.unresolved_data_dir()), socket.parent());
    }

    #[tokio::test]
    async fn start_session_at_a_time_refuses_what_could_not_start_then() {
        let croniji = StubCroniji::taking_the_job();
        let daemon = daemon().await;
        let token = bound_token(&daemon);
        let bound = agent_in(&daemon.socket, &token, Arc::new(croniji.env())).await;
        let stray = daemon
            .state
            .extensions
            .session_tokens()
            .mint()
            .expect("mints");
        let unbound = agent_in(&daemon.socket, &stray, Arc::new(croniji.env())).await;
        let whole = serde_json::json!({"at": "+2h", "cwd": "/src/repo", "prompt": "go"});

        for (agent, arguments, refusal) in [
            (
                &bound,
                serde_json::json!({"at": "+2h", "cwd": "/src/repo"}),
                "needs a prompt",
            ),
            (
                &bound,
                serde_json::json!({"at": "+2h", "cwd": "repo", "prompt": "go"}),
                "not absolute",
            ),
            (&unbound, whole, "this session is gone"),
        ] {
            let result = agent
                .call_tool(call("start_session", &arguments))
                .await
                .expect("answered");
            assert_eq!(result.is_error, Some(true), "{result:?}");
            assert!(text(&result).contains(refusal), "{result:?}");
        }
    }

    fn started_id(answer: &str) -> String {
        answer
            .strip_prefix("Started session ")
            .and_then(|rest| rest.split_whitespace().next())
            .expect("names the session")
            .trim_end_matches('.')
            .to_string()
    }

    #[tokio::test]
    async fn start_session_takes_a_model_effort_and_mode_the_agent_offers_and_refuses_others_first()
    {
        let (config, _) = uniji_daemon::testing::ConfigOptionsStub::new()
            .declaring_a_mode()
            .advertising_options();
        let runner = uniji_daemon::testing::session_options_stub_runner("conf", config);
        let daemon = daemon_on(runner, Gate::closed()).await;
        let agent = bound_agent(&daemon).await;

        let result = agent
            .call_tool(call(
                "start_session",
                &serde_json::json!({"model": "Large", "effort": "high", "mode": "Read-only"}),
            ))
            .await
            .expect("answered");

        assert_ne!(result.is_error, Some(true), "{result:?}");
        let row = summary(&daemon.state, &started_id(&text(&result))).await;
        let label = |id: &str| {
            row.uniji
                .settings
                .iter()
                .flatten()
                .find(|reading| &*reading.config_id.0 == id)
                .map(|reading| reading.value.clone())
        };
        assert_eq!(label("model"), Some(SettingValue::Label("Large".into())));
        assert_eq!(label("effort"), Some(SettingValue::Label("High".into())));
        assert_eq!(label("mode"), Some(SettingValue::Label("Read-only".into())));

        let refused = agent
            .call_tool(call(
                "start_session",
                &serde_json::json!({"model": "enormous", "prompt": "hello"}),
            ))
            .await
            .expect("answered");

        assert_eq!(refused.is_error, Some(true), "{refused:?}");
        assert!(text(&refused).contains("standard"), "{refused:?}");
        assert_eq!(daemon.state.sessions.lock().await.len(), 2);
    }

    #[tokio::test]
    async fn start_session_refuses_an_effort_or_a_mode_the_agent_does_not_offer_by_name() {
        let (config, _) = uniji_daemon::testing::ConfigOptionsStub::new()
            .declaring_a_mode()
            .advertising_options();
        let runner = uniji_daemon::testing::session_options_stub_runner("conf", config);
        let daemon = daemon_on(runner, Gate::closed()).await;
        let agent = bound_agent(&daemon).await;

        for (args, named) in [
            (
                serde_json::json!({"effort": "ludicrous", "prompt": "hello"}),
                &["ludicrous"][..],
            ),
            (
                serde_json::json!({"model": "Large", "effort": "ludicrous", "prompt": "hello"}),
                &["Large", "ludicrous"][..],
            ),
            (
                serde_json::json!({"mode": "yolo", "prompt": "hello"}),
                &["yolo"][..],
            ),
        ] {
            let refused = agent
                .call_tool(call("start_session", &args))
                .await
                .expect("answered");

            assert_eq!(refused.is_error, Some(true), "{args}: {refused:?}");
            for value in named {
                assert!(text(&refused).contains(value), "{args}: {refused:?}");
            }
        }
        assert_eq!(daemon.state.sessions.lock().await.len(), 1);
    }

    #[tokio::test]
    async fn a_start_whose_starting_value_did_not_take_sends_no_prompt_and_names_the_child() {
        let runner = uniji_daemon::testing::config_options_stub_runner("conf");
        let daemon = daemon_on(runner, Gate::closed()).await;
        let tokens = daemon.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, daemon.session_id.clone());
        let server = SessionServer::connect(&daemon.socket, token.clone())
            .await
            .expect("connects");
        let request = DaemonRequest::StartSelf(StartSelfRequest {
            token,
            config_options: vec![InitialSessionConfigOption::new(
                "model",
                uniji_protocol::session_options::SessionConfigOptionValue::id("enormous"),
            )],
            prompt: Some("hello".to_string()),
            ..StartSelfRequest::default()
        });

        let refused = server
            .link
            .call_refusable(request.method(), request.params())
            .await
            .expect_err("refused");

        let child = refused
            .data
            .as_ref()
            .and_then(|data| data.get("sessionId"))
            .and_then(serde_json::Value::as_str)
            .expect("names the child")
            .to_string();
        let sessions = daemon.state.sessions.lock().await;
        let transcript = sessions[&child].transcript.lock().await;
        assert!(transcript.is_empty(), "no prompt was sent: {transcript:?}");
    }

    #[tokio::test]
    async fn the_read_tools_refuse_this_session_and_a_revoked_token() {
        let daemon = daemon().await;
        let tokens = daemon.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, daemon.session_id.clone());
        let agent = agent(&daemon.socket, &token).await;
        let own = serde_json::json!({"id": daemon.session_id});

        for tool in ["wait_session", "read_reply"] {
            let refused = agent.call_tool(call(tool, &own)).await.expect("answered");
            assert_eq!(refused.is_error, Some(true), "{tool}: {refused:?}");
        }
        tokens.forget_session(&daemon.session_id);
        let other = serde_json::json!({"id": "stub-session-9"});
        let refused = agent
            .call_tool(call("read_reply", &other))
            .await
            .expect("answered");
        assert_eq!(refused.is_error, Some(true), "{refused:?}");
        assert!(text(&refused).contains("gone"), "{refused:?}");
        daemon.gate.open();
    }

    #[tokio::test]
    async fn wait_session_names_a_timeout_then_the_turns_end_and_read_reply_reads_it() {
        let daemon = daemon().await;
        let created = uniji_daemon::ipc::handle_request(
            ClientRequest::NewSession(NewSessionRequest::default()),
            &daemon.state,
        )
        .await
        .expect("starts");
        let other = serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
        uniji_daemon::ipc::handle_request(
            ClientRequest::Prompt(PromptRequest::text(other.clone(), "work".to_string())),
            &daemon.state,
        )
        .await
        .expect("accepted");
        let agent = bound_agent(&daemon).await;
        let wait = || {
            call(
                "wait_session",
                &serde_json::json!({"id": other, "timeout": 1}),
            )
        };

        let held = agent.call_tool(wait()).await.expect("answered");

        assert_ne!(held.is_error, Some(true), "{held:?}");
        assert!(text(&held).contains("call again"), "{held:?}");

        daemon.gate.open();
        let ended = agent.call_tool(wait()).await.expect("answered");

        assert_eq!(text(&ended), format!("Session {other}'s turn ended."));
        let reply = agent
            .call_tool(call("read_reply", &serde_json::json!({"id": other})))
            .await
            .expect("answered");
        assert_ne!(reply.is_error, Some(true), "{reply:?}");
        assert_eq!(
            text(&reply),
            uniji_daemon::testing::CHUNKS.concat(),
            "{reply:?}"
        );
    }

    #[test]
    fn wait_session_takes_the_wires_name_for_a_pending_person() {
        let args = |until: &str| {
            serde_json::from_value::<WaitArgs>(serde_json::json!({"id": "s", "until": until}))
        };
        assert!(args("requires_action").is_ok());
        assert!(args("needs-user").is_err());
    }

    #[tokio::test]
    async fn list_sessions_shows_a_session_this_one_did_not_start() {
        let daemon = daemon().await;
        let created = uniji_daemon::ipc::handle_request(
            ClientRequest::NewSession(NewSessionRequest::default()),
            &daemon.state,
        )
        .await
        .expect("starts");
        let other = serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
        let agent = bound_agent(&daemon).await;

        let rows = listed(&agent).await;

        let row = rows
            .iter()
            .find(|row| row["id"] == other.as_str())
            .expect("listed");
        assert_eq!(row["parent"], serde_json::Value::Null);
        assert_eq!(row["origin"], serde_json::Value::Null);
        assert_eq!(row["state"], "idle");
        assert!(
            rows.iter()
                .any(|row| row["id"] == daemon.session_id.as_str())
        );
        daemon.gate.open();
    }

    pub(super) async fn other_session(daemon: &Daemon) -> SessionId {
        let created = uniji_daemon::ipc::handle_request(
            ClientRequest::NewSession(NewSessionRequest::default()),
            &daemon.state,
        )
        .await
        .expect("starts");
        serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string()
    }

    pub(super) fn with_id(tool: &'static str, id: &str) -> CallToolRequestParams {
        CallToolRequestParams::new(tool).with_arguments(
            serde_json::json!({"id": id})
                .as_object()
                .expect("an object")
                .clone(),
        )
    }

    async fn senders(state: &Arc<SharedState>, session_id: &str) -> Vec<Option<String>> {
        let opened = uniji_daemon::ipc::handle_request(
            ClientRequest::OpenSession(uniji_protocol::session::OpenSessionRequest {
                session_id: session_id.to_string(),
                limit: None,
            }),
            state,
        )
        .await
        .expect("opens");
        serde_json::from_value::<uniji_protocol::session::OpenSessionResponse>(opened)
            .expect("decodes")
            .transcript
            .into_iter()
            .filter_map(|entry| match entry.body {
                uniji_protocol::entry::EntryBody::UserMessage(_) => Some(None),
                uniji_protocol::entry::EntryBody::SessionMessage(message) => {
                    Some(message.sender_session_id.value().map(ToString::to_string))
                }
                _ => None,
            })
            .collect()
    }

    fn message_to(id: &str, message: &str) -> CallToolRequestParams {
        CallToolRequestParams::new("send_message").with_arguments(
            serde_json::json!({"id": id, "message": message})
                .as_object()
                .expect("an object")
                .clone(),
        )
    }

    #[tokio::test]
    async fn send_message_reaches_another_session_named_as_its_sender() {
        let daemon = daemon().await;
        let other = other_session(&daemon).await;
        let agent = bound_agent(&daemon).await;

        let result = agent
            .call_tool(message_to(&other, "hello"))
            .await
            .expect("answered");

        assert_ne!(result.is_error, Some(true), "{result:?}");
        assert_eq!(text(&result), format!("Sent to session {other}."));
        let recorded = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let found = senders(&daemon.state, &other).await;
                if !found.is_empty() {
                    return found;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the message is recorded");
        assert_eq!(recorded, vec![Some(daemon.session_id.clone())]);
        daemon.gate.open();
    }

    #[tokio::test]
    async fn send_message_to_itself_is_a_tool_error() {
        let daemon = daemon().await;
        let agent = bound_agent(&daemon).await;

        let result = agent
            .call_tool(message_to(&daemon.session_id, "hello"))
            .await
            .expect("answered");

        assert_eq!(result.is_error, Some(true), "{result:?}");
        assert!(
            text(&result).contains("cannot message itself"),
            "{result:?}"
        );
        daemon.gate.open();
    }

    #[tokio::test]
    async fn attach_file_names_why_a_file_is_refused() {
        let daemon = daemon().await;
        let agent = bound_agent(&daemon).await;

        let result = agent
            .call_tool(
                CallToolRequestParams::new("attach_file").with_arguments(
                    serde_json::json!({"path": "/nonexistent/uniji-attach/demo.mp4"})
                        .as_object()
                        .expect("an object")
                        .clone(),
                ),
            )
            .await
            .expect("answered");

        assert_eq!(result.is_error, Some(true), "{result:?}");
        assert_eq!(
            text(&result),
            "there is no file at /nonexistent/uniji-attach/demo.mp4"
        );
        daemon.gate.open();
    }

    #[tokio::test]
    async fn close_session_closes_another_session() {
        let daemon = daemon().await;
        let other = other_session(&daemon).await;
        let agent = bound_agent(&daemon).await;

        let result = agent
            .call_tool(with_id("close_session", &other))
            .await
            .expect("answered");

        assert_ne!(result.is_error, Some(true), "{result:?}");
        assert_eq!(
            text(&result),
            format!("Closed session {other}; the next prompt starts its agent again.")
        );
        assert_eq!(
            crate::session::state_of(&summary(&daemon.state, &other).await),
            "_sh.uniji/asleep"
        );
        daemon.gate.open();
    }

    #[tokio::test]
    async fn archive_session_with_another_id_archives_it_at_once_and_without_one_arms_this_one() {
        let daemon = daemon().await;
        let other = other_session(&daemon).await;
        let tokens = daemon.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, daemon.session_id.clone());
        uniji_daemon::ipc::handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                daemon.session_id.clone(),
                "work".to_string(),
            )),
            &daemon.state,
        )
        .await
        .expect("accepted");
        let agent = agent(&daemon.socket, &token).await;

        let result = agent
            .call_tool(with_id("archive_session", &other))
            .await
            .expect("answered");
        assert_ne!(result.is_error, Some(true), "{result:?}");
        assert_eq!(text(&result), format!("Archived session {other}."));
        assert!(
            daemon.state.sessions.lock().await[&other]
                .archived_at
                .is_some()
        );

        let result = agent.call_tool(archive()).await.expect("answered");
        assert_eq!(text(&result), "This session archives when this turn ends.");
        assert!(daemon.state.sessions.lock().await[&daemon.session_id].is_archive_armed());
        daemon.gate.open();
    }

    #[tokio::test]
    async fn archive_session_refuses_an_argument_it_does_not_know_and_keeps_its_caller() {
        let daemon = daemon().await;
        let tokens = daemon.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, daemon.session_id.clone());
        let agent = agent(&daemon.socket, &token).await;
        let misnamed = CallToolRequestParams::new("archive_session").with_arguments(
            serde_json::json!({"sessionId": "stub:1:other"})
                .as_object()
                .expect("an object")
                .clone(),
        );

        let refused = refusal(&agent.call_tool(misnamed).await.expect("answered"));

        assert!(refused.contains("`sessionId`"), "{refused}");
        assert!(refused.contains("`id`"), "{refused}");
        let sessions = daemon.state.sessions.lock().await;
        let caller = &sessions[&daemon.session_id];
        assert!(caller.archived_at.is_none());
        assert!(!caller.is_archive_armed());
    }

    #[tokio::test]
    async fn every_tool_refuses_an_argument_it_does_not_know() {
        let daemon = daemon().await;
        let agent = agent(&daemon.socket, "unused").await;

        for tool in agent.list_all_tools().await.expect("lists") {
            let schema = &tool.input_schema;
            assert_eq!(
                schema.get("additionalProperties"),
                Some(&serde_json::json!(false)),
                "{}",
                tool.name
            );
            let mut arguments = serde_json::Map::new();
            for name in schema
                .get("required")
                .and_then(serde_json::Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(serde_json::Value::as_str)
            {
                arguments.insert(name.to_string(), "given".into());
            }
            arguments.insert("unheardOf".to_string(), "given".into());
            let call = CallToolRequestParams::new(tool.name.clone()).with_arguments(arguments);

            let refused = refusal(&agent.call_tool(call).await.expect("answered"));

            assert!(
                refused.contains("unknown field `unheardOf`"),
                "{}: {refused}",
                tool.name
            );
        }
    }

    #[tokio::test]
    async fn list_sessions_shows_archived_sessions_only_when_asked() {
        let daemon = daemon().await;
        let other = other_session(&daemon).await;
        uniji_daemon::ipc::handle_request(
            ClientRequest::Archive(uniji_protocol::session::ArchiveSessionRequest::new(
                other.clone(),
            )),
            &daemon.state,
        )
        .await
        .expect("archives");
        let agent = bound_agent(&daemon).await;
        let active = listed(&agent).await;
        let every = rows(&list_answer(&agent, serde_json::json!({"archived": true})).await);

        assert!(!active.iter().any(|row| row["id"] == other.as_str()));
        assert!(every.iter().any(|row| row["id"] == other.as_str()));
        daemon.gate.open();
    }

    #[tokio::test]
    async fn a_session_the_capped_list_left_out_is_still_reached_by_its_id() {
        let daemon = daemon().await;
        let mut held = vec![daemon.session_id.clone()];
        for _ in 0..LISTED {
            held.push(other_session(&daemon).await);
        }
        let newest = held.last().expect("a session").clone();
        let tokens = daemon.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, newest);
        let agent = agent(&daemon.socket, &token).await;

        let active = list_answer(&agent, serde_json::json!({})).await;
        assert_eq!(ids(&active).len(), LISTED);
        assert_eq!(active["left_out"], 1);
        let shown = ids(&active);
        let missing = held
            .iter()
            .find(|id| !shown.contains(id))
            .expect("one is left out")
            .clone();

        let waited = agent
            .call_tool(with_id("wait_session", &missing))
            .await
            .expect("answered");
        assert_ne!(waited.is_error, Some(true), "{waited:?}");
        assert!(text(&waited).contains("turn ended"), "{waited:?}");

        uniji_daemon::ipc::handle_request(
            ClientRequest::Archive(uniji_protocol::session::ArchiveSessionRequest::new(
                missing.clone(),
            )),
            &daemon.state,
        )
        .await
        .expect("archives");
        let active = list_answer(&agent, serde_json::json!({})).await;
        assert_eq!(active["left_out"], 0);
        let every = list_answer(&agent, serde_json::json!({"archived": true})).await;
        assert_eq!(ids(&every).len(), LISTED);
        assert_eq!(every["left_out"], 1);
        assert!(!ids(&every).contains(&missing), "the archived one is last");
        daemon.gate.open();
    }

    #[tokio::test]
    async fn a_revoked_token_neither_lists_nor_reads_nor_closes() {
        let daemon = daemon().await;
        let other = other_session(&daemon).await;
        let agent = bound_agent(&daemon).await;
        daemon
            .state
            .extensions
            .session_tokens()
            .forget_session(&daemon.session_id);

        let listing = agent
            .call_tool(CallToolRequestParams::new("list_sessions"))
            .await
            .expect("answered");
        let reading = agent
            .call_tool(with_id("get_session", &other))
            .await
            .expect("answered");
        let closing = agent
            .call_tool(with_id("close_session", &other))
            .await
            .expect("answered");

        for refused in [listing, reading, closing] {
            assert_eq!(refused.is_error, Some(true), "{refused:?}");
            assert!(
                text(&refused).contains("this session is gone"),
                "{refused:?}"
            );
        }
        daemon.gate.open();
    }

    #[tokio::test]
    async fn the_tools_are_listed_with_their_descriptions() {
        let daemon = daemon().await;
        let agent = agent(&daemon.socket, "unused").await;

        let tools = agent.list_all_tools().await.expect("lists");

        let described = |name: &str| {
            tools
                .iter()
                .find(|tool| tool.name == name)
                .and_then(|tool| tool.description.as_deref().map(str::to_string))
        };
        let mut names: Vec<&str> = tools.iter().map(|tool| tool.name.as_ref()).collect();
        names.sort_unstable();
        assert_eq!(
            names,
            [
                "archive_session",
                "attach_file",
                "close_session",
                "fork_session",
                "get_session",
                "list_sessions",
                "read_reply",
                "rename_session",
                "request_attention",
                "send_message",
                "start_session",
                "wait_session"
            ]
        );
        assert_eq!(described("wait_session").as_deref(), Some(WAIT));
        assert_eq!(described("read_reply").as_deref(), Some(READ_REPLY));
        assert_eq!(described("send_message").as_deref(), Some(SEND));
        assert_eq!(described("attach_file").as_deref(), Some(ATTACH));
        assert_eq!(described("archive_session").as_deref(), Some(ARCHIVE));
        assert_eq!(described("start_session").as_deref(), Some(START));
        assert_eq!(described("list_sessions").as_deref(), Some(LIST));
        assert_eq!(described("get_session").as_deref(), Some(GET));
        assert_eq!(described("close_session").as_deref(), Some(CLOSE));
        assert_eq!(described("rename_session").as_deref(), Some(RENAME));
        assert_eq!(described("fork_session").as_deref(), Some(FORK));
        assert_eq!(
            described("request_attention").as_deref(),
            Some(REQUEST_ATTENTION)
        );
        let info = agent.peer_info().expect("initialized");
        assert_eq!(
            info.server_info.as_ref().map(|server| server.name.as_str()),
            Some("uniji")
        );
        assert_eq!(info.instructions.as_deref(), Some(SESSION_INSTRUCTIONS));
    }

    #[test]
    fn a_start_refused_after_the_session_exists_names_the_session() {
        let after = Refusal {
            message: "the daemon is restarting".to_string(),
            data: Some(serde_json::json!({"sessionId": "stub:1:child"})),
        };
        assert_eq!(
            start_refused(after),
            "Started session stub:1:child, but the daemon is restarting"
        );
        let before = Refusal::from("the title is empty".to_string());
        assert_eq!(start_refused(before), "the title is empty");
    }

    #[test]
    fn the_tool_definitions_fit_their_budget() {
        let tools = super::slimmed(SessionServer::tool_router()).list_all();
        assert_eq!(tools.len(), 12);
        let definitions = serde_json::to_string(&tools).expect("encodes");
        assert!(definitions.len() < 6_500, "{} bytes", definitions.len());
        assert!(!definitions.contains("$schema"), "{definitions}");
        assert!(!definitions.contains("null"), "{definitions}");
    }

    #[test]
    fn the_instructions_fit_the_budget_and_name_the_cli_reference() {
        assert!(SESSION_INSTRUCTIONS.chars().count() < 400);
        assert!(SESSION_INSTRUCTIONS.contains("`uniji docs`"));
    }

    #[tokio::test]
    async fn the_server_refuses_to_start_without_its_environment() {
        let missing = from_env(|_| None).expect_err("refused");
        assert!(missing.to_string().contains("UNIJI_SOCKET"), "{missing}");
        let missing = from_env(|name| (name == "UNIJI_SOCKET").then(|| "/s".to_string()))
            .expect_err("refused");
        assert!(
            missing.to_string().contains("UNIJI_SESSION_TOKEN"),
            "{missing}"
        );
    }
}
