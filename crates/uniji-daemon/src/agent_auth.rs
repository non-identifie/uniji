//! Whether an agent is signed in, and signing it in and out. The protocol specification's
//! *Accounts* page states the rules, § An agent's sign-in.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use agent_client_protocol::v1::schema::{
    self as v1, AuthStatusRequest, AuthenticateRequest, CreateElicitationRequest,
    CreateElicitationResponse, ElicitationMode, ElicitationScope, LogoutRequest, RequestId,
};
use agent_client_protocol::v1::{ConnectionTo, Responder};
use agent_client_protocol::{Agent, Error, RequestCancellation, RequestCancellationHandle};
use serde_json::Value;
use tokio::sync::oneshot;
use uniji_protocol::RpcError;
use uniji_protocol::auth::{
    AgentAuthChangedNotification, AgentAuthMethod, AgentAuthStatusRequest, AgentAuthStatusResponse,
    AgentLoginRequest, AgentLoginResponse, AgentLogoutRequest, AgentLogoutResponse, AuthMethodKind,
};
use uniji_protocol::elicitation::ElicitationId;
use uniji_protocol::entry::{lift_v1, v2};
use uniji_protocol::event::Event;
use uniji_protocol::method;
use uniji_protocol::prompt::SessionNoticeNotification;
use uniji_protocol::sequence::Seq;
use uniji_protocol::session::SessionId;
use uniji_server::elicitation::Unraisable;
use uniji_server::serve::{OpenPage, RequestAsks};

use crate::adapter::{adapter_sender, declared, running_sender};
use crate::elicitation::Eliciting;
use crate::state::{DaemonCommand, SharedState};

const STATUS_WITHIN: Duration = Duration::from_secs(10);

/// What a client asks of one agent's sign-in, served by the agent's connection.
#[allow(clippy::exhaustive_enums)]
#[derive(Debug)]
pub enum AuthCommand {
    /// ACP `auth/status`, with what the agent's `initialize` offered.
    Status {
        /// Answered with the reading, `unknown` from an agent that gives none.
        reply: oneshot::Sender<AgentAuthStatusResponse>,
    },
    /// ACP `authenticate`, cancelled when `reply` is dropped.
    Login {
        /// One of the agent's `authMethods`.
        method_id: String,
        /// Asks the client that called.
        asks: RequestAsks,
        /// Answered once the agent has signed in or refused.
        reply: oneshot::Sender<Result<(), RpcError>>,
    },
    /// ACP `logout`, sent only to an agent that advertises it.
    Logout {
        /// Answered once the agent has signed out or refused.
        reply: oneshot::Sender<Result<(), RpcError>>,
    },
}

pub(crate) async fn status(
    state: &Arc<SharedState>,
    AgentAuthStatusRequest { agent }: AgentAuthStatusRequest,
) -> Result<AgentAuthStatusResponse, RpcError> {
    declared(state, &agent).map_err(|error| error.named_refusal())?;
    let seq = state.auth_seq();
    if let Some(sender) = running_sender(state, &agent).await {
        let (reply, answered) = oneshot::channel();
        let _ = sender.send(DaemonCommand::Auth(AuthCommand::Status { reply }));
        if let Ok(status) = answered.await {
            return Ok(status);
        }
    }
    Ok(AgentAuthStatusResponse {
        state: v2::AuthState::Unknown,
        accounts: None,
        methods: Vec::new(),
        sign_out: false,
        seq,
    })
}

pub(crate) async fn log_in(
    state: &Arc<SharedState>,
    AgentLoginRequest { agent, method_id }: AgentLoginRequest,
    asks: RequestAsks,
) -> Result<AgentLoginResponse, RpcError> {
    let login = |reply| AuthCommand::Login {
        method_id,
        asks,
        reply,
    };
    asked(state, &agent, login).await?;
    Ok(AgentLoginResponse::default())
}

pub(crate) async fn log_out(
    state: &Arc<SharedState>,
    AgentLogoutRequest { agent }: AgentLogoutRequest,
) -> Result<AgentLogoutResponse, RpcError> {
    asked(state, &agent, |reply| AuthCommand::Logout { reply }).await?;
    Ok(AgentLogoutResponse::default())
}

async fn asked(
    state: &Arc<SharedState>,
    agent: &str,
    command: impl FnOnce(oneshot::Sender<Result<(), RpcError>>) -> AuthCommand,
) -> Result<(), RpcError> {
    let sender = adapter_sender(state, Some(agent))
        .await
        .map_err(|error| error.named_refusal())?;
    let (reply, answered) = oneshot::channel();
    let _ = sender.send(DaemonCommand::Auth(command(reply)));
    answered
        .await
        .unwrap_or_else(|_| Err(RpcError::unreachable(format!("`{agent}` stopped"))))
}

pub(crate) async fn updated(
    Eliciting { state, adapter, .. }: &Eliciting,
    generation: u64,
    update: &v1::AuthStatusUpdateNotification,
) {
    state.publish(Event::AuthChanged(changed(adapter, update)));
    if update.state == v1::AuthState::Unauthenticated {
        notify_signed_out(state, adapter, generation).await;
    }
}

/// ACP's `auth/status_update` names no session, so every session this
/// connection serves hears it.
async fn notify_signed_out(state: &Arc<SharedState>, adapter: &str, generation: u64) {
    let bound: Vec<SessionId> = state
        .sessions
        .lock()
        .await
        .iter()
        .filter(|(_, entry)| {
            entry.adapter == adapter && entry.generation == generation && entry.prompt_tx.is_some()
        })
        .map(|(id, _)| id.clone())
        .collect();
    for session_id in bound {
        state.publish(Event::SessionNotice(SessionNoticeNotification {
            session_id,
            notice: signed_out_notice(adapter),
        }));
    }
}

fn signed_out_notice(adapter: &str) -> v2::Notice {
    v2::Notice::new(v2::NoticeSeverity::Error, "Signed out").description(format!(
        "{adapter} needs a new login before its next prompt."
    ))
}

fn changed(
    agent: &str,
    reading: &v1::AuthStatusUpdateNotification,
) -> AgentAuthChangedNotification {
    AgentAuthChangedNotification {
        agent: agent.to_string(),
        state: lifted_state(&reading.state),
        accounts: lifted_accounts(&reading.accounts),
    }
}

fn lifted_state(state: &v1::AuthState) -> v2::AuthState {
    lift_v1(state).unwrap_or(v2::AuthState::Unknown)
}

/// ACP v1 reads an empty list as none reported, where v2 reads it as known to be none.
fn lifted_accounts(accounts: &[v1::AuthAccount]) -> Option<Vec<v2::AuthAccount>> {
    (!accounts.is_empty()).then(|| {
        accounts
            .iter()
            .filter_map(|account| lift_v1(account).ok())
            .collect()
    })
}

/// `initialize`'s `authMethods`, read from its raw answer: the SDK reads a `type` it does not
/// know as `agent`.
fn methods_of(initialized: &v1::InitializeResponse, raw: &Value) -> Vec<AgentAuthMethod> {
    let named = raw["authMethods"].as_array();
    let type_of = |id: &str| {
        let mut named = named.into_iter().flatten();
        named
            .find(|method| method["id"] == id)
            .and_then(|method| method["type"].as_str())
    };
    let methods = initialized.auth_methods.iter().map(|method| {
        let method_id = method.id().0.to_string();
        AgentAuthMethod {
            kind: match type_of(&method_id) {
                None | Some("agent") => AuthMethodKind::Agent,
                Some("terminal") => AuthMethodKind::Terminal,
                Some(other) => AuthMethodKind::Other(other.to_string()),
            },
            name: method.name().to_string(),
            description: method.description().map(ToString::to_string),
            method_id,
        }
    });
    methods.collect()
}

/// What an agent's `initialize` offered for its sign-in, and the logins it is serving.
#[derive(Clone)]
pub(crate) struct AuthOffer {
    methods: Arc<[AgentAuthMethod]>,
    status: bool,
    logout: bool,
    logins: Logins,
}

impl AuthOffer {
    pub(crate) fn of(initialized: &v1::InitializeResponse, raw: &Value, logins: Logins) -> Self {
        let auth = &initialized.agent_capabilities.auth;
        Self {
            methods: methods_of(initialized, raw).into(),
            status: auth.status.is_some(),
            logout: auth.logout.is_some(),
            logins,
        }
    }

    /// Spawned, since each waits on the agent and a login on a person.
    pub(crate) fn serve(
        self,
        command: AuthCommand,
        cx: ConnectionTo<Agent>,
        state: Arc<SharedState>,
    ) {
        tokio::spawn(async move {
            match command {
                AuthCommand::Status { mut reply } => {
                    let status = tokio::select! {
                        status = self.status(&cx, &state) => status,
                        () = reply.closed() => return,
                    };
                    let _ = reply.send(status);
                }
                AuthCommand::Login {
                    method_id,
                    asks,
                    mut reply,
                } => {
                    let signed_in = tokio::select! {
                        signed_in = self.log_in(&cx, &method_id, asks) => signed_in,
                        () = reply.closed() => return,
                    };
                    let _ = reply.send(signed_in);
                }
                AuthCommand::Logout { mut reply } => {
                    let signed_out = tokio::select! {
                        signed_out = self.log_out(&cx) => signed_out,
                        () = reply.closed() => return,
                    };
                    let _ = reply.send(signed_out);
                }
            }
        });
    }

    async fn status(
        &self,
        cx: &ConnectionTo<Agent>,
        state: &Arc<SharedState>,
    ) -> AgentAuthStatusResponse {
        // Taken before asking, so an `unknown` no agent said replaces no reading pushed meanwhile.
        let before = state.auth_seq();
        let reading = if self.status {
            read(cx, state).await
        } else {
            None
        };
        let (reading, seq) = reading.unwrap_or_else(|| {
            let unknown = v1::AuthStatusResponse::new(v1::AuthState::Unknown);
            (unknown, before)
        });
        AgentAuthStatusResponse {
            state: lifted_state(&reading.state),
            accounts: lifted_accounts(&reading.accounts),
            methods: self.methods.to_vec(),
            sign_out: self.logout,
            seq,
        }
    }

    async fn log_in(
        &self,
        cx: &ConnectionTo<Agent>,
        method_id: &str,
        asks: RequestAsks,
    ) -> Result<(), RpcError> {
        let method = self.methods.iter().find(|held| held.method_id == method_id);
        match method.map(|method| &method.kind) {
            Some(AuthMethodKind::Agent) => {}
            Some(_) => {
                return Err(RpcError::invalid_params(format!(
                    "sign-in method `{method_id}` is not one the daemon can run"
                )));
            }
            None => {
                return Err(RpcError::invalid_params(format!(
                    "the agent lists no sign-in method `{method_id}`"
                )));
            }
        }
        let request = cx.prepare_request(AuthenticateRequest::new(method_id.to_string()));
        let _login = self.logins.begun(request.id().clone(), asks);
        request.block_task().await.map(drop).map_err(refused)
    }

    async fn log_out(&self, cx: &ConnectionTo<Agent>) -> Result<(), RpcError> {
        if !self.logout {
            return Err(RpcError::method_not_found(method::AUTH_LOGOUT));
        }
        let request = cx.prepare_request(LogoutRequest::new());
        request.block_task().await.map(drop).map_err(refused)
    }
}

fn refused(error: Error) -> RpcError {
    crate::acp::refusal_of(&anyhow::Error::from(error))
}

/// Cancels a request whose asker left; a request already answered is left alone.
struct CancelledOnDrop(RequestCancellationHandle);

impl Drop for CancelledOnDrop {
    fn drop(&mut self) {
        let _ = self.0.cancel();
    }
}

/// The agent's reading and the topic's place when it came, read before anything the agent
/// said next is dispatched.
async fn read(
    cx: &ConnectionTo<Agent>,
    state: &Arc<SharedState>,
) -> Option<(v1::AuthStatusResponse, Seq)> {
    let (reading, read) = oneshot::channel();
    let request = cx.prepare_request(AuthStatusRequest::new());
    let _unanswered = CancelledOnDrop(request.cancellation_handle());
    let state = Arc::clone(state);
    let sent = request.on_receiving_result(async move |answer| {
        let _ = reading.send((answer, state.auth_seq()));
        Ok(())
    });
    if let Err(error) = sent {
        tracing::warn!(%error, "could not ask an agent whether it is signed in");
        return None;
    }
    match tokio::time::timeout(STATUS_WITHIN, read).await {
        Ok(Ok((Ok(answer), seq))) => Some((answer, seq)),
        Ok(Ok((Err(error), _))) => {
            tracing::warn!(%error, "an agent did not say whether it is signed in");
            None
        }
        Ok(Err(_)) => None,
        Err(_) => {
            tracing::warn!("an agent did not say in time whether it is signed in");
            None
        }
    }
}

/// The logins one agent is serving, by the id of the `authenticate` each sent, and the pages
/// they opened, by the agent's own ids.
#[derive(Clone, Default)]
pub(crate) struct Logins(Arc<Mutex<Serving>>);

#[derive(Default)]
struct Serving {
    asks: HashMap<RequestId, RequestAsks>,
    pages: HashMap<String, Page>,
}

struct Page {
    login: RequestId,
    shown_as: ElicitationId,
}

struct Login {
    logins: Logins,
    id: RequestId,
}

impl Drop for Login {
    fn drop(&mut self) {
        let mut serving = self.logins.held();
        serving.asks.remove(&self.id);
        serving.pages.retain(|_, page| page.login != self.id);
    }
}

/// A page a login asked its client to open, whose answer the agent waits for.
pub(crate) struct LoginPage {
    asks: RequestAsks,
    page: OpenPage,
}

impl Logins {
    fn held(&self) -> MutexGuard<'_, Serving> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn begun(&self, id: RequestId, asks: RequestAsks) -> Login {
        self.held().asks.insert(id.clone(), asks);
        Login {
            logins: self.clone(),
            id,
        }
    }

    /// Opens the page `request` scopes to a login. `None` when a session scopes it. Called in
    /// dispatch order, so the agent's `elicitation/complete` finds the page open.
    pub(crate) fn opened(
        &self,
        request: &CreateElicitationRequest,
    ) -> Option<Result<LoginPage, Unraisable>> {
        let ElicitationScope::Request(scope) = request.scope() else {
            return None;
        };
        let mut serving = self.held();
        let Some(asks) = serving.asks.get(&scope.request_id).cloned() else {
            return Some(Err(Unraisable::RequestScope));
        };
        let ElicitationMode::Url(url) = &request.mode else {
            return Some(Err(Unraisable::Mode("form".to_string())));
        };
        let page = asks.open_page(
            request.message.clone(),
            url.url.clone(),
            request.meta.as_ref(),
        );
        let Some(page) = page else {
            return Some(Err(Unraisable::Mode("url".to_string())));
        };
        serving.pages.insert(
            url.elicitation_id.to_string(),
            Page {
                login: scope.request_id.clone(),
                shown_as: page.elicitation_id().clone(),
            },
        );
        Some(Ok(LoginPage { asks, page }))
    }

    /// Tells the client the page the agent names is done with. `false` when no login opened it.
    pub(crate) fn complete(&self, agents: &str) -> bool {
        let mut serving = self.held();
        let Some(page) = serving.pages.remove(agents) else {
            return false;
        };
        if let Some(asks) = serving.asks.get(&page.login) {
            asks.complete(&page.shown_as);
        }
        true
    }
}

pub(crate) async fn answer_login_page(
    page: Result<LoginPage, Unraisable>,
    responder: Responder<CreateElicitationResponse>,
) {
    let answer = match page {
        Ok(page) => page.answer(responder.cancellation()).await,
        Err(unraisable) => {
            tracing::warn!(reason = unraisable.reason(), "elicitation refused");
            Err(unraisable.refusal())
        }
    };
    if let Err(error) = responder.respond_with_result(answer) {
        tracing::debug!(%error, "an agent was gone before its page was answered");
    }
}

impl LoginPage {
    async fn answer(
        self,
        cancellation: RequestCancellation,
    ) -> Result<CreateElicitationResponse, Error> {
        let Self { asks, page } = self;
        let shown_as = page.elicitation_id().clone();
        tokio::select! {
            biased;
            answered = page.answered() => Ok(answered
                .and_then(|response| lift_v1(&response).ok())
                .unwrap_or_else(|| {
                    CreateElicitationResponse::new(v1::ElicitationAction::Cancel)
                })),
            () = cancellation.cancelled() => {
                asks.withdraw(&shown_as);
                Err(Error::request_cancelled())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_method_keeps_the_type_the_agent_gave_it() {
        let raw = json!({
            "protocolVersion": 1,
            "authMethods": [
                {"id": "untyped", "name": "Untyped"},
                {"id": "typed", "name": "Typed", "type": "agent"},
                {"id": "cli", "name": "CLI", "type": "terminal"},
                {"id": "qr", "name": "QR", "type": "qr_code"},
            ],
        });
        let initialized = serde_json::from_value(raw.clone()).expect("decodes");
        let kinds: Vec<_> = methods_of(&initialized, &raw)
            .into_iter()
            .map(|method| method.kind)
            .collect();
        assert_eq!(
            kinds,
            [
                AuthMethodKind::Agent,
                AuthMethodKind::Agent,
                AuthMethodKind::Terminal,
                AuthMethodKind::Other("qr_code".to_string()),
            ]
        );
    }
}
