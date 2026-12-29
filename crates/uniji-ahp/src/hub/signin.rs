//! The sign-in a host's agents require: the resource token sent as `authenticate` for the
//! protected resource it was given for, once per connection, and only over a connection that
//! keeps it. VS Code's own host is left its sign-ins: it holds them, and says when one is missing.

use std::collections::{BTreeSet, HashMap};
#[cfg(any(test, feature = "testing"))]
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ahp_types::state::{AgentInfo, ErrorInfo};
use uniji_protocol::envelope::RpcError;

use super::{Hub, locked};
#[cfg(any(test, feature = "testing"))]
use crate::connect::Error;
use crate::connect::{self, GITHUB_RESOURCE};

/// How long a host has to answer one `authenticate`: the app gives a whole connection 20 s.
const ANSWER_WITHIN: Duration = Duration::from_secs(8);

#[derive(Debug)]
enum Outcome {
    Signed,
    NoToken,
    Unencrypted,
    Refused(String),
}

#[derive(Debug)]
pub(crate) struct Signing {
    /// Whether the host is VS Code's own, which its window signs in.
    vscode: bool,
    /// The token for [`GITHUB_RESOURCE`], which no other resource is sent.
    token: Option<String>,
    /// Whether the connection keeps a secret off the wire: `wss://`, or this machine or the
    /// tailnet.
    encrypted: bool,
    /// What each required resource's sign-in came to on this connection, by resource.
    outcomes: Mutex<HashMap<String, Outcome>>,
    /// Held across a pass, so session starts that race send each resource once.
    pass: tokio::sync::Mutex<()>,
    /// Moves on each [`Hub::forget_sign_ins`], so a result that began on the connection before
    /// it is dropped.
    epoch: AtomicU64,
}

impl Signing {
    /// A blank `token` is none, since a host may accept it at `authenticate` and fail later.
    pub(crate) fn new(token: Option<String>, url: &str) -> Self {
        Self {
            vscode: false,
            token: token
                .map(|token| token.trim().to_string())
                .filter(|token| !token.is_empty()),
            encrypted: uniji_server::private_link::keeps_secrets(url),
            outcomes: Mutex::default(),
            pass: tokio::sync::Mutex::default(),
            epoch: AtomicU64::new(0),
        }
    }

    /// Of VS Code's own host.
    pub(crate) fn by_vscode() -> Self {
        Self {
            vscode: true,
            ..Self::new(None, "")
        }
    }

    pub(super) fn is_vscodes(&self) -> bool {
        self.vscode
    }
}

/// Whether a session or a turn failed for want of a sign-in: Copilot's failures are typed, and
/// the host's own carry only its sentence.
pub(crate) fn wants_sign_in(error: &ErrorInfo) -> bool {
    error.error_type == "authentication" || error.message.starts_with("Authentication is required")
}

fn required(agent: &AgentInfo) -> impl Iterator<Item = &str> {
    agent
        .protected_resources
        .iter()
        .flatten()
        .filter(|resource| resource.required != Some(false))
        .map(|resource| resource.resource.as_str())
}

impl Hub {
    /// A hub over an already-open transport, signing the host's agents in with `resource_token`
    /// as over `wss://`.
    ///
    /// # Errors
    ///
    /// As [`Hub::over`].
    #[cfg(any(test, feature = "testing"))]
    pub async fn over_signing_in<T: ahp::Transport>(
        transport: T,
        resource_token: &str,
    ) -> Result<Arc<Self>, Error> {
        Self::over_signing_in_at(transport, "wss://host.test/", resource_token).await
    }

    /// As [`Hub::over_signing_in`], the transport standing for the host at `url`.
    ///
    /// # Errors
    ///
    /// As [`Hub::over`].
    #[cfg(any(test, feature = "testing"))]
    pub async fn over_signing_in_at<T: ahp::Transport>(
        transport: T,
        url: &str,
        resource_token: &str,
    ) -> Result<Arc<Self>, Error> {
        let signing = Signing::new(Some(resource_token.to_string()), url);
        Self::start(connect::open(transport).await?, None, signing).await
    }

    /// Sends the token for each resource the host's agents, or only `provider`'s, require
    /// that this connection has not settled. A refusal is kept for [`Hub::signed_out`]; a host
    /// that does not answer in time, or a connection that fails, leaves the resource unsettled.
    pub(super) async fn sign_in(&self, provider: Option<&str>) {
        if self.signing.is_vscodes() {
            return;
        }
        let _pass = self.signing.pass.lock().await;
        let epoch = self.signing.epoch.load(Ordering::Acquire);
        let resources: BTreeSet<String> = self
            .agents()
            .iter()
            .filter(|agent| provider.is_none_or(|provider| agent.provider == provider))
            .flat_map(required)
            .map(String::from)
            .collect();
        for resource in resources {
            if locked(&self.signing.outcomes).contains_key(&resource) {
                continue;
            }
            let outcome = match &self.signing.token {
                Some(_) if resource == GITHUB_RESOURCE && !self.signing.encrypted => {
                    Outcome::Unencrypted
                }
                Some(token) if resource == GITHUB_RESOURCE => {
                    let client = self.client();
                    let sent = connect::authenticate(&client, &resource, token);
                    match tokio::time::timeout(ANSWER_WITHIN, sent).await {
                        Ok(Ok(())) => Outcome::Signed,
                        Ok(Err(Some(refusal))) => Outcome::Refused(refusal),
                        Ok(Err(None)) | Err(_) => continue,
                    }
                }
                _ => Outcome::NoToken,
            };
            let mut outcomes = locked(&self.signing.outcomes);
            if self.signing.epoch.load(Ordering::Acquire) == epoch {
                outcomes.insert(resource, outcome);
            }
        }
    }

    /// Forgets what this connection's sign-ins came to, for a new connection to redo.
    pub(super) fn forget_sign_ins(&self) {
        let mut outcomes = locked(&self.signing.outcomes);
        self.signing.epoch.fetch_add(1, Ordering::AcqRel);
        outcomes.clear();
    }

    /// Why a session cannot be made under `provider`: a resource it requires is not signed in
    /// to, after [`Hub::sign_in`] has tried.
    pub(super) fn signed_out(&self, provider: &str) -> Result<(), RpcError> {
        if self.signing.is_vscodes() {
            return Ok(());
        }
        let Some(agent) = self.agent_of(provider) else {
            return Ok(());
        };
        let outcomes = locked(&self.signing.outcomes);
        for resource in required(&agent) {
            let why = match outcomes.get(resource) {
                Some(Outcome::Signed) => continue,
                Some(Outcome::NoToken) => "The server keeps no token for it.".to_string(),
                Some(Outcome::Unencrypted) => "The connection to the host is unencrypted, so \
                    the token is not sent: use wss://, or a host on this machine or the tailnet."
                    .to_string(),
                Some(Outcome::Refused(refusal)) => format!("The host refused the token: {refusal}"),
                None => "The host did not answer the sign-in.".to_string(),
            };
            let message = format!(
                "{} requires a sign-in to {resource}. {why}",
                agent.display_name
            );
            return Err(RpcError::signed_out(
                provider,
                Some(resource),
                message,
                Some(&why),
            ));
        }
        Ok(())
    }

    /// The refusal of `provider` for want of a sign-in only VS Code can make, when the host said
    /// so, in `said`; `None` on a host declared at an address.
    pub(super) fn signed_out_there(
        &self,
        provider: &str,
        wanted: bool,
        said: &str,
    ) -> Option<RpcError> {
        if !wanted {
            return None;
        }
        let message = format!("{} {said}", self.signs_in_there(Some(provider))?);
        Some(RpcError::signed_out(
            provider,
            None,
            &message,
            Some(&message),
        ))
    }

    /// As [`Self::signed_out_there`], for a session the host started making.
    pub(super) fn signed_out_making(&self, provider: &str, error: &ErrorInfo) -> Option<RpcError> {
        self.signed_out_there(provider, wants_sign_in(error), &error.message)
    }

    /// Where a person signs `provider` in when only VS Code can; the host's own words follow it.
    pub(super) fn signs_in_there(&self, provider: Option<&str>) -> Option<String> {
        let agent = provider.map(|provider| {
            self.agent_of(provider)
                .map_or_else(|| provider.to_string(), |agent| agent.display_name)
        });
        self.signing.is_vscodes().then(|| {
            format!(
                "{} is signed out in VS Code. Sign in there, then try again. The agent said:",
                agent.as_deref().unwrap_or("The agent")
            )
        })
    }
}
