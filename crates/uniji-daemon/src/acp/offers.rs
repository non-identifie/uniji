//! What an adapter's `initialize` offered, carried onto each session it binds.

use agent_client_protocol::Agent;
use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::v1::schema as v1;

use uniji_protocol::{
    prompt::{
        PromptAudioCapabilities, PromptCapabilities, PromptEmbeddedContextCapabilities,
        PromptImageCapabilities,
    },
    session::{SessionSystemPromptCapabilities, SetupOffer},
};

use super::cursor_models::CURSOR_SIGN_IN;
use crate::agent_auth::AuthOffer;
use crate::channel::TitleHandle;

/// How an adapter gets its own session back after a restart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Rebind {
    Load,
    Resume,
    /// The adapter never lost the session: its host outlived the last daemon.
    Attach,
}

impl Rebind {
    pub(super) fn method(self) -> &'static str {
        match self {
            Self::Load => "session/load",
            Self::Resume => "session/resume",
            Self::Attach => "attach",
        }
    }
}

/// The one ladder: `session/load`, else `session/resume`, else `None` — a
/// fresh `session/new`.
pub(super) fn rebind_of(capabilities: &v1::AgentCapabilities) -> Option<Rebind> {
    if capabilities.load_session {
        Some(Rebind::Load)
    } else if capabilities.session_capabilities.resume.is_some() {
        Some(Rebind::Resume)
    } else {
        None
    }
}

/// Negotiated per connection, and carried per session downstream: what a
/// client is offered is a fact about the adapter behind *that* session.
pub(super) fn offers_of(initialized: &v1::InitializeResponse, auth: AuthOffer) -> Offers {
    let sessions = &initialized.agent_capabilities.session_capabilities;
    Offers {
        steering: crate::steer::advertised(initialized),
        mcp_http: initialized.agent_capabilities.mcp_capabilities.http,
        prompt_capabilities: lift_prompt_capabilities(
            &initialized.agent_capabilities.prompt_capabilities,
        ),
        verbs: SessionVerbs {
            close: sessions.close.is_some(),
            delete: sessions.delete.is_some(),
            archive: sessions.archive.is_some(),
            fork: sessions.fork.is_some()
                && crate::fork::reads_cut_point(
                    initialized
                        .agent_info
                        .as_ref()
                        .map(|agent| agent.name.as_str()),
                ),
            options: sessions.options.is_some(),
            title: sessions.title.is_some(),
        },
        system_prompt: crate::system_prompt::offered(&initialized.agent_capabilities),
        setup: crate::client_setup::offered(&initialized.agent_capabilities),
        catalogue: initialized
            .auth_methods
            .iter()
            .any(|method| &*method.id().0 == CURSOR_SIGN_IN),
        auth,
    }
}

/// What this connection's `initialize` offered, carried onto each session it binds.
#[derive(Clone)]
pub(super) struct Offers {
    pub(super) steering: bool,
    pub(super) mcp_http: bool,
    pub(super) prompt_capabilities: PromptCapabilities,
    pub(super) verbs: SessionVerbs,
    pub(super) system_prompt: Option<SessionSystemPromptCapabilities>,
    pub(super) setup: SetupOffer,
    /// Cursor, which answers `cursor/list_available_models`.
    pub(super) catalogue: bool,
    pub(super) auth: AuthOffer,
}

impl Offers {
    pub(super) fn title_handle(
        &self,
        cx: &ConnectionTo<Agent>,
        acp_session_id: &str,
    ) -> Option<TitleHandle> {
        self.verbs
            .title
            .then(|| TitleHandle::new(cx.clone().into_raw(), acp_session_id.to_owned()))
    }
}

#[derive(Clone, Copy)]
#[allow(clippy::struct_excessive_bools)]
pub(super) struct SessionVerbs {
    pub(super) close: bool,
    pub(super) delete: bool,
    pub(super) archive: bool,
    pub(super) fork: bool,
    pub(super) options: bool,
    pub(super) title: bool,
}

/// ACP v1's booleans as v2's objects, where `{}` grants and absence refuses.
fn lift_prompt_capabilities(declared: &v1::PromptCapabilities) -> PromptCapabilities {
    PromptCapabilities::new()
        .image(declared.image.then(PromptImageCapabilities::new))
        .audio(declared.audio.then(PromptAudioCapabilities::new))
        .embedded_context(
            declared
                .embedded_context
                .then(PromptEmbeddedContextCapabilities::new),
        )
}
