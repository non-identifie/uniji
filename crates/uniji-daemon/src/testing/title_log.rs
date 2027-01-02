//! A stub agent told its sessions' titles.

use std::sync::Arc;

use agent_client_protocol::v1::schema::{
    SessionCapabilities, SessionInfoUpdate, SessionNotification, SessionTitleCapabilities,
    SessionUpdate, SetSessionTitleRequest, SetSessionTitleResponse,
};
use agent_client_protocol::{Client, ConnectionTo};
use uniji_server::sync::locked;

use super::{LoadLog, StubKit, kit_runner};
use crate::adapter::AdapterRunner;

/// The agent's session a `session/set_title` named, and the title.
pub type SentTitle = (String, String);

/// Every `session/set_title` a stub was sent, even one it does not advertise.
#[derive(Clone, Debug, Default)]
pub struct TitleLog {
    advertised: bool,
    refuses: bool,
    sent: Arc<std::sync::Mutex<Vec<SentTitle>>>,
}

impl TitleLog {
    /// A log whose stub advertises `sessionCapabilities.title`, and publishes each title it takes
    /// as its own, cut as [`Self::echo_of`] says.
    #[must_use]
    pub fn advertised() -> Self {
        Self {
            advertised: true,
            ..Self::default()
        }
    }

    /// As [`Self::advertised`], refusing every title.
    #[must_use]
    pub fn refusing() -> Self {
        Self {
            refuses: true,
            ..Self::advertised()
        }
    }

    /// A log whose stub does not advertise the method.
    #[must_use]
    pub fn unadvertised() -> Self {
        Self::default()
    }

    /// Each title sent, in arrival order.
    #[must_use]
    pub fn sent(&self) -> Vec<SentTitle> {
        locked(&self.sent).clone()
    }

    /// The title the stub keeps for `title`: never the same, as an agent that cuts it answers.
    #[must_use]
    pub fn echo_of(title: &str) -> String {
        format!("{title}, as the agent keeps it")
    }

    pub(super) fn offering(&self, sessions: SessionCapabilities) -> SessionCapabilities {
        if self.advertised {
            sessions.title(SessionTitleCapabilities::new())
        } else {
            sessions
        }
    }

    pub(super) fn take(
        &self,
        request: &SetSessionTitleRequest,
        client: &ConnectionTo<Client>,
    ) -> Result<SetSessionTitleResponse, agent_client_protocol::Error> {
        locked(&self.sent).push((request.session_id.to_string(), request.title.clone()));
        if self.refuses {
            return Err(agent_client_protocol::Error::invalid_request());
        }
        if !self.advertised {
            return Err(agent_client_protocol::Error::method_not_found());
        }
        let kept = Self::echo_of(&request.title);
        client.send_notification(SessionNotification::new(
            request.session_id.clone(),
            SessionUpdate::SessionInfoUpdate(SessionInfoUpdate::new().title(kept.clone())),
        ))?;
        Ok(SetSessionTitleResponse::new(kept))
    }
}

/// A runner backing an adapter that resumes its own sessions and takes titles through `titles`.
pub fn titled_stub_runner(
    id_prefix: &'static str,
    loads: LoadLog,
    titles: TitleLog,
) -> AdapterRunner {
    kit_runner(id_prefix, move || StubKit {
        loads: Some(loads.clone()),
        titles: Some(titles.clone()),
        ..StubKit::default()
    })
}
