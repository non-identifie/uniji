//! A session's options once it is open: set from here or changed on the host, then announced.

use std::sync::Arc;

use ahp_types::StateAction;
use ahp_types::actions::SessionConfigChangedAction;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session_options::{
    SessionConfigOption, SetSessionConfigOptionRequest, SetSessionConfigOptionResponse,
};
use uniji_server::backend::Reply;

use super::{Hub, locked};
use crate::live::Live;
use crate::options::{self, Target};

impl Hub {
    /// The host's change to a session's config, laid over each open chat holding it.
    pub(super) async fn config_changed(
        &self,
        session: Arc<Live>,
        changed: &SessionConfigChangedAction,
    ) {
        let beside = self.chats_sharing_config(&session.session_id);
        for live in std::iter::once(session).chain(beside) {
            if let Some(config) = &mut live.held().config {
                if changed.replace == Some(true) {
                    config.values.clone_from(&changed.config);
                } else {
                    config.values.extend(changed.config.clone());
                }
            }
            self.reconfigured(&live).await;
        }
    }

    /// The open chats beside `session_id`'s main one that hold a copy of its config.
    pub(super) fn chats_sharing_config(&self, session_id: &str) -> Vec<Arc<Live>> {
        let open: Vec<Arc<Live>> = locked(&self.chats).values().cloned().collect();
        open.into_iter()
            .filter(|live| {
                live.session_id != session_id
                    && self.owning_session(&live.session_id) == session_id
                    && live.held().config.is_some()
            })
            .collect()
    }

    /// Re-reads the session's options, announcing them when they moved.
    pub(super) async fn reconfigured(&self, live: &Live) -> Vec<SessionConfigOption> {
        let options = live.held().options(self.agent(live).as_ref(), true);
        {
            let mut transcript = live.transcript.lock().await;
            if transcript.config_options == options {
                return options;
            }
            transcript.config_options.clone_from(&options);
        }
        let _ = self.events.send((
            uniji_server::transcript::config_changed(live.session_id.clone(), &options),
            None,
        ));
        options
    }

    /// Serves `session/set_config_option`, dispatching the choice to the host.
    ///
    /// # Errors
    ///
    /// When the session cannot be opened, `INVALID_PARAMS` for an option or value it does not
    /// take or a change the host rejects, and `unreachable` when the host does not confirm it.
    pub async fn set_config_option(&self, params: SetSessionConfigOptionRequest) -> Reply {
        let live = self.live(&params.session_id.0).await?;
        let agent = self.agent(&live);
        let target = live.held().choose(
            agent.as_ref(),
            &params.config_id.0,
            options::plain(&params.value),
            true,
        )?;
        if let Target::Session(key, value) = target {
            self.configure(&live, key, value).await?;
        }
        let options = self.reconfigured(&live).await;
        serde_json::to_value(SetSessionConfigOptionResponse::new(
            uniji_server::model_config::present(&options),
        ))
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// Sets one value of the config of the session that holds `live`'s chat.
    pub(super) async fn configure(
        &self,
        live: &Live,
        key: String,
        value: serde_json::Value,
    ) -> Result<(), RpcError> {
        self.dispatch_confirmed(
            self.owning_session(&live.session_id),
            StateAction::SessionConfigChanged(SessionConfigChangedAction {
                config: serde_json::Map::from_iter([(key, value)]),
                replace: None,
            }),
        )
        .await
    }
}
