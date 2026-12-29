//! Reading and setting an Orca chat's options. The Orca backend page § Session options

use std::time::Duration;

use serde_json::{Value, json};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionConfigOption, SessionConfigOptionValue,
    SessionOptionsRequest, SessionOptionsResponse, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse,
};
use uniji_server::backend::Reply;
use uniji_server::model_config::present;

use crate::follow::{self, Live};
use crate::hub::{Hub, encoded, failure};
use crate::list::publish;
use crate::options::{self, EFFORT, FAST_MODE, KEYS, UNSET_EFFORT};
use crate::write;

/// How long a new chat's preview waits for Orca to list an agent's models.
const LISTING_WAIT: Duration = Duration::from_secs(10);

impl Hub {
    /// Reads `live`'s options again and publishes them when they changed.
    pub(crate) async fn refresh_options(&self, live: &Live) -> Vec<SessionConfigOption> {
        self.refresh_after(live, &[]).await
    }

    /// `set` is what Orca has just taken, which stands when the read fails.
    async fn refresh_after(&self, live: &Live, set: &[(&str, String)]) -> Vec<SessionConfigOption> {
        let mut answered = live.options_answer.lock().await;
        let read = self
            .link
            .request("agentSession.options", &json!({"sessionId": live.id}))
            .await;
        let mut transcript = live.transcript.lock().await;
        match read {
            Ok(answer) => {
                let usage = &answer["contextUsage"];
                let floor = &usage["contextFloor"];
                // A rewind moves the journal to an epoch whose sequences an older floor says
                // nothing of. `agentSessionContextFloorSequence`
                let current = live.position().cursor.clone().unwrap_or_default();
                let floor = floor["sequence"]
                    .as_u64()
                    .filter(|_| floor["epoch"] == current["epoch"]);
                transcript
                    .own
                    .context
                    .merge_answer(&usage["current"], floor.unwrap_or_default());
                self.grant(&live.id, &answer);
                *answered = answer;
            }
            Err(error) => {
                tracing::debug!(session_id = %live.id, %error, "Orca read no options");
                for (key, value) in set {
                    options::write_current(&mut answered, key, value);
                }
            }
        }
        let options = options::read(&answered);
        if transcript.config_options != options {
            transcript.config_options.clone_from(&options);
            let _ = self.events.send((
                uniji_server::transcript::config_changed(live.id.clone(), &options),
                None,
            ));
        }
        drop(transcript);
        follow::measure(&self.events, live).await;
        options
    }

    /// Under `queue`, Orca cancels the turn to send, so only `inject` is offered as a steer.
    fn grant(&self, session_id: &str, answer: &Value) {
        let rewind = self.rewind_grant(&answer["rewind"]);
        publish(&self.sessions, |rows| {
            rows.set_steers(session_id, answer["steering"] == "inject");
            rows.set_rewind(session_id, rewind);
        });
    }

    async fn set_option(&self, live: &Live, key: &str, value: &str) -> Result<(), RpcError> {
        if !KEYS.contains(&key) {
            return Err(RpcError::option_refused(
                format!("Orca sets no option {key}"),
                None,
            ));
        }
        if key == EFFORT && value == UNSET_EFFORT {
            let options = &live.transcript.lock().await.config_options;
            return if options::effort_is_unset(options) {
                Ok(())
            } else {
                Err(RpcError::option_refused(
                    "Orca does not take an effort back once it is set",
                    None,
                ))
            };
        }
        let fence = live.position().fence;
        self.write_as(
            "agentSession.setOption",
            "agentSession.setOption",
            &live.id,
            fence,
            &write::operation_id(),
            json!({"key": key, "value": value}),
        )
        .await
        .map(drop)
        .map_err(|error| RpcError::option_refused(error.message, None))
    }

    /// Sets each starting value a request named, in order. One Orca does not take is ignored, as
    /// the protocol's *Session config options* page says under *Starting values*.
    pub(crate) async fn set_starting(
        &self,
        session_id: &str,
        config: &[InitialSessionConfigOption],
    ) -> Result<(), RpcError> {
        if config.is_empty() {
            return Ok(());
        }
        let live = self.live(session_id).await?;
        let mut taken = Vec::new();
        for choice in config {
            let key: &str = &choice.config_id.0;
            let set = match written(key, &choice.value) {
                Ok(value) => self
                    .set_option(&live, key, &value)
                    .await
                    .map(|()| taken.push((key, value))),
                Err(error) => Err(error),
            };
            if let Err(error) = set {
                tracing::info!(session_id, %key, %error, "Orca did not take a starting value");
            }
        }
        self.refresh_after(&live, &taken).await;
        Ok(())
    }

    pub(crate) async fn set_config_option(&self, params: SetSessionConfigOptionRequest) -> Reply {
        let id = params.session_id.0.to_string();
        let live = self.live(&id).await?;
        let value = written(&params.config_id.0, &params.value)?;
        let key: &str = &params.config_id.0;
        self.set_option(&live, key, &value).await?;
        let options = self.refresh_after(&live, &[(key, value)]).await;
        encoded(&SetSessionConfigOptionResponse::new(present(&options)))
    }

    pub(crate) async fn session_options(&self, params: SessionOptionsRequest) -> Reply {
        if let Some(session_id) = &params.session_id {
            let live = self.live(session_id).await?;
            let options = self.refresh_options(&live).await;
            let commands = live.transcript.lock().await.commands.clone();
            return encoded(
                &SessionOptionsResponse::new()
                    .config_options(present(&options))
                    .available_commands(commands),
            );
        }
        let agent = match params.uniji().adapter {
            Some(agent) => agent,
            None => self.default_agent().await,
        };
        let mut asked = json!({"agent": agent});
        if let Some(cwd) = &params.cwd {
            uniji_server::check_cwd(cwd)?;
            asked["worktree"] = json!(self.selector(cwd).await);
        }
        let catalog = self.model_catalog(asked).await?;
        let current = options::starting(&catalog["models"], &params.uniji().config_options);
        let options = options::read_draft(&json!({"models": catalog["models"], "current": current,
            "fastModeSupport": catalog["fastModeSupport"]}));
        encoded(&SessionOptionsResponse::new().config_options(present(&options)))
    }

    /// What `agentSession.modelCatalog` answers `asked`. A read starts the listing Orca lacks or
    /// has to check again, so one that found no settled models is followed by one that waits.
    async fn model_catalog(&self, mut asked: Value) -> Result<Value, RpcError> {
        const METHOD: &str = "agentSession.modelCatalog";
        let held = self.link.request(METHOD, &asked).await.map_err(failure)?;
        let listed = held["models"]
            .as_array()
            .is_some_and(|models| !models.is_empty());
        if listed && held["listingInProgress"] != true {
            return Ok(held);
        }
        asked["waitForListing"] = json!(true);
        match tokio::time::timeout(LISTING_WAIT, self.link.request(METHOD, &asked)).await {
            Ok(Ok(listed)) => Ok(listed),
            Ok(Err(error)) => {
                tracing::info!(%error, "Orca did not list the agent's models");
                Ok(held)
            }
            Err(_) => Ok(held),
        }
    }
}

/// The string `agentSession.setOption` takes for `value`: a list's id, or fast mode's switch.
fn written(key: &str, value: &SessionConfigOptionValue) -> Result<String, RpcError> {
    match value {
        SessionConfigOptionValue::Boolean { value } if key == FAST_MODE => Ok(value.to_string()),
        SessionConfigOptionValue::Id { value } if key != FAST_MODE => Ok(value.0.to_string()),
        _ => Err(RpcError::option_refused(
            "Orca's options are each one of a list, and fast mode is on or off",
            None,
        )),
    }
}
