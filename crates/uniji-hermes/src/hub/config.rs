//! A held session's options, and what a pick of one sends Hermes.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use serde_json::json;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session_options::{
    SessionConfigOptionValue, SetSessionConfigOptionRequest, SetSessionConfigOptionRequestExt,
    SetSessionConfigOptionResponse,
};

use super::{
    GatewayError, Held, Hub, Live, Reply, catalogue, config_changed, locked, options, refusal,
};

/// `config.set`'s refusal of a value its key does not take.
const UNKNOWN_VALUE: i64 = 4002;
/// The gateway's refusals of a model it cannot run, their reason in `data.detail`.
const MODEL_REFUSED: &[&str] = &["model_resolution_failed", "provider_reauth_required"];

impl Hub {
    /// Sets one of a session's options, resuming the session once if Hermes let its runtime go.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn set_config_option(&self, params: SetSessionConfigOptionRequest) -> Reply {
        let id = params.session_id.0.to_string();
        let confirm = params.uniji().confirm;
        self.leave_archive(&id).await?;
        let mut retried = false;
        let live = loop {
            let live = self.live(&id).await?;
            match self
                .configure(
                    &id,
                    &live,
                    &params.config_id.0,
                    &params.value,
                    confirm.clone(),
                )
                .await
            {
                Ok(changed) => {
                    if changed {
                        self.changed(&id).await;
                    }
                    break live;
                }
                Err(error) if !retried && error == RpcError::unknown_session(&id) => {
                    retried = true;
                    self.forget(&id, &live, "option refused, runtime gone")
                        .await;
                }
                Err(error) => return Err(error),
            }
        };
        let options = live.transcript.lock().await.config_options.clone();
        serde_json::to_value(SetSessionConfigOptionResponse::new(
            uniji_server::model_config::present(&options),
        ))
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    pub(super) async fn configure(
        &self,
        id: &str,
        live: &Live,
        config_id: &str,
        value: &SessionConfigOptionValue,
        confirm: Option<String>,
    ) -> Result<bool, RpcError> {
        let Some(set) = locked(&live.settings).set(config_id, value)? else {
            return Ok(false);
        };
        let gateway = self.gateway().await?;
        let mutation = live
            .relayed()
            .then(|| options::model_mutation(config_id, value))
            .flatten();
        let answer = if let Some(mut pick) = mutation {
            if let Some(confirm) = confirm {
                pick["confirm"] = json!(confirm);
            }
            self.mutate_held(&gateway, id, live, "model", pick).await
        } else {
            let mut params =
                json!({"session_id": live.runtime, "key": set.key, "value": set.value});
            if confirm.as_ref() == Some(&set.value) {
                params["confirm_expensive_model"] = json!(true);
            }
            gateway.call("config.set", params).await
        };
        let answer = answer.map_err(|error| option_refusal(id, error))?;
        if answer["confirm_required"].as_bool() == Some(true)
            || answer["status"] == "confirmation_required"
        {
            let said = answer["confirm_message"].as_str().map(without_banner);
            let said = said.as_deref();
            return Err(RpcError::option_unconfirmed(
                said.unwrap_or("Hermes asks for a confirmation"),
                said,
                // The dashboard's own socket names no token: the pick stands for itself.
                answer["confirm"].as_str().unwrap_or(&set.value),
            ));
        }
        locked(&live.settings).chose(config_id, value);
        Ok(self.reconfigured(id, live).await)
    }

    /// Re-reads a held session's catalogue off the open: Hermes lists account-gated models
    /// (Astra) only once it has checked the account. Only `session/open`, whose snapshot hold
    /// delivers the update after its answer; a resume's set-up drops it. Publishes under the
    /// turn lock, so a hold `wind_down` ended publishes nothing.
    pub(super) fn recatalogue_later(&self, id: &str, live: &Held) {
        let (hub, id, live) = (self.me.clone(), id.to_string(), Arc::clone(live));
        tokio::spawn(async move {
            let Some(hub) = hub.upgrade() else { return };
            let Ok(gateway) = hub.gateway().await else {
                return;
            };
            let read = catalogue(&gateway, json!({"session_id": live.runtime})).await;
            let opening = hub.opening(&id);
            let _opening = opening.lock().await;
            let current = hub
                .sessions
                .lock()
                .await
                .get(&id)
                .is_some_and(|held| Arc::ptr_eq(held, &live));
            let _turn = live.turn.lock().await;
            if !current || live.gone.load(Ordering::Acquire) {
                return;
            }
            locked(&live.settings).recatalogue(&read);
            if hub.reconfigured(&id, &live).await {
                hub.changed(&id).await;
            }
        });
    }

    /// Republishes `live`'s options when what it runs on changed them, saying whether it did.
    pub(super) async fn reconfigured(&self, id: &str, live: &Live) -> bool {
        let options = locked(&live.settings).options();
        {
            let mut transcript = live.transcript.lock().await;
            if transcript.config_options == options {
                return false;
            }
            transcript.config_options.clone_from(&options);
        }
        let _ = self
            .events
            .send((config_changed(id.to_string(), &options), None));
        true
    }
}

/// Hermes' guards open each warning on a `!!! … !!!` line, drawn for a terminal.
fn without_banner(message: &str) -> String {
    let banner = |line: &&str| line.starts_with("!!!") && line.ends_with("!!!");
    let kept: Vec<_> = message.lines().filter(|line| !banner(line)).collect();
    kept.join("\n").trim().to_string()
}

fn option_refusal(session_id: &str, error: GatewayError) -> RpcError {
    match error {
        GatewayError::Rpc { code, message, .. } if code == UNKNOWN_VALUE => {
            RpcError::option_refused(message.clone(), Some(&message))
        }
        GatewayError::Rpc { reason, data, .. }
            if reason
                .as_deref()
                .is_some_and(|reason| MODEL_REFUSED.contains(&reason)) =>
        {
            let detail = data["detail"].as_str();
            RpcError::option_refused(detail.unwrap_or("Hermes cannot run that model"), detail)
        }
        error => refusal(session_id, error),
    }
}
