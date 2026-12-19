//! Cursor's model catalogue, read through its own `cursor/list_available_models`.

use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::{Agent, JsonRpcRequest, JsonRpcResponse};
use serde::{Deserialize, Serialize};

use super::offers::Offers;
use crate::config;

/// The sign-in Cursor's `initialize` offers. Cursor sends no `agentInfo`, so this
/// is what tells it apart under any adapter name.
pub(crate) const CURSOR_SIGN_IN: &str = "cursor_login";

/// `cursor/list_available_models`. The SDK only routes an extension whose
/// method starts with `_`, and Cursor's does not.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "cursor/list_available_models", response = ListedModelsReply)]
pub(crate) struct ListAvailableModels {}

/// The reply to [`ListAvailableModels`], kept whole.
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcResponse)]
#[serde(transparent)]
pub(crate) struct ListedModelsReply(pub serde_json::Value);

/// Models in a [`ListedModelsReply`]. `None` when the body has no `models` list.
fn listed_models(
    reply: &serde_json::Value,
) -> Option<Vec<uniji_server::model_config::ListedModel>> {
    let models = reply.get("models")?.as_array()?;
    let mut listed = Vec::with_capacity(models.len());
    for model in models {
        // Cursor names the model with `value`. `id` is the earlier reading.
        let id = ["value", "id"]
            .into_iter()
            .find_map(|key| model.get(key).and_then(serde_json::Value::as_str))
            .map(str::to_string)?;
        let parameters = match model.get("configOptions") {
            Some(serde_json::Value::Array(options)) => config::decode_as_sent(options)?,
            None => Vec::new(),
            Some(_) => return None,
        };
        listed.push(uniji_server::model_config::ListedModel { id, parameters });
    }
    Some(listed)
}

const CATALOGUE_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

/// Cursor's models, or none for another agent or a reply past the deadline.
pub(super) async fn catalogue_for(
    cx: &ConnectionTo<Agent>,
    offers: &Offers,
) -> Vec<uniji_server::model_config::ListedModel> {
    if !offers.catalogue {
        return Vec::new();
    }
    tokio::time::timeout(CATALOGUE_DEADLINE, cursor_catalogue(cx))
        .await
        .unwrap_or_else(|_| {
            tracing::info!("cursor/list_available_models is past its deadline");
            Vec::new()
        })
}

async fn cursor_catalogue(
    cx: &ConnectionTo<Agent>,
) -> Vec<uniji_server::model_config::ListedModel> {
    match cx
        .send_request(ListAvailableModels::default())
        .block_task()
        .await
    {
        Ok(ListedModelsReply(body)) => {
            if let Some(models) = listed_models(&body) {
                models
            } else {
                tracing::info!("cursor/list_available_models did not decode");
                Vec::new()
            }
        }
        Err(error) => {
            tracing::info!(%error, "cursor did not answer cursor/list_available_models");
            Vec::new()
        }
    }
}
