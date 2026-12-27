//! Moving a fork Hermes branched on the gateway's socket into the directory asked for.

use std::path::Path;

use serde_json::{Value, json};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::DeleteSessionRequest;

use super::{Gateway, GatewayError, Hub, lexical, locked, refusal};

impl Hub {
    /// A branch on the gateway's socket keeps its source's directory, so a fork into another one
    /// moves it once held. A branch it cannot move is deleted unpublished, as a refused fork must
    /// be.
    pub(super) async fn move_relayed_branch(
        &self,
        gateway: &Gateway,
        id: &str,
        cwd: &str,
    ) -> Result<(), RpcError> {
        let live = match self.live(id).await {
            Ok(live) if live.relayed() => live,
            Ok(_) => return Ok(()),
            Err(error) => {
                let deleted = self.delete(DeleteSessionRequest::new(id.to_string())).await;
                return Err(uniji_server::fork::discarded(error, id, deleted));
            }
        };
        let cwd = lexical(Path::new(cwd));
        let moved = self
            .mutate_held(gateway, id, &live, "workspace", json!({"cwd": cwd}))
            .await;
        match moved {
            Ok(moved) => {
                let cwd = moved["cwd"].clone();
                if let Some(draft) = locked(&self.drafts).get_mut(id) {
                    draft["cwd"] = cwd.clone();
                }
                let place = move |row: &mut Value| row["cwd"] = cwd.clone();
                self.list.lock().alter(id, place);
                Ok(())
            }
            Err(error) => {
                self.release(gateway, id, &live).await;
                let deleted = self.mutated_away(gateway, id, &live).await;
                locked(&self.drafts).remove(id);
                self.list.lock().remove(id);
                let refused = match error {
                    GatewayError::Rpc {
                        reason: Some(reason),
                        ..
                    } if reason == "invalid_params" => RpcError::cwd_unavailable(
                        cwd.display(),
                        format!("Hermes cannot run a session in {}", cwd.display()),
                        None,
                    ),
                    error => refusal(id, error),
                };
                Err(uniji_server::fork::discarded(refused, id, deleted))
            }
        }
    }
}
