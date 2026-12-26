//! Pin and read state, written to the dashboard's row as a fenced `PATCH`.

use serde_json::{Value, json};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::{MarkReadRequest, MarkReadResponse, SessionMark, SetMarkRequest};
use uniji_server::backend::Reply;
use uuid::Uuid;

use super::{Hub, list, locked, row_path};
use crate::login::{PatchAnswer, RouteAnswer};

/// How many times a write reads the row again after its revision moved.
const WRITE_ATTEMPTS: usize = 3;

impl Hub {
    /// The protocol specification's *Session setup* page, § Pinning or parking a session
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn set_mark(&self, params: SetMarkRequest) -> Reply {
        let pinned = match params.mark {
            SessionMark::Pinned => true,
            SessionMark::Unmarked => false,
            other => {
                return Err(RpcError::invalid_params(format!(
                    "Hermes holds no {other:?} mark"
                )));
            }
        };
        self.write_flags(&params.session_id, json!({"pinned": pinned}))
            .await?;
        Ok(json!({}))
    }

    /// The protocol specification's *Session setup* page, § Marking a session read
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn mark_read(&self, params: MarkReadRequest) -> Reply {
        self.write_flags(&params.session_id, json!({"unread": false}))
            .await?;
        serde_json::to_value(MarkReadResponse::default())
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// A fenced write of the row's flags, then the row as it reads now:
    async fn write_flags(&self, id: &str, flags: Value) -> Result<(), RpcError> {
        let profile = self.profile_of(id);
        let read = row_path(id, profile.as_deref());
        let path = format!("/api/sessions/{id}");
        for _ in 0..WRITE_ATTEMPTS {
            let Some(row) = self.dashboard_row(&read).await? else {
                return self.unstored(id, &flags);
            };
            let mut body = flags.clone();
            if let Some(profile) = &profile {
                body["profile"] = json!(profile);
            }
            body["request_id"] = json!(Uuid::new_v4().to_string());
            body["expected_revision"] = row["runtime_revision"].clone();
            body["expected_generation"] = row["runtime_generation"].clone();
            match self.dashboard_patch(&path, &body).await? {
                PatchAnswer::Done(_) => {
                    let Some(now) = self.dashboard_get(&read).await else {
                        return Ok(());
                    };
                    if let Some(row) = locked(&self.rows).get_mut(id) {
                        list::place(row, &now);
                    }
                    self.changed(id).await;
                    return Ok(());
                }
                PatchAnswer::Conflict => {}
                PatchAnswer::Refused(status) => {
                    return Err(RpcError::agent_failed(
                        format!("Hermes answered {status} to a session write"),
                        None,
                    ));
                }
            }
        }
        Err(RpcError::agent_failed(
            "Hermes kept moving the session under the write",
            None,
        ))
    }

    /// A dashboard REST write, logging in again once when the cookie has lapsed.
    async fn dashboard_patch(&self, path: &str, body: &Value) -> Result<PatchAnswer, RpcError> {
        let failed = |error: String| RpcError::agent_failed(error, None);
        for _ in 0..2 {
            let current = self.access_cookie().await?;
            match self
                .login
                .patch(path, &current, body)
                .await
                .map_err(|error| failed(format!("{error:#}")))?
            {
                PatchAnswer::Refused(401 | 403) => {
                    self.dashboard.forget(&current).await;
                }
                answer => return Ok(answer),
            }
        }
        Ok(PatchAnswer::Refused(401))
    }

    /// A write to a session with no stored row: a draft has nothing unread and nothing to pin.
    fn unstored(&self, id: &str, flags: &Value) -> Result<(), RpcError> {
        if !locked(&self.drafts).contains_key(id) {
            return Err(RpcError::unknown_session(id));
        }
        if flags["unread"] == false {
            return Ok(());
        }
        Err(RpcError::invalid_params(
            "Hermes stores a new chat at its first turn, so it can be pinned only after that",
        ))
    }

    /// A session's dashboard row; `None` when the dashboard holds none.
    async fn dashboard_row(&self, path: &str) -> Result<Option<Value>, RpcError> {
        match self.signed_in(hyper::Method::GET, path, None).await? {
            RouteAnswer::Done(row) => Ok(Some(row)),
            RouteAnswer::Failed(hyper::StatusCode::NOT_FOUND, _) => Ok(None),
            RouteAnswer::Failed(status, _) => Err(RpcError::agent_failed(
                format!("Hermes answered {status} to a session read"),
                None,
            )),
            RouteAnswer::Unauthorized => Err(RpcError::agent_failed(
                "the dashboard refused the session read after a fresh login",
                None,
            )),
        }
    }
}
