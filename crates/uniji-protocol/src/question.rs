//! The questions a server asks a client: ACP's `session/request_permission` and
//! `elicitation/create`, sent to every connection where the question's session is active. The
//! protocol specification's *Permissions* and *Elicitation* pages state the rules.

use agent_client_protocol_schema::v2;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::RpcError;
use crate::elicitation::{
    CreateElicitationResponse, ElicitationId, ElicitationRequestedNotification, Meta,
    RespondElicitationRequest,
};
use crate::meta::key;
use crate::permission::{PermissionId, PermissionRequestedNotification, RespondPermissionRequest};

/// ACP's request for a permission, from the server to a client.
pub const REQUEST_PERMISSION: &str = "session/request_permission";
/// ACP's request for a form, from the server to a client.
pub const CREATE_ELICITATION: &str = "elicitation/create";
/// ACP's request cancellation: a client withdraws a queued `session/prompt`, and the server a
/// question that resolved. ACP's protocol-level notification, outside both method tables.
pub const CANCEL_REQUEST: &str = "$/cancel_request";

/// What `_meta["sh.uniji/permission"]` carries on a `session/request_permission`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PermissionRequestMeta {
    /// The id its transcript entry, its push and `_sh.uniji/permission/respond` name.
    pub permission_id: PermissionId,
}

/// What `_meta["sh.uniji/elicitation"]` carries on an `elicitation/create`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ElicitationRequestMeta {
    /// The id its transcript entry, its push and `_sh.uniji/elicitation/respond` name.
    pub elicitation_id: ElicitationId,
    /// Advisory: when the agent stops waiting, in epoch milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at: Option<u64>,
}

fn with_key(meta: Option<&Meta>, name: &str, value: Value) -> Meta {
    let mut meta = meta.cloned().unwrap_or_default();
    meta.insert(name.to_string(), value);
    meta
}

/// ACP's `session/request_permission` params for `raised`: Uniji's session, and the server's
/// `permissionId` under `_meta["sh.uniji/permission"]`.
#[must_use]
pub fn permission_request(
    raised: &PermissionRequestedNotification,
) -> v2::RequestPermissionRequest {
    let ours = json!(PermissionRequestMeta {
        permission_id: raised.permission_id.clone(),
    });
    v2::RequestPermissionRequest::new(
        raised.session_id.clone(),
        raised.title.clone(),
        raised.options.clone(),
    )
    .description(raised.description.clone())
    .subject(raised.subject.clone())
    .meta(with_key(raised.meta.as_ref(), key::PERMISSION, ours))
}

/// ACP's session-scoped form `elicitation/create` params for `raised`: Uniji's session, and the
/// server's `elicitationId` and `deadlineAt` under `_meta["sh.uniji/elicitation"]`.
#[must_use]
pub fn elicitation_request(
    raised: &ElicitationRequestedNotification,
) -> v2::CreateElicitationRequest {
    let ours = json!(ElicitationRequestMeta {
        elicitation_id: raised.elicitation_id.clone(),
        deadline_at: raised.deadline_at,
    });
    let scope = v2::ElicitationSessionScope::new(raised.session_id.clone())
        .tool_call_id(raised.tool_call_id.clone().map(v2::ToolCallId::from));
    let form = v2::ElicitationFormMode::new(scope, raised.requested_schema.clone());
    v2::CreateElicitationRequest::new(form, raised.message.clone()).meta(with_key(
        raised.meta.as_ref(),
        key::ELICITATION,
        ours,
    ))
}

/// The `permissionId` a `session/request_permission`'s `_meta` names.
#[must_use]
pub fn permission_id(request: &v2::RequestPermissionRequest) -> Option<PermissionId> {
    let ours = request.meta.as_ref()?.get(key::PERMISSION)?.clone();
    serde_json::from_value::<PermissionRequestMeta>(ours)
        .ok()
        .map(|ours| ours.permission_id)
}

/// The `elicitationId` an `elicitation/create`'s `_meta` names.
#[must_use]
pub fn elicitation_id(request: &v2::CreateElicitationRequest) -> Option<ElicitationId> {
    let ours = request.meta.as_ref()?.get(key::ELICITATION)?.clone();
    serde_json::from_value::<ElicitationRequestMeta>(ours)
        .ok()
        .map(|ours| ours.elicitation_id)
}

/// One question raised to a connection, by the server's id for it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Question {
    /// A permission, by its `permissionId`.
    Permission(PermissionId),
    /// An elicitation, by its `elicitationId`.
    Elicitation(ElicitationId),
}

/// A client's response to one question, as the respond method it stands for.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Answer {
    /// Served as `_sh.uniji/permission/respond` would be.
    Permission(RespondPermissionRequest),
    /// Served as `_sh.uniji/elicitation/respond` would be.
    Elicitation(RespondElicitationRequest),
}

impl Question {
    /// The answer `result`, a client's response to this question's request, carries.
    ///
    /// # Errors
    ///
    /// `invalid_params` for a result that is not the question's ACP response.
    pub fn answer(&self, result: Value) -> Result<Answer, RpcError> {
        let refused = |error: serde_json::Error| RpcError::invalid_params(error.to_string());
        match self {
            Self::Permission(permission_id) => {
                let response: v2::RequestPermissionResponse =
                    serde_json::from_value(result).map_err(refused)?;
                Ok(Answer::Permission(RespondPermissionRequest {
                    permission_id: permission_id.clone(),
                    outcome: response.outcome,
                }))
            }
            Self::Elicitation(elicitation_id) => {
                let response: CreateElicitationResponse =
                    serde_json::from_value(result).map_err(refused)?;
                Ok(Answer::Elicitation(RespondElicitationRequest {
                    elicitation_id: elicitation_id.clone(),
                    response,
                }))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::Map;

    use super::*;

    fn permission() -> PermissionRequestedNotification {
        PermissionRequestedNotification {
            session_id: "s1".into(),
            permission_id: "perm-7".into(),
            title: "Write src/main.rs".into(),
            description: None,
            subject: None,
            options: vec![v2::PermissionOption::new(
                "allow",
                "Allow",
                v2::PermissionOptionKind::AllowOnce,
            )],
            meta: Some(Map::from_iter([("agent".to_string(), json!(1))])),
        }
    }

    #[test]
    fn a_permission_request_is_acps_with_the_id_under_meta() {
        let request = permission_request(&permission());
        let wire = serde_json::to_value(&request).expect("encodes");
        assert_eq!(wire["sessionId"], "s1");
        assert!(wire.get("permissionId").is_none());
        assert_eq!(
            wire["_meta"],
            json!({"agent": 1, "sh.uniji/permission": {"permissionId": "perm-7"}})
        );
        let acp: v2::RequestPermissionRequest =
            serde_json::from_value(wire).expect("decodes as ACP's request");
        assert_eq!(acp.options.len(), 1);
        assert_eq!(permission_id(&request).as_deref(), Some("perm-7"));
    }

    #[test]
    fn a_response_answers_as_the_respond_method_would() {
        let question = Question::Permission("perm-7".into());
        let answer = question
            .answer(json!({"outcome": {"outcome": "selected", "optionId": "allow"}}))
            .expect("decodes");
        let Answer::Permission(respond) = answer else {
            panic!("a permission's answer")
        };
        assert_eq!(respond.permission_id, "perm-7");
        assert!(question.answer(json!({"nope": true})).is_err());

        let elicitation = Question::Elicitation("e1".into());
        let Ok(Answer::Elicitation(respond)) = elicitation.answer(json!({"action": "decline"}))
        else {
            panic!("an elicitation's answer")
        };
        assert_eq!(respond.elicitation_id, "e1".into());
    }
}
