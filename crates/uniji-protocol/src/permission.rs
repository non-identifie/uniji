//! Permissions: what an agent asks a person to allow, held for a client to answer.
//!
//! The protocol specification's *Permissions* page states the rules.

use agent_client_protocol_schema::v2;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::RpcError;
use crate::elicitation::Meta;
use crate::session::SessionId;

/// Identifies one permission request, and is never the agent's tool call id. The protocol
/// specification's *Permissions* page, § A question's id, states the rule.
pub type PermissionId = String;

/// A permission an agent asks for: ACP v2's `session/request_permission` params with the server's
/// ids, in the shape the `_sh.uniji/permission` entry records.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PermissionRequestedNotification {
    /// The session whose turn is waiting.
    pub session_id: SessionId,
    /// The server's id for this request, which an answer names.
    pub permission_id: PermissionId,
    /// What the agent asks to do, in one line.
    pub title: String,
    /// More on what the agent asks, when it said more.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// What the request is about: a tool call, or a change it would make.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<v2::RequestPermissionSubject>,
    /// The options the agent offers, in its order.
    pub options: Vec<v2::PermissionOption>,
    /// The agent's own `_meta` on the request, relayed.
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Meta>,
}

/// Whether picking an option of this kind lets the tool run. A kind this build
/// does not know is never allow-shaped.
#[must_use]
pub fn permission_allows(kind: &v2::PermissionOptionKind) -> bool {
    matches!(
        kind,
        v2::PermissionOptionKind::AllowOnce | v2::PermissionOptionKind::AllowAlways
    )
}

/// Answer one pending permission. No `sessionId`: the permission id alone names the request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RespondPermissionRequest {
    /// The permission answered.
    pub permission_id: PermissionId,
    /// The option picked, or `cancelled` to dismiss the request.
    pub outcome: v2::RequestPermissionOutcome,
}

/// What a client's answer to one permission says.
#[derive(Debug, Clone, PartialEq, Eq)]
// Each server must decide what every answer means to its agent, so a new one must break them.
#[allow(clippy::exhaustive_enums)]
pub enum PermissionAnswer {
    /// The option picked.
    Selected(String),
    /// ACP's `cancelled`: the person dismissed this request alone.
    Dismissed,
}

impl RespondPermissionRequest {
    /// What the answer says.
    ///
    /// # Errors
    ///
    /// `invalid_params` for an outcome other than `selected` or `cancelled`.
    pub fn answer(&self) -> Result<PermissionAnswer, RpcError> {
        match &self.outcome {
            v2::RequestPermissionOutcome::Selected(selected) => {
                Ok(PermissionAnswer::Selected(selected.option_id.to_string()))
            }
            v2::RequestPermissionOutcome::Cancelled(_) => Ok(PermissionAnswer::Dismissed),
            _ => Err(RpcError::invalid_params(format!(
                "permission {} can only be answered with a selected option or cancelled",
                self.permission_id
            ))),
        }
    }

    /// For a backend whose agent takes nothing but one of the options it offered.
    ///
    /// # Errors
    ///
    /// `invalid_params` for any outcome other than `selected`.
    pub fn selected_option(&self) -> Result<String, RpcError> {
        match self.answer()? {
            PermissionAnswer::Selected(option_id) => Ok(option_id),
            PermissionAnswer::Dismissed => Err(RpcError::invalid_params(format!(
                "permission {} cannot be dismissed here: its agent takes only one of the options \
                 it offered; pick one, or cancel the turn",
                self.permission_id
            ))),
        }
    }
}

/// The empty result of answering a permission.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RespondPermissionResponse {}

/// A pending permission ended: answered here or elsewhere, or resolved without an answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PermissionResolvedNotification {
    /// The session the permission belonged to.
    pub session_id: SessionId,
    /// The permission that ended.
    pub permission_id: PermissionId,
    /// What it resolved with: the option chosen, or `cancelled` when there is none to read.
    pub outcome: v2::RequestPermissionOutcome,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn option(id: &str, name: &str, kind: v2::PermissionOptionKind) -> v2::PermissionOption {
        v2::PermissionOption::new(id, name, kind)
    }

    fn allow_once() -> v2::PermissionOption {
        option("allow", "Allow", v2::PermissionOptionKind::AllowOnce)
    }

    fn bare_request() -> PermissionRequestedNotification {
        PermissionRequestedNotification {
            session_id: "abc".to_string(),
            permission_id: "p1".to_string(),
            title: "Permission".to_string(),
            description: None,
            subject: None,
            options: vec![allow_once()],
            meta: None,
        }
    }

    /// `_sh.uniji/permission/requested` relays `_meta` as the agent sent it.
    #[test]
    fn a_permission_request_carries_its_meta() {
        let meta = json!({"vendor": {"trace": "t-1"}});
        let params = PermissionRequestedNotification {
            meta: meta.as_object().cloned(),
            ..bare_request()
        };
        let wire = serde_json::to_value(&params).expect("serializes");
        assert_eq!(wire["_meta"], meta);
        let back: PermissionRequestedNotification = serde_json::from_value(wire).expect("decodes");
        assert_eq!(back, params);
    }

    /// `_sh.uniji/permission/requested` is ACP v2's request with Uniji's ids, every
    /// member camelCase.
    #[test]
    fn permission_requested_is_acp_v2_request_with_uniji_ids() {
        let call = serde_json::from_value::<v2::ToolCallUpdate>(json!({
            "toolCallId": "call_2", "kind": "edit",
            "locations": [{"path": "/repo/src/main.rs"}], "content": [],
        }))
        .expect("a tool call");
        let params = serde_json::to_value(PermissionRequestedNotification {
            session_id: "s".to_string(),
            permission_id: "perm-7".to_string(),
            title: "Write src/main.rs".to_string(),
            description: None,
            subject: Some(v2::RequestPermissionSubject::from(call)),
            options: vec![
                allow_once(),
                option(
                    "always",
                    "Always allow",
                    v2::PermissionOptionKind::AllowAlways,
                ),
            ],
            meta: None,
        })
        .expect("serializes");

        assert_eq!(
            params,
            json!({
                "sessionId": "s",
                "permissionId": "perm-7",
                "title": "Write src/main.rs",
                "subject": {"type": "tool_call", "toolCall": {
                    "toolCallId": "call_2", "kind": "edit",
                    "locations": [{"path": "/repo/src/main.rs"}], "content": [],
                }},
                "options": [
                    {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                    {"optionId": "always", "name": "Always allow", "kind": "allow_always"},
                ],
            })
        );
    }

    /// A kind or an outcome ACP adds later decodes rather than failing the
    /// whole notification, and the kind is never allow-shaped.
    #[test]
    fn an_unknown_kind_and_outcome_decode() {
        let option: v2::PermissionOption =
            serde_json::from_value(json!({"optionId": "x", "name": "X", "kind": "_later"}))
                .expect("an open kind");
        assert_eq!(
            option.kind,
            v2::PermissionOptionKind::Other("_later".to_string())
        );
        assert!(!permission_allows(&option.kind));
        assert!(permission_allows(&v2::PermissionOptionKind::AllowAlways));

        let resolved: PermissionResolvedNotification = serde_json::from_value(json!({
            "sessionId": "s", "permissionId": "p1", "outcome": {"outcome": "_later"},
        }))
        .expect("an open outcome");
        assert!(matches!(
            resolved.outcome,
            v2::RequestPermissionOutcome::Other(_)
        ));
    }

    /// An adapter may describe nothing: `description` and `subject` go absent,
    /// and a client has to render that case.
    #[test]
    fn a_request_with_no_subject_carries_no_subject_key() {
        let params = serde_json::to_value(bare_request()).expect("serializes");

        assert_eq!(
            params,
            json!({
                "sessionId": "abc",
                "permissionId": "p1",
                "title": "Permission",
                "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}],
            })
        );
    }

    #[test]
    fn a_resolution_carries_acps_outcome() {
        let selected = serde_json::to_value(PermissionResolvedNotification {
            session_id: "abc".to_string(),
            permission_id: "p1".to_string(),
            outcome: v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new(
                "allow",
            )),
        })
        .expect("serializes");
        assert_eq!(
            selected,
            json!({"sessionId": "abc", "permissionId": "p1",
                   "outcome": {"outcome": "selected", "optionId": "allow"}})
        );

        let cancelled = serde_json::to_value(v2::RequestPermissionOutcome::Cancelled(
            v2::CancelledPermissionOutcome::new(),
        ))
        .expect("serializes");
        assert_eq!(cancelled, json!({"outcome": "cancelled"}));
    }

    fn respond(outcome: &serde_json::Value) -> RespondPermissionRequest {
        serde_json::from_value(json!({"permissionId": "p1", "outcome": outcome})).expect("decodes")
    }

    #[test]
    fn a_selected_or_cancelled_outcome_answers() {
        assert_eq!(
            respond(&json!({"outcome": "selected", "optionId": "allow"})).answer(),
            Ok(PermissionAnswer::Selected("allow".to_string()))
        );
        assert_eq!(
            respond(&json!({"outcome": "cancelled"})).answer(),
            Ok(PermissionAnswer::Dismissed)
        );
        let refused = respond(&json!({"outcome": "_later"}))
            .answer()
            .expect_err("not an answer");
        assert_eq!(refused.code, crate::error_code::INVALID_PARAMS);
    }

    #[test]
    fn only_a_selected_outcome_is_an_option() {
        for outcome in [
            json!({"outcome": "cancelled"}),
            json!({"outcome": "_later"}),
        ] {
            let refused = respond(&outcome)
                .selected_option()
                .expect_err("not an option");
            assert_eq!(refused.code, crate::error_code::INVALID_PARAMS);
        }
        assert_eq!(
            respond(&json!({"outcome": "selected", "optionId": "allow"})).selected_option(),
            Ok("allow".to_string())
        );
    }
}
