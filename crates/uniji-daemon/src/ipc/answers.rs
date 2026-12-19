//! A client's answers to what an agent asked: a permission's option, an elicitation's form.

use std::sync::Arc;

use serde_json::Value;

use uniji_protocol::{
    RpcError,
    elicitation::{RespondElicitationRequest, RespondElicitationResponse},
    event::Event,
    permission::{PermissionAnswer, RespondPermissionRequest, RespondPermissionResponse},
};

use super::dispatch::encode_result;
use crate::permission::AnswerError;
use crate::session_view::publish_session_changed;
use crate::state::SharedState;

/// Resolves a pending elicitation with what a client answered, refusing —
/// never repairing — a response that does not fit the form.
pub(super) async fn respond_elicitation(
    params: RespondElicitationRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let elicitation_id = params.elicitation_id;
    let session_id = state
        .elicitations
        .respond(&elicitation_id.0, params.response, |resolved| {
            state.publish(Event::ElicitationResolved(resolved));
        })
        .map_err(|err| err.into_rpc(&elicitation_id.0))?;
    crate::needs_user_tool::clear(state, &session_id).await;
    publish_session_changed(state, &session_id).await;
    encode_result(&RespondElicitationResponse {})
}

/// Resolves a pending permission with the option a client picked, or as
/// `cancelled` when the client dismissed it.
///
/// Refuses three things and translates none. An id that is not pending — never
/// raised, or already answered by whoever won the race — is one error code for
/// both, because a client cannot act differently on them: either way the
/// correct handling is to dismiss the prompt. An option the agent never offered
/// is `invalid_params`, never nudged onto something nearby, because picking a
/// neighbour would be the daemon choosing an answer. An outcome other than
/// `selected` or `cancelled` is `invalid_params`. An answer
/// the agent could not be handed leaves the request pending.
pub(super) async fn respond_permission(
    params: RespondPermissionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let answer = params.answer()?;
    // Broadcast, not sent to the answerer: another client may have this request on screen,
    // and `allowed elsewhere` lets its prompt say what happened rather than vanish.
    let announce = |resolved| state.publish(Event::PermissionResolved(resolved));
    let resolved = match &answer {
        PermissionAnswer::Selected(option_id) => {
            state
                .permissions
                .answer(&params.permission_id, option_id, announce)
        }
        PermissionAnswer::Dismissed => state.permissions.dismiss(&params.permission_id, announce),
    };
    let session_id = resolved.map_err(|err| match err {
        AnswerError::NotPending(outcome) => {
            RpcError::unknown_permission(&params.permission_id, outcome.as_ref())
        }
        AnswerError::AgentGone => RpcError::unreachable(format!(
            "the agent that asked for permission {} is gone",
            params.permission_id
        )),
        AnswerError::UnknownOption { offered } => RpcError::invalid_params(format!(
            "option {:?} was not offered for permission {}; the agent offered {}",
            match &answer {
                PermissionAnswer::Selected(option_id) => option_id.as_str(),
                PermissionAnswer::Dismissed => "",
            },
            params.permission_id,
            offered.join(", "),
        )),
    })?;

    crate::needs_user_tool::clear(state, &session_id).await;
    // The row just moved off `Blocked` — back to `Working` if the agent kept
    // going, or `Idle` once the turn that asked has also ended.
    publish_session_changed(state, &session_id).await;
    encode_result(&RespondPermissionResponse {})
}
