//! The agent's ACP codes a client acts on as they are, so a refusal keeps them rather than
//! becoming `agentFailed`: docs/protocol/errors.md § ACP's codes.

use uniji_protocol::RpcError;
use uniji_protocol::error_code::{AUTH_REQUIRED, OVERLOADED};

pub(crate) fn relayed(error: &agent_client_protocol::Error) -> Option<RpcError> {
    let code = code_of(error);
    [AUTH_REQUIRED, OVERLOADED]
        .contains(&code)
        .then(|| RpcError::new(code, error.message.clone()))
}

/// [`relayed`] for an error an `anyhow` chain carries at its top.
pub(crate) fn relayed_from(error: &anyhow::Error) -> Option<RpcError> {
    error
        .downcast_ref::<agent_client_protocol::Error>()
        .and_then(relayed)
}

/// A later attempt can succeed, so nothing the agent holds is given up for it.
pub(crate) fn is_overload(error: &agent_client_protocol::Error) -> bool {
    code_of(error) == OVERLOADED
}

fn code_of(error: &agent_client_protocol::Error) -> i64 {
    i64::from(i32::from(error.code))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_login_and_an_overload_keep_their_code_and_message_and_nothing_else_does() {
        let overloaded =
            agent_client_protocol::Error::new(-32004, "Overloaded").data("raw payload");
        let relayed_overload = relayed(&overloaded).expect("an overload is relayed");
        assert_eq!(relayed_overload.code, OVERLOADED);
        assert_eq!(relayed_overload.message, "Overloaded");
        assert_eq!(
            relayed(&agent_client_protocol::Error::auth_required()).map(|error| error.code),
            Some(AUTH_REQUIRED)
        );
        assert!(relayed(&agent_client_protocol::Error::internal_error()).is_none());
    }
}
