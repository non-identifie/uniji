//! The agent a request names, among those a server offers.

use uniji_protocol::envelope::RpcError;

/// The one of `agents` that `name_of` calls `name`. A
/// [`Backend`](crate::backend::Backend) asks it before it has what it fronts start anything.
///
/// # Errors
///
/// [`RpcError::unknown_agent`], listing the names offered, when none is called that.
pub fn offered<'a, T>(
    agents: &'a [T],
    name: &str,
    name_of: impl Fn(&T) -> String,
) -> Result<&'a T, RpcError> {
    agents
        .iter()
        .find(|agent| name_of(agent) == name)
        .ok_or_else(|| {
            let available: Vec<String> = agents.iter().map(name_of).collect();
            let message = format!("unknown agent {name}; available: {}", available.join(", "));
            RpcError::unknown_agent(name, message, Some(&available))
        })
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use uniji_protocol::envelope::error_code;

    use super::*;

    #[test]
    fn a_name_offered_answers_its_agent() {
        let agents = [("claude", 1), ("codex", 2)];
        let found = offered(&agents, "codex", |agent| agent.0.to_string());
        assert_eq!(found.expect("offered"), &("codex", 2));
    }

    #[test]
    fn a_name_not_offered_is_refused_with_those_that_are() {
        let refused =
            offered(&["claude", "codex"], "nope", ToString::to_string).expect_err("refused");
        assert_eq!(refused.code, error_code::INVALID_PARAMS);
        assert_eq!(
            refused.data,
            Some(
                json!({"reason": "unknownAgent", "name": "nope", "available": ["claude", "codex"]})
            )
        );
    }
}
