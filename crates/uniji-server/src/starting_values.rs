//! The starting values `session/new`, `session/resume` and `session/fork` take, under ACP's
//! initial-value rules: the protocol specification's *Session config options* page,
//! § Starting values.

use std::collections::HashSet;

use uniji_protocol::envelope::RpcError;
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionConfigKind, SessionConfigOption, SessionConfigOptionValue,
};

/// The `INVALID_PARAMS` refusal of two entries naming one option, which ACP fails whole. A
/// malformed entry never decodes, and a custom `type` passes, since it is relayed as a set
/// relays it; what the agent will not take is ignored where it is applied.
///
/// # Errors
///
/// `INVALID_PARAMS` (-32602), naming the entry.
pub fn check(values: &[InitialSessionConfigOption]) -> Result<(), RpcError> {
    let mut named = HashSet::new();
    for value in values {
        let config_id = &*value.config_id.0;
        if !named.insert(config_id) {
            return Err(RpcError::invalid_params(format!(
                "configOptions names {config_id} twice"
            )));
        }
    }
    Ok(())
}

/// Whether `options` declares `value`'s option with `value`'s type. ACP ignores a value that
/// does not, which a server whose setter reads only the raw value must skip itself.
#[must_use]
pub fn fits(options: &[SessionConfigOption], value: &InitialSessionConfigOption) -> bool {
    options
        .iter()
        .find(|option| option.config_id == value.config_id)
        .is_some_and(|option| match (&option.kind, &value.value) {
            (SessionConfigKind::Select(_), SessionConfigOptionValue::Id { .. })
            | (SessionConfigKind::Boolean(_), SessionConfigOptionValue::Boolean { .. }) => true,
            (SessionConfigKind::Other(kind), SessionConfigOptionValue::Other(other)) => {
                kind.type_ == other.type_
            }
            _ => false,
        })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use serde_json::{Value, json};
    use uniji_protocol::error_code;

    use super::*;

    fn checked(values: Value) -> Result<(), RpcError> {
        let values: Vec<InitialSessionConfigOption> =
            serde_json::from_value(values).expect("decodes");
        check(&values)
    }

    fn refused(result: Result<(), RpcError>) -> bool {
        result.is_err_and(|error| error.code == error_code::INVALID_PARAMS)
    }

    #[test]
    fn two_entries_naming_one_option_are_refused() {
        assert!(refused(checked(json!([
            {"configId": "model", "type": "id", "value": "fast"},
            {"configId": "model", "type": "id", "value": "slow"},
        ]))));
    }

    #[test]
    fn only_a_declared_option_of_the_same_type_fits() {
        let options = [
            SessionConfigOption::select(
                "mode",
                "Mode",
                "normal",
                Vec::<uniji_protocol::session_options::SessionConfigSelectOption>::new(),
            ),
            SessionConfigOption::boolean("fast", "Fast", false),
        ];
        let value = |values: Value| -> InitialSessionConfigOption {
            serde_json::from_value(values).expect("decodes")
        };
        assert!(fits(
            &options,
            &value(json!({"configId": "mode", "type": "id", "value": "plan"}))
        ));
        assert!(fits(
            &options,
            &value(json!({"configId": "fast", "type": "boolean", "value": true}))
        ));
        assert!(!fits(
            &options,
            &value(json!({"configId": "mode", "type": "_example", "value": "plan"}))
        ));
        assert!(!fits(
            &options,
            &value(json!({"configId": "fast", "type": "id", "value": "on"}))
        ));
        assert!(!fits(
            &options,
            &value(json!({"configId": "other", "type": "id", "value": "x"}))
        ));
    }

    #[test]
    fn distinct_entries_and_a_custom_type_pass() {
        assert!(
            checked(json!([
                {"configId": "model", "type": "id", "value": "fast"},
                {"configId": "fast", "type": "boolean", "value": true},
                {"configId": "budget", "type": "_example_slider", "value": 42},
            ]))
            .is_ok()
        );
    }
}
