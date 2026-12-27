//! A person moving a session in the list. The protocol specification's *Session setup* page,
//! § Moving a session, states the rules.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{Nullable, SessionId};

/// `_sh.uniji/session/set_parent`'s params: the session a person puts another one under in the
/// list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SetParentRequest {
    /// The session to move, with every session under it.
    pub session_id: SessionId,
    /// The session to put it under, or `null` for the top level. Required, so a request that
    /// leaves it out moves nothing.
    #[serde(deserialize_with = "Option::deserialize")]
    #[schemars(with = "Nullable<SessionId>")]
    pub parent: Option<SessionId>,
}

/// The answer to `_sh.uniji/session/set_parent`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SetParentResponse {}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_set_parent_names_its_parent_or_null() {
        let read = |wire| serde_json::from_value::<SetParentRequest>(wire);

        assert!(read(json!({"sessionId": "s"})).is_err());
        let top = json!({"sessionId": "s", "parent": null});
        let request = read(top.clone()).expect("null is the top level");
        assert_eq!(request.parent, None);
        assert_eq!(serde_json::to_value(request).expect("serializes"), top);
    }
}
