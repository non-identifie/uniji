//! A person moving a session in the list, or detaching a side chat from its parent. The protocol
//! specification's *Session setup* page, § Moving a session and § Detaching a side chat, states
//! the rules.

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

/// What a row says of a side chat still tied to its parent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SideChat {
    /// `_sh.uniji/session/detach` is served for it.
    pub detachable: bool,
}

/// `_sh.uniji/session/detach`'s params: the side chat to make a session of its own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DetachRequest {
    /// The side chat to detach.
    pub session_id: SessionId,
}

/// The answer to `_sh.uniji/session/detach`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DetachResponse {
    /// The session's id from now on, which may differ from the one asked.
    pub session_id: SessionId,
}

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
