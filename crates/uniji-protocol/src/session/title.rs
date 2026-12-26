//! `session/set_title`: a title given, or asked for. The protocol specification's *Session setup*
//! page states the rules.

use agent_client_protocol_schema::v2::SetSessionTitleRequest;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::SessionId;
use crate::initialize::Meta;
use crate::meta::{self, key};

/// The most characters `session/set_title` accepts, counted once the title is trimmed.
pub const TITLE_LIMIT: usize = 200;

/// What Uniji adds to `session/set_title`, under [`key::SESSION_SET_TITLE`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SessionSetTitleMeta {
    /// A title nobody chose, such as a hook's answer: it leaves a title a person
    /// gave in place. An agent naming its own session acts for the person and
    /// does not set it. Absent means false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated: Option<bool>,
    /// The value of `UNIJI_HOOK` in the hook sending the request. Present, the title is a
    /// hook's, and so a generated one, whatever else the request says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook: Option<String>,
    /// On a request for a title, answers the one generated and stores nothing. Absent means
    /// false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub propose: Option<bool>,
}

impl SessionSetTitleMeta {
    /// Whether the title leaves a person's in place.
    #[must_use]
    pub fn yields_to_a_person(&self) -> bool {
        self.generated == Some(true) || self.hook.is_some()
    }
}

/// `session/set_title` with no `title`: a request for one to be generated now. Served only
/// under [`key::GENERATE_TITLE`], and answered as a title set is. One marked
/// [`propose`](SessionSetTitleMeta::propose) stores nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GenerateTitleRequest {
    /// The session to title.
    pub session_id: SessionId,
    /// [`SessionSetTitleMeta`] under [`key::SESSION_SET_TITLE`].
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Meta>,
}

impl GenerateTitleRequest {
    /// A person's request, whose title replaces any.
    #[must_use]
    pub fn new(session_id: impl Into<SessionId>) -> Self {
        Self {
            session_id: session_id.into(),
            meta: None,
        }
    }

    /// Marks the request as nobody's choice, so its title leaves a person's in place.
    #[must_use]
    pub fn generated(self) -> Self {
        self.change(|held| held.generated = Some(true))
    }

    /// Marks the request as sent by the hook holding `token`.
    #[must_use]
    pub fn from_hook(self, token: String) -> Self {
        self.change(|held| held.hook = Some(token))
    }

    /// Asks for the title alone, leaving the session's as it is.
    #[must_use]
    pub fn proposed(self) -> Self {
        self.change(|held| held.propose = Some(true))
    }

    fn change(mut self, change: impl FnOnce(&mut SessionSetTitleMeta)) -> Self {
        meta::update(&mut self.meta, key::SESSION_SET_TITLE, change);
        self
    }

    /// What Uniji adds to the request.
    #[must_use]
    pub fn uniji(&self) -> SessionSetTitleMeta {
        meta::get(self.meta.as_ref(), key::SESSION_SET_TITLE).unwrap_or_default()
    }

    /// Whether `params` of a `session/set_title` ask for a title rather than give one. A
    /// `null` title does not: ACP's is required and non-null.
    #[must_use]
    pub fn is_asked_by(params: &serde_json::Value) -> bool {
        params
            .as_object()
            .is_some_and(|members| !members.contains_key("title"))
    }
}

/// Marks `request` as a generated title, which leaves a person's in place.
#[must_use]
pub fn generated_title(mut request: SetSessionTitleRequest) -> SetSessionTitleRequest {
    meta::update(
        &mut request.meta,
        key::SESSION_SET_TITLE,
        |held: &mut SessionSetTitleMeta| held.generated = Some(true),
    );
    request
}

/// Whether `request` is a generated title.
#[must_use]
pub fn is_generated_title(request: &SetSessionTitleRequest) -> bool {
    meta::get::<SessionSetTitleMeta>(request.meta.as_ref(), key::SESSION_SET_TITLE)
        .is_some_and(|held| held.yields_to_a_person())
}
