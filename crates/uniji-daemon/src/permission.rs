//! The permission [`Kind`]: an agent asking to run a tool.
//!
//! **The daemon never chooses a permission answer.** An answer is an option the agent
//! offered, checked against what it offered and refused otherwise; the registry selects
//! nothing itself.

use uniji_protocol::entry::{EntryBody, PermissionBody, v2};
use uniji_protocol::{
    event::Event,
    permission::{PermissionRequestedNotification, PermissionResolvedNotification},
    session::SessionId,
};

use crate::asks::{Asks, Kind, Registry};

/// What the agent asked, as ACP v2 says it: everything
/// [`PermissionRequestedNotification`] carries but the ids the registry mints.
/// `Default` is the adapter that told us nothing.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RequestedPermission {
    /// What the agent says it wants to do.
    pub title: String,
    /// More detail on the request, when the agent gave any.
    pub description: Option<String>,
    /// What the request is about, when the agent named it.
    pub subject: Option<v2::RequestPermissionSubject>,
    /// The answers the agent will accept.
    pub options: Vec<v2::PermissionOption>,
    /// The agent's own `_meta`, passed through.
    pub meta: Option<v2::Meta>,
    /// The shell command the request's call would run, where its `rawInput` says. For the push
    /// alone: the daemon drops a call's `rawInput` from the rest of the wire.
    pub command: Option<String>,
}

/// An agent asking to run a tool, answered with an option it offered.
#[derive(Debug)]
pub struct Permission;

impl Kind for Permission {
    type Asked = RequestedPermission;
    type Params = PermissionRequestedNotification;
    type Unsent = Option<String>;
    type Answer = v2::RequestPermissionOutcome;
    type Resolved = PermissionResolvedNotification;
    /// The option ids the agent did offer.
    type Refusal = Vec<String>;
    type Body = PermissionBody;
    const PREFIX: &'static str = "perm";

    fn of(asks: &Asks) -> &Registry<Self> {
        &asks.permissions
    }

    fn params(id: String, session_id: SessionId, asked: RequestedPermission) -> Self::Params {
        PermissionRequestedNotification {
            session_id,
            permission_id: id,
            title: asked.title,
            description: asked.description,
            subject: asked.subject,
            options: asked.options,
            meta: asked.meta,
        }
    }

    fn unsent(asked: &RequestedPermission) -> Option<String> {
        asked.command.clone()
    }

    fn id(params: &Self::Params) -> String {
        params.permission_id.clone()
    }

    fn session(params: &Self::Params) -> &SessionId {
        &params.session_id
    }

    fn on(params: &Self::Params, session_id: &str) -> Self::Params {
        PermissionRequestedNotification {
            session_id: session_id.to_string(),
            ..params.clone()
        }
    }

    fn resolved(params: &Self::Params, session_id: &str, answer: &Self::Answer) -> Self::Resolved {
        PermissionResolvedNotification {
            session_id: session_id.to_string(),
            permission_id: params.permission_id.clone(),
            outcome: answer.clone(),
        }
    }

    fn check(params: &Self::Params, answer: &Self::Answer) -> Result<(), Vec<String>> {
        let v2::RequestPermissionOutcome::Selected(picked) = answer else {
            return Ok(());
        };
        let offered = &params.options;
        if offered
            .iter()
            .any(|option| option.option_id == picked.option_id)
        {
            return Ok(());
        }
        Err(offered
            .iter()
            .map(|option| option.option_id.to_string())
            .collect())
    }

    fn cancelled() -> Self::Answer {
        uniji_server::permission::cancelled()
    }

    fn requested_event(params: Self::Params) -> Event {
        Event::PermissionRequested(params)
    }

    fn resolved_event(resolved: Self::Resolved) -> Event {
        Event::PermissionResolved(resolved)
    }

    fn decided(pending: PermissionBody, answer: Self::Answer) -> EntryBody {
        EntryBody::Permission(PermissionBody {
            outcome: Some(answer),
            decided_at: Some(crate::session_file::now_ms()),
            ..pending
        })
    }
}

#[cfg(test)]
mod tests {
    use uniji_server::permission::{cancelled, selected};

    use super::*;
    use crate::asks::{AnswerError, AskScope};

    /// The daemon does not translate, substitute, or fall back to something allow-shaped —
    /// that would be the daemon choosing an answer.
    #[tokio::test]
    async fn an_option_the_agent_never_offered_is_refused_and_leaves_it_pending() {
        let registry = Registry::<Permission>::default();
        let (params, receiver) = registry.register(
            None,
            "s1".to_string(),
            RequestedPermission {
                options: vec![
                    v2::PermissionOption::new(
                        "allow",
                        "Allow",
                        v2::PermissionOptionKind::AllowOnce,
                    ),
                    v2::PermissionOption::new(
                        "reject",
                        "Reject",
                        v2::PermissionOptionKind::RejectOnce,
                    ),
                ],
                ..RequestedPermission::default()
            },
            AskScope::Turn,
            |_| Ok(()),
        );
        let id = params.permission_id;

        assert_eq!(
            registry.answer(&id, selected("allow_always"), |_| {}),
            Err(AnswerError::Refused(vec![
                "allow".to_string(),
                "reject".to_string()
            ]))
        );
        assert!(
            !registry.pending_for("s1").is_empty(),
            "a refused answer must not strand the request"
        );
        assert!(registry.answer(&id, cancelled(), |_| {}).is_ok());
        assert_eq!(receiver.await.expect("still open"), cancelled());
    }
}
