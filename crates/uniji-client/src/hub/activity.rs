//! The sessions active on one connection, with what resumes each on a server dialled again.

use std::collections::{HashMap, HashSet};

use serde_json::{Value, json};

use uniji_protocol::active::{self, ActiveSessions};
use uniji_protocol::method;

/// What a request asks of the connection's activity, kept until its server answers it.
#[derive(Debug)]
pub(super) struct Asked {
    method: String,
    session: Option<String>,
    resumes: Value,
}

impl Asked {
    /// `None` for a request whose answer changes no activity.
    pub(super) fn of(method: &str, params: Option<&Value>) -> Option<Self> {
        active::changes_activity(method).then(|| Self {
            method: method.to_string(),
            session: params.and_then(active::named).map(str::to_string),
            resumes: resuming(params),
        })
    }

    /// The session the server just made to answer this.
    pub(super) fn made<'a>(&self, result: &'a Value) -> Option<&'a str> {
        matches!(self.method.as_str(), method::NEW_SESSION | method::FORK)
            .then(|| active::named(result))
            .flatten()
    }
}

/// The params a `session/resume` repeats from the request that made the session active.
fn resuming(params: Option<&Value>) -> Value {
    let mut resumes = json!({});
    for member in ["mcpServers", "additionalDirectories", "systemPrompt"] {
        if let Some(value) = params.and_then(|params| params.get(member)) {
            resumes[member] = value.clone();
        }
    }
    resumes
}

#[derive(Debug, Default)]
pub(super) struct Activity {
    active: ActiveSessions,
    resumes: HashMap<String, Value>,
    /// The sessions a server dialled again refused to resume as archived, which the client still
    /// reads as active.
    owed: HashSet<String>,
}

impl Activity {
    /// Applies what `asked` did once answered with `result`, `None` when it was refused.
    pub(super) fn settle(&mut self, asked: Asked, result: Option<&Value>) {
        self.active
            .settle(&asked.method, asked.session.as_deref(), result);
        let Some(result) = result else { return };
        let session = match asked.method.as_str() {
            method::NEW_SESSION | method::FORK => asked.made(result).map(str::to_string),
            _ => asked.session,
        };
        let Some(session) = session else { return };
        self.owed.remove(&session);
        if self.active.holds(&session) {
            let mut resumes = asked.resumes;
            resumes["sessionId"] = json!(session);
            self.resumes.insert(session, resumes);
        } else {
            self.resumes.remove(&session);
        }
    }

    pub(super) fn end(&mut self, session: &str) {
        self.active.end(session);
        self.resumes.remove(session);
        self.owed.remove(session);
    }

    /// Keeps the resume of `session` owed, while the client still reads it as active.
    pub(super) fn owe(&mut self, session: String) {
        if self.resumes.contains_key(&session) {
            self.owed.insert(session);
        }
    }

    pub(super) fn owes(&self, session: &str) -> bool {
        self.owed.contains(session)
    }

    /// The params that resume `session` again, which is owed no more.
    pub(super) fn repeats(&mut self, session: &str) -> Option<Value> {
        self.owed.remove(session);
        self.resumes.get(session).cloned()
    }

    /// Each active session with the params that resume it.
    pub(super) fn resumes(&self) -> impl Iterator<Item = (&String, &Value)> {
        self.resumes.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fork_answered_with_no_session_leaves_the_sources_resume_params() {
        let mut activity = Activity::default();
        let answered = json!({});
        let resumed = json!({"sessionId": "s1", "mcpServers": ["a"]});
        let forked = json!({"sessionId": "s1", "mcpServers": ["b"]});
        for (verb, params) in [(method::RESUME, &resumed), (method::FORK, &forked)] {
            if let Some(asked) = Asked::of(verb, Some(params)) {
                activity.settle(asked, Some(&answered));
            }
        }

        let kept: Vec<_> = activity.resumes().map(|(_, resumes)| resumes).collect();
        assert_eq!(kept, [&resumed]);
    }
}
