//! The questions one connection is asked as ACP requests: one `session/request_permission` or
//! `elicitation/create` per question pending in a session active on it, withdrawn with
//! `$/cancel_request` once the question resolves or its session leaves the connection. The
//! protocol specification's *Permissions* page, § Asking every connection.

use std::collections::HashMap;

use serde_json::{Value, json};
use tokio::sync::oneshot;
use uniji_protocol::active::ActiveSessions;
use uniji_protocol::elicitation::{
    CreateElicitationResponse, ElicitationId, ElicitationRequestedNotification, RaisedMode,
    validate_page,
};
use uniji_protocol::entry::v2;
use uniji_protocol::envelope::{Envelope, RequestId, ResponsePayload};
use uniji_protocol::event::Event;
use uniji_protocol::permission::PermissionRequestedNotification;
use uniji_protocol::question::{self, Answer, Question};
use uniji_protocol::{IndexMap, RpcError};

/// What a session holds pending, as `_sh.uniji/session/open` lists it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Pending {
    /// Its pending permissions, oldest first.
    pub permissions: Vec<PermissionRequestedNotification>,
    /// Its pending elicitations, oldest first.
    pub elicitations: Vec<ElicitationRequestedNotification>,
}

/// Question frames kept back while a set-up holds events, so a request or a withdrawal never
/// overtakes the push it follows; they go, in order, once nothing is held.
#[derive(Debug, Default)]
pub struct Behind(Vec<Envelope>);

impl Behind {
    /// What of `asking` goes now: nothing while an event is held or earlier frames wait.
    pub fn after(&mut self, asking: Vec<Envelope>, holding: bool) -> Vec<Envelope> {
        if holding || !self.0.is_empty() {
            self.0.extend(asking);
            return Vec::new();
        }
        asking
    }

    /// The frames kept back, once nothing is held.
    pub fn released(&mut self, holding: bool) -> Vec<Envelope> {
        if holding {
            return Vec::new();
        }
        std::mem::take(&mut self.0)
    }
}

#[derive(Debug)]
struct Open {
    asker: Asker,
    question: Question,
}

#[derive(Debug)]
enum Asker {
    Session(String),
    /// A request of the connection's own, whose answer goes back to it alone.
    Request(RequestId, oneshot::Sender<CreateElicitationResponse>),
}

/// The requests one connection has been sent and not had answered or withdrawn. Their ids are
/// strings, so a client matching its own numbered requests' replies by id alone never takes one.
#[derive(Debug, Default)]
pub struct Asked {
    last_id: i64,
    open: IndexMap<RequestId, Open>,
    forms: bool,
    urls: bool,
    withholds_permissions: bool,
    pages: std::collections::HashSet<ElicitationId>,
    request_pages: HashMap<ElicitationId, RequestId>,
}

impl Asked {
    /// What `event` owes the connection: a request for a question raised in a session active on
    /// it, and a `$/cancel_request` for each request of a question that resolved.
    pub fn follow(&mut self, event: &Event, active: &ActiveSessions) -> Vec<Envelope> {
        match event {
            Event::PermissionRequested(raised) if active.holds(&raised.session_id) => {
                self.ask_permission(raised).into_iter().collect()
            }
            Event::ElicitationRequested(raised) if active.holds(&raised.session_id) => {
                self.ask_elicitation(raised).into_iter().collect()
            }
            Event::PermissionResolved(resolved) => self.withdraw(|open| {
                open.question == Question::Permission(resolved.permission_id.clone())
            }),
            Event::ElicitationResolved(resolved) => self.withdraw(|open| {
                open.question == Question::Elicitation(resolved.elicitation_id.clone())
            }),
            Event::ElicitationComplete(completed)
                if self.pages.remove(&completed.elicitation_id) =>
            {
                done_with(&completed.elicitation_id).into_iter().collect()
            }
            _ => Vec::new(),
        }
    }

    /// The requests a session that became active on the connection owes it: one per question it
    /// holds pending.
    pub fn activated(&mut self, pending: &Pending) -> Vec<Envelope> {
        let permissions = pending
            .permissions
            .iter()
            .filter_map(|raised| self.ask_permission(raised));
        let mut asked: Vec<Envelope> = permissions.collect();
        for raised in &pending.elicitations {
            asked.extend(self.ask_elicitation(raised));
        }
        asked
    }

    /// Whether the client shows forms, as its `initialize` declared: only then is it asked a
    /// form elicitation.
    pub fn shows_forms(&mut self, forms: bool) {
        self.forms = forms;
    }

    /// Whether the client opens pages, as its `initialize` declared: only then is it asked a URL
    /// elicitation.
    pub fn shows_urls(&mut self, urls: bool) {
        self.urls = urls;
    }

    /// Whether the connection may not answer a permission, so is asked none.
    pub fn withhold_permissions(&mut self, withheld: bool) {
        self.withholds_permissions = withheld;
    }

    /// The withdrawals a session no longer active on the connection owes it.
    pub fn deactivated(&mut self, session_id: &str) -> Vec<Envelope> {
        self.withdraw(|open| matches!(&open.asker, Asker::Session(id) if id == session_id))
    }

    /// The request that asks the client to open `page` for `asker`, one of its own requests.
    /// `None` when it opens none.
    pub(crate) fn ask_page(
        &mut self,
        asker: &RequestId,
        elicitation_id: &ElicitationId,
        page: &v2::CreateElicitationRequest,
        answer: oneshot::Sender<CreateElicitationResponse>,
    ) -> Option<Envelope> {
        if !self.urls {
            return None;
        }
        let params = serde_json::to_value(page).ok()?;
        self.request_pages
            .insert(elicitation_id.clone(), asker.clone());
        Some(self.open(
            Asker::Request(asker.clone(), answer),
            Question::Elicitation(elicitation_id.clone()),
            question::CREATE_ELICITATION,
            params,
        ))
    }

    /// What a page a request asked for owes the client once it is done with: told once.
    pub(crate) fn page_completed(&mut self, elicitation_id: &ElicitationId) -> Option<Envelope> {
        self.request_pages.remove(elicitation_id)?;
        done_with(elicitation_id)
    }

    /// The withdrawal of a page a request asked for that is no longer wanted.
    pub(crate) fn page_withdrawn(&mut self, elicitation_id: &ElicitationId) -> Vec<Envelope> {
        self.request_pages.remove(elicitation_id);
        self.withdraw(|open| open.question == Question::Elicitation(elicitation_id.clone()))
    }

    /// The withdrawals owed once `asker`, one of the client's own requests, has ended.
    pub(crate) fn request_ended(&mut self, asker: &RequestId) -> Vec<Envelope> {
        self.request_pages.retain(|_, held| held != asker);
        self.withdraw(|open| matches!(&open.asker, Asker::Request(id, _) if id == asker))
    }

    /// The sessions active in `now` and not in `was`, and those active in `was` and not in `now`.
    #[must_use]
    pub fn changes(was: &ActiveSessions, now: &ActiveSessions) -> (Vec<String>, Vec<String>) {
        let gained = now
            .sessions()
            .filter(|id| !was.holds(id))
            .map(str::to_owned);
        let lost = was
            .sessions()
            .filter(|id| !now.holds(id))
            .map(str::to_owned);
        (gained.collect(), lost.collect())
    }

    /// The answer a client's response to one of these requests carries, served as the respond
    /// method it stands for. `None` for a response to no open request, such as one withdrawn,
    /// and for an error, which answers nothing and leaves the question pending.
    pub fn answered(
        &mut self,
        id: &RequestId,
        payload: ResponsePayload,
    ) -> Option<Result<Answer, RpcError>> {
        let Open { asker, question } = self.open.shift_remove(id)?;
        let ResponsePayload::Result(result) = payload else {
            return None;
        };
        match asker {
            Asker::Session(_) => Some(question.answer(result)),
            Asker::Request(_, answer) => {
                if let Ok(Answer::Elicitation(given)) = question.answer(result)
                    && validate_page(&given.response).is_ok()
                {
                    let _ = answer.send(given.response);
                }
                None
            }
        }
    }

    fn ask_permission(&mut self, raised: &PermissionRequestedNotification) -> Option<Envelope> {
        if self.withholds_permissions {
            return None;
        }
        let params = serde_json::to_value(question::permission_request(raised)).ok()?;
        self.ask(
            &raised.session_id,
            Question::Permission(raised.permission_id.clone()),
            question::REQUEST_PERMISSION,
            params,
        )
    }

    fn ask_elicitation(&mut self, raised: &ElicitationRequestedNotification) -> Option<Envelope> {
        let shown = match raised.mode {
            RaisedMode::Url => self.urls,
            _ => self.forms,
        };
        if !shown {
            return None;
        }
        let params = serde_json::to_value(question::elicitation_request(raised)).ok()?;
        let asked = self.ask(
            &raised.session_id,
            Question::Elicitation(raised.elicitation_id.clone()),
            question::CREATE_ELICITATION,
            params,
        )?;
        if raised.mode == RaisedMode::Url {
            self.pages.insert(raised.elicitation_id.clone());
        }
        Some(asked)
    }

    fn ask(
        &mut self,
        session_id: &str,
        question: Question,
        method: &str,
        params: Value,
    ) -> Option<Envelope> {
        if self.open.values().any(|open| open.question == question) {
            return None;
        }
        Some(self.open(
            Asker::Session(session_id.to_owned()),
            question,
            method,
            params,
        ))
    }

    fn open(&mut self, asker: Asker, question: Question, method: &str, params: Value) -> Envelope {
        self.last_id += 1;
        let id = RequestId::Text(format!("question-{}", self.last_id));
        self.open.insert(id.clone(), Open { asker, question });
        Envelope::request(id, method, params)
    }

    fn withdraw(&mut self, goes: impl Fn(&Open) -> bool) -> Vec<Envelope> {
        let gone: Vec<RequestId> = self
            .open
            .iter()
            .filter(|(_, open)| goes(open))
            .map(|(id, _)| id.clone())
            .collect();
        gone.into_iter()
            .map(|id| {
                self.open.shift_remove(&id);
                Envelope::Notification {
                    method: question::CANCEL_REQUEST.to_string(),
                    params: Some(json!({ "requestId": id })),
                }
            })
            .collect()
    }
}

fn done_with(elicitation_id: &ElicitationId) -> Option<Envelope> {
    let completed = v2::CompleteElicitationNotification::new(elicitation_id.clone());
    let params = serde_json::to_value(completed).ok()?;
    Some(Envelope::notification(
        question::COMPLETE_ELICITATION,
        params,
    ))
}

#[cfg(test)]
mod tests {
    use uniji_protocol::entry::v2;
    use uniji_protocol::method;
    use uniji_protocol::permission::PermissionResolvedNotification;

    use super::*;

    fn raised(session_id: &str, permission_id: &str) -> PermissionRequestedNotification {
        PermissionRequestedNotification {
            session_id: session_id.into(),
            permission_id: permission_id.into(),
            title: "Write".into(),
            description: None,
            subject: None,
            options: vec![v2::PermissionOption::new(
                "allow",
                "Allow",
                v2::PermissionOptionKind::AllowOnce,
            )],
            meta: None,
        }
    }

    fn resolved(session_id: &str, permission_id: &str) -> Event {
        Event::PermissionResolved(PermissionResolvedNotification {
            session_id: session_id.into(),
            permission_id: permission_id.into(),
            outcome: v2::RequestPermissionOutcome::Cancelled(v2::CancelledPermissionOutcome::new()),
        })
    }

    fn active(ids: &[&str]) -> ActiveSessions {
        let mut active = ActiveSessions::default();
        for id in ids {
            active.settle(method::RESUME, Some(id), Some(&json!({})));
        }
        active
    }

    fn request_id(envelope: &Envelope) -> RequestId {
        match envelope {
            Envelope::Request { id, .. } => id.clone(),
            other => panic!("expected a request, got {other:?}"),
        }
    }

    fn cancelled(envelope: &Envelope) -> Value {
        match envelope {
            Envelope::Notification { method, params } if method == "$/cancel_request" => {
                params.clone().unwrap_or_default()["requestId"].clone()
            }
            other => panic!("expected a $/cancel_request, got {other:?}"),
        }
    }

    #[test]
    fn a_question_is_asked_only_where_its_session_is_active() {
        let mut asked = Asked::default();
        let event = Event::PermissionRequested(raised("s1", "p1"));
        assert_eq!(
            asked.follow(&event, &active(&["s2"])),
            Vec::<Envelope>::new()
        );
        let sent = asked.follow(&event, &active(&["s1"]));
        assert_eq!(sent.len(), 1);
        assert!(
            matches!(&sent[0], Envelope::Request { method, .. } if method == "session/request_permission")
        );
        assert_eq!(
            asked.follow(&event, &active(&["s1"])),
            Vec::<Envelope>::new(),
            "asked once"
        );
    }

    #[test]
    fn a_resolved_question_withdraws_the_request_and_ignores_its_late_answer() {
        let mut asked = Asked::default();
        let sent = asked.follow(
            &Event::PermissionRequested(raised("s1", "p1")),
            &active(&["s1"]),
        );
        let id = request_id(&sent[0]);
        let withdrawn = asked.follow(&resolved("s1", "p1"), &active(&["s1"]));
        assert_eq!(cancelled(&withdrawn[0]), json!(id));
        let late = ResponsePayload::Result(json!({"outcome": {"outcome": "cancelled"}}));
        assert!(asked.answered(&id, late).is_none());
    }

    #[test]
    fn an_answer_closes_its_request_so_the_resolution_withdraws_nothing() {
        let mut asked = Asked::default();
        let sent = asked.follow(
            &Event::PermissionRequested(raised("s1", "p1")),
            &active(&["s1"]),
        );
        let id = request_id(&sent[0]);
        let picked = json!({"outcome": {"outcome": "selected", "optionId": "allow"}});
        let Some(Ok(Answer::Permission(answer))) =
            asked.answered(&id, ResponsePayload::Result(picked))
        else {
            panic!("the answer to p1")
        };
        assert_eq!(answer.permission_id, "p1");
        assert_eq!(
            asked.follow(&resolved("s1", "p1"), &active(&["s1"])),
            Vec::<Envelope>::new()
        );
    }

    #[test]
    fn an_error_answers_nothing() {
        let mut asked = Asked::default();
        let sent = asked.follow(
            &Event::PermissionRequested(raised("s1", "p1")),
            &active(&["s1"]),
        );
        let refused = ResponsePayload::Error(RpcError::new(-32601, "no"));
        assert!(asked.answered(&request_id(&sent[0]), refused).is_none());
    }

    #[test]
    fn activation_asks_what_is_pending_and_deactivation_withdraws_it() {
        let mut asked = Asked::default();
        let pending = Pending {
            permissions: vec![raised("s1", "p1"), raised("s1", "p2")],
            elicitations: Vec::new(),
        };
        let sent = asked.activated(&pending);
        assert_eq!(sent.len(), 2);
        assert_eq!(
            asked.activated(&pending),
            Vec::<Envelope>::new(),
            "asked once"
        );
        assert_eq!(asked.deactivated("s1").len(), 2);
        assert_eq!(asked.deactivated("s1"), Vec::<Envelope>::new());
    }

    use uniji_protocol::elicitation::ElicitationCompleteNotification;

    fn elicitation(id: &str, url: Option<&str>) -> Event {
        Event::ElicitationRequested(ElicitationRequestedNotification {
            session_id: "s1".to_owned(),
            elicitation_id: uniji_protocol::elicitation::ElicitationId::new(id),
            tool_call_id: None,
            mode: if url.is_some() {
                RaisedMode::Url
            } else {
                RaisedMode::Form
            },
            message: "Sign in".to_owned(),
            requested_schema: uniji_protocol::elicitation::ElicitationSchema::default(),
            url: url.map(str::to_owned),
            deadline_at: None,
            meta: None,
        })
    }

    /// The elicitation protocol page, § Asking every connection: each mode only of a connection
    /// that declared it.
    #[test]
    fn an_elicitation_is_asked_only_of_a_connection_showing_its_mode() {
        let page = elicitation("e1", Some("https://example.com/device"));
        let form = elicitation("e2", None);
        for (forms, urls, asked_of) in [
            (true, false, ["e2"].as_slice()),
            (false, true, ["e1"].as_slice()),
            (true, true, ["e1", "e2"].as_slice()),
        ] {
            let mut asked = Asked::default();
            asked.shows_forms(forms);
            asked.shows_urls(urls);
            let sent: Vec<Value> = [&page, &form]
                .into_iter()
                .flat_map(|event| asked.follow(event, &active(&["s1"])))
                .map(|envelope| match envelope {
                    Envelope::Request { params, .. } => params.unwrap_or_default(),
                    other => panic!("expected a request, got {other:?}"),
                })
                .collect();
            let ids: Vec<&str> = sent
                .iter()
                .map(|params| {
                    params["_meta"]["sh.uniji/elicitation"]["elicitationId"]
                        .as_str()
                        .expect("an id")
                })
                .collect();
            assert_eq!(ids, asked_of, "forms {forms}, urls {urls}");
        }
        let mut asked = Asked::default();
        asked.shows_urls(true);
        let sent = asked.follow(&page, &active(&["s1"]));
        let Envelope::Request { params, .. } = &sent[0] else {
            panic!("a request");
        };
        let params = params.clone().unwrap_or_default();
        assert_eq!(params["mode"], "url");
        assert_eq!(params["url"], "https://example.com/device");
        assert_eq!(
            params["elicitationId"], "e1",
            "the server's id, not the agent's"
        );
        assert_eq!(params["sessionId"], "s1");

        let completed = Event::ElicitationComplete(ElicitationCompleteNotification {
            session_id: "s1".to_owned(),
            elicitation_id: uniji_protocol::elicitation::ElicitationId::new("e1"),
        });
        let mut forms_only = Asked::default();
        forms_only.shows_forms(true);
        forms_only.follow(&page, &active(&["s1"]));
        assert_eq!(
            forms_only.follow(&completed, &active(&["s1"])),
            Vec::<Envelope>::new(),
            "not asked, not told"
        );
        assert_eq!(
            asked.follow(&completed, &active(&["s1"])),
            [Envelope::notification(
                "elicitation/complete",
                json!({"elicitationId": "e1"})
            )]
        );
        assert_eq!(
            asked.follow(&completed, &active(&["s1"])),
            Vec::<Envelope>::new(),
            "told once"
        );
    }

    #[test]
    fn frames_kept_behind_a_hold_go_in_order_once_it_empties() {
        let frame = |id: i64| Envelope::request(id, "m", json!({}));
        let mut behind = Behind::default();
        assert_eq!(behind.after(vec![frame(1)], true), Vec::<Envelope>::new());
        assert_eq!(behind.after(vec![frame(2)], false), Vec::<Envelope>::new());
        assert_eq!(behind.released(true), Vec::<Envelope>::new());
        assert_eq!(behind.released(false), [frame(1), frame(2)]);
        assert_eq!(behind.after(vec![frame(3)], false), [frame(3)]);
    }

    #[test]
    fn changes_name_the_sessions_gained_and_lost() {
        let (gained, lost) = Asked::changes(&active(&["a", "b"]), &active(&["b", "c"]));
        assert_eq!((gained, lost), (vec!["c".to_owned()], vec!["a".to_owned()]));
    }
}
