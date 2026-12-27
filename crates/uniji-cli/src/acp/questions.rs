//! The daemon's questions, a permission or an elicitation, from their arrival to their end: held
//! while their session loads, asked of the editor, then answered to the daemon or withdrawn from
//! the editor. A question the editor cannot show stays with the other clients.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use agent_client_protocol::v1::schema::{
    ClientCapabilities, CompleteElicitationNotification, CreateElicitationRequest,
    RequestPermissionRequest,
};
use agent_client_protocol::{Client, v1::ConnectionTo};
use serde::de::Error as _;
use serde_json::{Value, json};
use tokio::sync::oneshot;
use uniji_client::questions::{Heard, Questions as Unanswered};
use uniji_protocol::envelope::{Envelope, RequestId};
use uniji_protocol::question::{
    CANCEL_REQUEST, COMPLETE_ELICITATION, CREATE_ELICITATION, REQUEST_PERMISSION,
};

use super::{Bridge, dropped, subagents};

const OPTION_KINDS: [&str; 4] = ["allow_once", "allow_always", "reject_once", "reject_always"];

/// What the editor's `initialize` declared it shows: elicitation modes, boolean options,
/// plans by id, compactions, notices, a terminal drawn from a call's `_meta` and sub-agents.
#[derive(Debug, Default, Clone, Copy)]
#[allow(clippy::struct_excessive_bools)] // Each is one capability the editor declared, read alone.
pub(super) struct Shows {
    forms: bool,
    urls: bool,
    pub(super) booleans: bool,
    pub(super) plans: bool,
    pub(super) compactions: bool,
    pub(super) notices: bool,
    pub(super) terminals: bool,
    pub(super) subagents: bool,
}

impl Shows {
    pub(super) fn of(capabilities: &ClientCapabilities) -> Self {
        let elicitation = capabilities.elicitation.as_ref();
        let session = capabilities.session.as_ref();
        Self {
            forms: elicitation.is_some_and(|shown| shown.form.is_some()),
            urls: elicitation.is_some_and(|shown| shown.url.is_some()),
            booleans: session
                .and_then(|session| session.config_options.as_ref())
                .is_some_and(|options| options.boolean.is_some()),
            plans: capabilities.plan.is_some(),
            compactions: session.is_some_and(|session| session.compaction.is_some()),
            notices: session.is_some_and(|session| session.notices.is_some()),
            terminals: capabilities
                .meta
                .as_ref()
                .is_some_and(|meta| meta.get("terminal_output") == Some(&Value::Bool(true))),
            subagents: capabilities.subagents.is_some(),
        }
    }
}

#[cfg(test)]
impl Shows {
    pub(super) fn drawing_terminals() -> Self {
        Self {
            terminals: true,
            ..Self::default()
        }
    }

    pub(super) fn showing_subagents() -> Self {
        Self {
            subagents: true,
            ..Self::default()
        }
    }
}

/// Every question the daemon asks on this connection, until it is answered or withdrawn.
#[derive(Debug, Default)]
pub(super) struct Questions(Mutex<Open>);

#[derive(Debug, Default)]
struct Open {
    /// Each one the daemon still waits on, whether or not the editor is asked it.
    unanswered: Unanswered,
    /// Those of each session the editor is loading, asked once its load is answered.
    held: HashMap<String, Vec<Asked>>,
    /// The withdrawal of each one the editor is asked.
    asked: HashMap<RequestId, Withdrawal>,
    /// The URL elicitations the editor was asked, until the daemon completes them.
    pages: HashSet<String>,
}

/// Withdraws the editor's request by a send. The sender sent is answered once the withdrawal is
/// on its way to the editor.
type Withdrawal = oneshot::Sender<oneshot::Sender<()>>;

impl Questions {
    /// Holds what `session` asks until [`ask_held`].
    pub(super) fn hold(&self, session: &str) {
        self.open().held.insert(session.to_owned(), Vec::new());
    }

    /// Drops what [`Self::hold`] kept of `session`.
    pub(super) fn forget(&self, session: &str) {
        self.open().held.remove(session);
    }

    /// The daemon is gone: withdraws every question, and asks none held.
    pub(super) fn close(&self) {
        *self.open() = Open::default();
    }

    fn open(&self) -> MutexGuard<'_, Open> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Open {
    /// `asked`, unless its session is held, which keeps it.
    fn unless_held(&mut self, asked: Asked) -> Option<Asked> {
        match asked.session().and_then(|id| self.held.get_mut(id)) {
            Some(held) => {
                held.push(asked);
                None
            }
            None => Some(asked),
        }
    }

    /// Marks `asked` as asked of the editor and answers its withdrawal, or `None` when the daemon
    /// no longer waits on it.
    fn start(&mut self, asked: &Asked) -> Option<oneshot::Receiver<oneshot::Sender<()>>> {
        if !self.unanswered.holds(&asked.id) {
            return None;
        }
        let (withdraw, withdrawn) = oneshot::channel();
        self.asked.insert(asked.id.clone(), withdraw);
        if let Some(page) = asked.page() {
            self.pages.insert(page.to_owned());
        }
        Some(withdrawn)
    }
}

/// Takes a question the daemon asks, its withdrawal or its page's completion. Returns once a
/// withdrawal is sent, so what the daemon says next, such as the turn's end, reaches the editor
/// after it.
pub(super) async fn heard(bridge: &Arc<Bridge>, editor: &ConnectionTo<Client>, envelope: Envelope) {
    // Before the wait on the editor's request: an answer read during it finds nothing to answer.
    let heard = bridge.questions.open().unanswered.heard(&envelope);
    match envelope {
        Envelope::Request { id, method, params } if heard == Heard::Held => {
            let params = params.unwrap_or_default();
            ask(bridge, editor, Asked { id, method, params });
        }
        Envelope::Notification {
            method,
            params: Some(params),
        } if method == CANCEL_REQUEST => {
            if let Ok(id) = serde_json::from_value(params["requestId"].clone()) {
                withdraw(bridge, &id).await;
            }
        }
        Envelope::Notification {
            method,
            params: Some(params),
        } if method == COMPLETE_ELICITATION => {
            if let Some(page) = params["elicitationId"].as_str()
                && bridge.questions.open().pages.remove(page)
            {
                let completed = CompleteElicitationNotification::new(page.to_owned());
                let _ = editor.send_notification(completed);
            }
        }
        _ => {}
    }
    if let Heard::Reply(reply) = heard {
        bridge.reply(&reply).await;
    }
}

/// Asks what `session` asked while it was held, less what was withdrawn meanwhile.
pub(super) fn ask_held(bridge: &Arc<Bridge>, editor: &ConnectionTo<Client>, session: &str) {
    let held = bridge.questions.open().held.remove(session);
    for asked in held.unwrap_or_default() {
        ask(bridge, editor, asked);
    }
}

async fn withdraw(bridge: &Bridge, id: &RequestId) {
    let Some(withdraw) = bridge.questions.open().asked.remove(id) else {
        return;
    };
    let (sent, withdrawn) = oneshot::channel();
    if withdraw.send(sent).is_ok() {
        let _ = withdrawn.await;
    }
}

/// Asks the editor `asked`, unless its session is held or the editor cannot show it.
fn ask(bridge: &Arc<Bridge>, editor: &ConnectionTo<Client>, asked: Asked) {
    let Some(mut asked) = bridge.questions.open().unless_held(asked) else {
        return;
    };
    let child = asked
        .session()
        .zip(asked.tool_call())
        .and_then(|(root, call)| subagents::asker(&bridge.sessions(), root, call));
    if let Some(child) = child {
        asked.params["sessionId"] = child.into();
    }
    let lowered = match Lowered::of(&asked, bridge.shows()) {
        Ok(Some(lowered)) => lowered,
        Ok(None) => return,
        Err(error) => {
            let what = format!("a {} that does not read as ACP v1", asked.method);
            return dropped(&what, &error);
        }
    };
    let Some(withdrawn) = bridge.questions.open().start(&asked) else {
        return;
    };
    let (bridge, editor) = (Arc::clone(bridge), editor.clone());
    let Asked { id, method, .. } = asked;
    tokio::spawn(async move {
        let answer = tokio::select! {
            answer = lowered.ask(&editor) => answer,
            sent = withdrawn => {
                if let Ok(sent) = sent {
                    let _ = sent.send(());
                }
                return;
            }
        };
        bridge.questions.open().asked.remove(&id);
        match answer {
            Ok(result) => {
                if bridge.questions.open().unanswered.answered(&id) {
                    bridge.reply(&Envelope::result(id, result)).await;
                }
            }
            Err(error) if left(&error) => {}
            Err(error) => dropped(&format!("the editor's error to a {method}"), &error),
        }
    });
}

/// The editor closed before answering, so `error` is none of its own.
fn left(error: &agent_client_protocol::Error) -> bool {
    agent_client_protocol::is_incoming_transport_closed(error)
        || agent_client_protocol::is_connection_terminated(error)
}

/// A question as the daemon asked it.
#[derive(Debug)]
struct Asked {
    id: RequestId,
    method: String,
    params: Value,
}

impl Asked {
    fn session(&self) -> Option<&str> {
        self.params["sessionId"].as_str()
    }

    /// The tool call it is about, by the id the agent gave it.
    fn tool_call(&self) -> Option<&str> {
        let subject = &self.params["subject"];
        [
            &subject["toolCall"]["toolCallId"],
            &subject["toolCallId"],
            &self.params["toolCallId"],
        ]
        .into_iter()
        .find_map(Value::as_str)
    }

    /// The `elicitationId` of a URL elicitation, which the daemon completes under it.
    fn page(&self) -> Option<&str> {
        (self.method == CREATE_ELICITATION && self.params["mode"] == "url")
            .then(|| self.params["elicitationId"].as_str())
            .flatten()
    }
}

/// A question as the editor is asked it.
enum Lowered {
    Permission(RequestPermissionRequest),
    Elicitation(CreateElicitationRequest),
}

impl Lowered {
    /// `None` for a question v1 cannot carry or the editor did not declare it shows.
    ///
    /// # Errors
    ///
    /// When the question does not decode as v1's.
    fn of(asked: &Asked, shows: Shows) -> serde_json::Result<Option<Self>> {
        match asked.method.as_str() {
            REQUEST_PERMISSION => Ok(permission(&asked.params)?.map(Self::Permission)),
            CREATE_ELICITATION => {
                let declared = match asked.params["mode"].as_str() {
                    Some("form") => shows.forms,
                    Some("url") => shows.urls,
                    Some(_) => false,
                    None => return Err(serde_json::Error::custom("it names no `mode`")),
                };
                declared
                    .then(|| serde_json::from_value(asked.params.clone()))
                    .transpose()
                    .map(|request| request.map(Self::Elicitation))
            }
            _ => Ok(None),
        }
    }

    async fn ask(
        self,
        editor: &ConnectionTo<Client>,
    ) -> Result<Value, agent_client_protocol::Error> {
        let answer = match self {
            Self::Permission(request) => {
                serde_json::to_value(editor.send_request(request).block_task().await?)
            }
            Self::Elicitation(request) => {
                serde_json::to_value(editor.send_request(request).block_task().await?)
            }
        };
        answer.map_err(agent_client_protocol::Error::into_internal_error)
    }
}

/// v1 asks permission for a tool call, so a request about anything else names one of its
/// own, and an option of a kind v1 lacks is left out.
fn permission(params: &Value) -> serde_json::Result<Option<RequestPermissionRequest>> {
    let subject = &params["subject"];
    let mut call = match subject["type"].as_str() {
        Some("tool_call") => subject["toolCall"].clone(),
        Some("command") => json!({
            "toolCallId": subject["toolCallId"],
            "kind": "execute",
            "rawInput": {"command": subject["command"], "cwd": subject["cwd"]},
        }),
        _ => json!({}),
    };
    if call["toolCallId"].is_null() {
        call["toolCallId"] = params["_meta"]["sh.uniji/permission"]["permissionId"].clone();
    }
    if call["title"].is_null() {
        call["title"] = params["title"].clone();
    }
    let mut options = params["options"].clone();
    if let Some(options) = options.as_array_mut() {
        let kinds = options.iter().all(|option| option["kind"].is_string());
        options.retain(|option| {
            option["kind"]
                .as_str()
                .is_some_and(|kind| OPTION_KINDS.contains(&kind))
        });
        if options.is_empty() {
            return if kinds {
                Ok(None)
            } else {
                Err(serde_json::Error::custom("an option names no `kind`"))
            };
        }
    }
    serde_json::from_value(json!({
        "sessionId": params["sessionId"],
        "toolCall": call,
        "options": options,
        "_meta": params["_meta"],
    }))
    .map(Some)
}

#[cfg(test)]
mod tests {
    use agent_client_protocol::{ConnectTo as _, Lines};
    use futures::StreamExt as _;
    use tokio::sync::mpsc;
    use uniji_client::{ChannelLink, DaemonWriter, Link as _};

    use super::*;

    /// One thread runs the question's task only once `heard` waits on it, so a withdrawal that is
    /// not waited on always comes after what is sent next.
    #[tokio::test(flavor = "current_thread")]
    async fn a_withdrawal_reaches_the_editor_before_what_is_sent_next() {
        let (daemon, _daemon) = ChannelLink::pair();
        let (sink, _source) = Box::new(daemon).split();
        let bridge = Arc::new(Bridge::new(DaemonWriter::new(sink), None));
        let (lines, mut written) = mpsc::unbounded_channel::<String>();
        let outgoing = futures::sink::unfold(lines, async |lines, line: String| {
            lines.send(line).map_err(std::io::Error::other)?;
            Ok::<_, std::io::Error>(lines)
        });
        let transport = Lines::new(Box::pin(outgoing), futures::stream::pending().boxed());
        let (connected, editor) = oneshot::channel();
        tokio::spawn(super::super::agent(&bridge, connected).connect_to(transport));
        let editor = editor.await.expect("connected");
        let mut sent = async || -> Value {
            serde_json::from_str(&written.recv().await.expect("a line")).expect("json")
        };

        let question = permission_asked(&Value::Null);
        let asked = Envelope::request(question.id.clone(), question.method, question.params);
        heard(&bridge, &editor, asked).await;
        assert_eq!(sent().await["method"], "session/request_permission");

        let withdrawal = json!({"requestId": question.id});
        let withdrawal = Envelope::notification(CANCEL_REQUEST, withdrawal);
        heard(&bridge, &editor, withdrawal).await;
        let next = CompleteElicitationNotification::new("next");
        editor.send_notification(next).expect("sent");
        assert_eq!(sent().await["method"], CANCEL_REQUEST);
        assert_eq!(sent().await["method"], COMPLETE_ELICITATION);
    }

    fn asked(method: &str, params: Value) -> Asked {
        Asked {
            id: RequestId::Number(1),
            method: method.to_owned(),
            params,
        }
    }

    fn permission_asked(subject: &Value) -> Asked {
        asked(
            REQUEST_PERMISSION,
            json!({
                "sessionId": "s", "title": "Run the tests", "subject": subject,
                "options": [
                    {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                    {"optionId": "later", "name": "Later", "kind": "snooze"},
                ],
                "_meta": {"sh.uniji/permission": {"permissionId": "s/perm-1"}},
            }),
        )
    }

    fn lowered_call(subject: &Value) -> Value {
        let Ok(Some(Lowered::Permission(request))) =
            Lowered::of(&permission_asked(subject), Shows::default())
        else {
            panic!("a permission is always asked");
        };
        let request = serde_json::to_value(request).expect("serializes");
        assert_eq!(request["options"].as_array().map(Vec::len), Some(1));
        assert_eq!(
            request["_meta"]["sh.uniji/permission"]["permissionId"],
            "s/perm-1"
        );
        request["toolCall"].clone()
    }

    #[test]
    fn a_permission_names_its_call_or_one_of_its_own() {
        let call = lowered_call(&json!({"type": "tool_call", "toolCall": {"toolCallId": "c1"}}));
        assert_eq!(call["toolCallId"], "c1");
        assert_eq!(call["title"], "Run the tests");

        let call = lowered_call(&json!({"type": "command", "command": "cargo test", "cwd": "/r"}));
        assert_eq!(call["toolCallId"], "s/perm-1");
        assert_eq!(call["rawInput"]["command"], "cargo test");

        assert_eq!(lowered_call(&Value::Null)["toolCallId"], "s/perm-1");
    }

    #[test]
    fn an_elicitation_reaches_an_editor_declaring_its_mode() {
        let form = asked(
            CREATE_ELICITATION,
            json!({"sessionId": "s", "mode": "form", "message": "Pick",
                   "requestedSchema": {"type": "object", "properties": {}}}),
        );
        let url = asked(
            CREATE_ELICITATION,
            json!({"sessionId": "s", "mode": "url", "message": "Sign in",
                   "elicitationId": "e", "url": "https://example.com"}),
        );
        let forms = Shows {
            forms: true,
            ..Shows::default()
        };
        assert!(matches!(
            Lowered::of(&form, forms),
            Ok(Some(Lowered::Elicitation(_)))
        ));
        assert!(matches!(Lowered::of(&url, forms), Ok(None)));
        assert!(matches!(Lowered::of(&form, Shows::default()), Ok(None)));
    }

    #[test]
    fn a_question_that_does_not_read_as_v1_is_not_one_the_editor_cannot_show() {
        for options in [Value::Null, json!([{"optionId": "allow", "name": "Allow"}])] {
            let mut unread = permission_asked(&Value::Null);
            unread.params["options"] = options;
            assert!(Lowered::of(&unread, Shows::default()).is_err());
        }
        let modeless = asked(CREATE_ELICITATION, json!({"sessionId": "s"}));
        assert!(Lowered::of(&modeless, Shows::default()).is_err());

        let mut unshown = permission_asked(&Value::Null);
        unshown.params["options"] =
            json!([{"optionId": "later", "name": "Later", "kind": "snooze"}]);
        assert!(matches!(Lowered::of(&unshown, Shows::default()), Ok(None)));
    }
}
