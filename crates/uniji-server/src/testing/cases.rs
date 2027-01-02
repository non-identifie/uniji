//! One set of cases, written from the protocol's pages, for the translators to share.
//!
//! A translator's tests implement [`Subject`] over its fake backend and call
//! [`shared_cases!`](crate::shared_cases), which makes one test per case. Adding a case is one
//! function here and its name in that macro.

#![allow(
    clippy::expect_used,
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::panic,
    reason = "a case fails its test"
)]

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_protocol::envelope::error_code;
use uniji_protocol::initialize::{AgentCapabilitiesExt as _, InitializeResponse};
use uniji_protocol::{method, notification};

use super::ServedClient;
use crate::backend::Backend;

/// How long a case waits for what a server at fault never does.
const NEVER_COMES: Duration = Duration::from_secs(2);

/// What a [`Subject`] is doing when a case begins.
#[allow(
    clippy::exhaustive_enums,
    reason = "a new stage must fail the build of every subject that cannot set it"
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    /// Every agent the backend can offer is offered, and the session is idle and declares an
    /// option.
    Idle,
    /// The session's turn is running, and asks nothing.
    TurnRunning,
    /// The session's agent waits on one permission.
    AskingPermission,
    /// The session's agent waits on one form, which asks at least one choice.
    AskingQuestion,
}

/// One translator over its fake backend, as the cases drive it.
pub trait Subject: Sized + Send {
    /// The translator's hub.
    type Hub: Backend;

    /// The cases this translator is known to fail.
    const KNOWN: &'static [Known];

    /// The translator connected to a fresh fake backend, once `stage` holds. A stage the
    /// translator declares nothing for is never asked of it.
    fn at(stage: Stage) -> impl Future<Output = Self> + Send;

    /// The connected hub.
    fn hub(&self) -> Arc<Self::Hub>;

    /// The session the stage is set in.
    fn session(&self) -> String;

    /// A directory a new session may run in.
    fn cwd(&self) -> String;

    /// Called ahead of each start on `agent`, for a fake whose answers are scripted.
    fn before_start(&self, _agent: &str) {}

    /// The agent of each session the backend was asked to start, by its advertised name.
    fn started_on(&self) -> Vec<String>;

    /// How many answers to a permission or a question the backend was sent.
    fn answers_sent(&self) -> usize;

    /// Whether the backend was told to stop the session's turn, or to free its agent.
    fn told_to_stop(&self) -> bool;
}

/// A case a translator fails, which turns red once it passes, or fails for another reason.
#[allow(clippy::exhaustive_structs, reason = "written out by each subject")]
#[derive(Clone, Copy, Debug)]
pub struct Known {
    /// The case, by its function's name.
    pub case: &'static str,
    /// Words of the failure it reports.
    pub fails_with: &'static str,
    /// Why it stands.
    pub because: Because,
}

/// Why a [`Known`] failure stands.
#[allow(clippy::exhaustive_enums, reason = "written out by each subject")]
#[derive(Clone, Copy, Debug)]
pub enum Because {
    /// A fault, and the open task that fixes it.
    Task(&'static str),
    /// A limit the protocol allows, and the backend's page that documents it.
    Documented(&'static str),
}

/// How a case ended, for a server that broke none of its rules.
#[allow(clippy::exhaustive_enums, reason = "read by `judge` alone")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Every rule was kept.
    Kept,
    /// The server does not declare what the case needs, named here.
    NotDeclared(&'static str),
}

/// The rule a server broke, and what it did instead.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct Broken(String);

type Outcome = Result<Verdict, Broken>;

fn rule(kept: bool, broken: impl FnOnce() -> String) -> Result<(), Broken> {
    if kept { Ok(()) } else { Err(Broken(broken())) }
}

/// One `#[tokio::test]` per shared case, run against the [`Subject`] named.
#[macro_export]
macro_rules! shared_cases {
    ($subject:ident) => {
        $crate::shared_cases! { @each tests $subject }
    };
    (@each $($made:tt)+) => {
        $crate::shared_cases! {
            @$($made)+:
            a_session_starts_on_each_advertised_agent_by_its_name,
            a_session_on_an_agent_not_advertised_is_refused_as_unknown,
            options_of_an_open_session_are_its_own,
            options_of_an_unknown_session_are_refused_as_unknown,
            options_of_an_agent_not_advertised_are_refused_as_unknown,
            a_permission_answer_resolves_ahead_of_its_reply,
            a_permission_option_not_offered_is_refused_and_stays_pending,
            a_permission_outcome_not_known_is_refused_and_stays_pending,
            a_second_permission_answer_is_refused_as_unknown,
            a_permission_never_raised_is_refused_as_unknown,
            a_form_answer_resolves_ahead_of_its_reply,
            a_form_answer_that_does_not_fit_is_refused_and_stays_pending,
            a_second_form_answer_is_refused_as_unknown,
            archiving_stops_the_running_turn,
            archiving_files_the_session_asleep,
            resuming_an_archived_session_is_refused_and_leaves_it_archived,
            an_upload_to_an_unknown_session_is_refused,
            deleting_a_session_drops_its_uploads,
        }
    };
    (@tests $subject:ident: $($case:ident),+ $(,)?) => {$(
        #[tokio::test]
        async fn $case() {
            $crate::testing::cases::judged::<$subject>(
                stringify!($case),
                $crate::testing::cases::$case::<$subject>(),
            )
            .await;
        }
    )+};
    (@names: $($case:ident),+ $(,)?) => {
        &[$(stringify!($case)),+]
    };
}

const NAMES: &[&str] = crate::shared_cases! { @each names };

/// Runs `case` and holds its outcome against what the subject is known to fail.
#[doc(hidden)]
pub async fn judged<S: Subject>(name: &str, case: impl Future<Output = Outcome>) {
    for known in S::KNOWN {
        assert!(NAMES.contains(&known.case), "no case is named {known:?}");
    }
    let known = S::KNOWN.iter().find(|known| known.case == name);
    match judge(known, case.await) {
        Ok(Some(note)) => eprintln!("{name}: {note}"),
        Ok(None) => {}
        Err(failure) => panic!("{name}: {failure}"),
    }
}

/// A note to print beside a pass, or why the test fails.
fn judge(known: Option<&Known>, outcome: Outcome) -> Result<Option<String>, String> {
    match (known, outcome) {
        (None, Ok(Verdict::Kept)) => Ok(None),
        (None, Ok(Verdict::NotDeclared(what))) => Ok(Some(format!("skipped, {what} undeclared"))),
        (None, Err(broken)) => Err(broken.to_string()),
        (Some(known), Err(broken)) if broken.0.contains(known.fails_with) => Ok(Some(format!(
            "fails as known, {:?}: {broken}",
            known.because
        ))),
        (Some(known), Err(broken)) => Err(format!("fails otherwise than {known:?}: {broken}")),
        (Some(known), Ok(verdict)) => Err(format!(
            "no longer fails ({verdict:?}): remove {known:?} from its subject"
        )),
    }
}

async fn client_of<S: Subject>(subject: &S) -> ServedClient {
    ServedClient::greeted(subject.hub()).await
}

fn greeted_with(client: &ServedClient) -> InitializeResponse {
    serde_json::from_value(client.greeting().clone()).expect("an initialize result")
}

fn code(response: &Value) -> Option<i64> {
    response["error"]["code"].as_i64()
}

/// The response refuses with `wanted`, and with `reason` when one is given.
fn refused(response: &Value, wanted: i64, reason: Option<&str>) -> Result<(), Broken> {
    let kept = code(response) == Some(wanted)
        && reason.is_none_or(|reason| response["error"]["data"]["reason"] == reason);
    rule(kept, || {
        format!("wanted a refusal {wanted} {reason:?}, got {response}")
    })
}

fn accepted(response: &Value) -> Result<(), Broken> {
    rule(response.get("result").is_some(), || {
        format!("wanted a result, got {response}")
    })
}

/// `docs/protocol/session-setup.md` § `sh.uniji/sessionNew`
pub async fn a_session_starts_on_each_advertised_agent_by_its_name<S: Subject>() -> Outcome {
    let subject = S::at(Stage::Idle).await;
    let mut client = client_of(&subject).await;
    let agents = greeted_with(&client).capabilities.adapters();
    assert!(!agents.is_empty(), "the stage offers an agent");
    let mut asked = Vec::new();
    for agent in agents {
        subject.before_start(&agent.name);
        let params = json!({
            "cwd": subject.cwd(),
            "_meta": {"sh.uniji/sessionNew": {"agent": agent.name}},
        });
        accepted(&client.call(method::NEW_SESSION, params).await)?;
        asked.push(agent.name);
    }
    let started = subject.started_on();
    rule(started == asked, || {
        format!("asked for {asked:?}, started on {started:?}")
    })?;
    Ok(Verdict::Kept)
}

/// `docs/protocol/session-setup.md` § `sh.uniji/sessionNew`
pub async fn a_session_on_an_agent_not_advertised_is_refused_as_unknown<S: Subject>() -> Outcome {
    let subject = S::at(Stage::Idle).await;
    let mut client = client_of(&subject).await;
    subject.before_start(NO_SUCH_AGENT);
    let params = json!({
        "cwd": subject.cwd(),
        "_meta": {"sh.uniji/sessionNew": {"agent": NO_SUCH_AGENT}},
    });
    let response = client.call(method::NEW_SESSION, params).await;
    refused(&response, error_code::INVALID_PARAMS, Some("unknownAgent"))?;
    let started = subject.started_on();
    rule(started.is_empty(), || format!("started on {started:?}"))?;
    Ok(Verdict::Kept)
}

const NO_SUCH_AGENT: &str = "no-such-agent";

/// `docs/protocol/session-config-options.md` § `session/options`
pub async fn options_of_an_open_session_are_its_own<S: Subject>() -> Outcome {
    let subject = S::at(Stage::Idle).await;
    let mut client = client_of(&subject).await;
    if !serves_options(&client) {
        return Ok(Verdict::NotDeclared("session.options"));
    }
    let session = subject.session();
    client.resume(&session).await;
    let opened = client.open(&session).await;
    let held = &opened["configOptions"];
    assert!(
        held.as_array().is_some_and(|options| !options.is_empty()),
        "the stage's session declares an option: {opened}"
    );
    let response = client
        .call(method::SESSION_OPTIONS, json!({"sessionId": session}))
        .await;
    accepted(&response)?;
    for member in ["configOptions", "availableCommands"] {
        let (asked, opened) = (&response["result"][member], &opened[member]);
        rule(listed_or_none(asked) == listed_or_none(opened), || {
            format!("{member} reads {asked}, and {opened} on an open")
        })?;
    }
    Ok(Verdict::Kept)
}

fn serves_options(client: &ServedClient) -> bool {
    greeted_with(client)
        .capabilities
        .session_capabilities()
        .options
        .is_some()
}

/// A missing list reads as an empty one.
fn listed_or_none(list: &Value) -> &[Value] {
    list.as_array().map_or(&[], Vec::as_slice)
}

/// `docs/protocol/session-config-options.md` § `session/options`
pub async fn options_of_an_unknown_session_are_refused_as_unknown<S: Subject>() -> Outcome {
    let subject = S::at(Stage::Idle).await;
    let mut client = client_of(&subject).await;
    if !serves_options(&client) {
        return Ok(Verdict::NotDeclared("session.options"));
    }
    let params = json!({"sessionId": "no-such-session"});
    let response = client.call(method::SESSION_OPTIONS, params).await;
    refused(&response, error_code::RESOURCE_NOT_FOUND, None)?;
    Ok(Verdict::Kept)
}

/// `docs/protocol/session-config-options.md` § `session/options`
pub async fn options_of_an_agent_not_advertised_are_refused_as_unknown<S: Subject>() -> Outcome {
    let subject = S::at(Stage::Idle).await;
    let mut client = client_of(&subject).await;
    if !serves_options(&client) {
        return Ok(Verdict::NotDeclared("session.options"));
    }
    subject.before_start(NO_SUCH_AGENT);
    let params = json!({
        "cwd": subject.cwd(),
        "_meta": {"sh.uniji/sessionOptions": {"agent": NO_SUCH_AGENT}},
    });
    let response = client.call(method::SESSION_OPTIONS, params).await;
    refused(&response, error_code::INVALID_PARAMS, Some("unknownAgent"))?;
    Ok(Verdict::Kept)
}

/// What a permission and a form have in common on the wire.
struct Question {
    id: String,
    /// The pending question as `_sh.uniji/session/open` lists it.
    asked: Value,
    kind: Kind,
}

#[derive(Clone, Copy)]
enum Kind {
    Permission,
    Form,
}

impl Kind {
    fn id_key(self) -> &'static str {
        match self {
            Self::Permission => "permissionId",
            Self::Form => "elicitationId",
        }
    }

    fn pending_key(self) -> &'static str {
        match self {
            Self::Permission => "pendingPermissions",
            Self::Form => "pendingElicitations",
        }
    }

    /// The member an answer is carried under, in a respond, a resolution and a refusal.
    fn answer_key(self) -> &'static str {
        match self {
            Self::Permission => "outcome",
            Self::Form => "response",
        }
    }

    fn respond(self) -> &'static str {
        match self {
            Self::Permission => method::PERMISSION_RESPOND,
            Self::Form => method::ELICITATION_RESPOND,
        }
    }

    fn resolved(self) -> &'static str {
        match self {
            Self::Permission => notification::PERMISSION_RESOLVED,
            Self::Form => notification::ELICITATION_RESOLVED,
        }
    }

    fn unknown(self) -> i64 {
        match self {
            Self::Permission => error_code::UNKNOWN_PERMISSION,
            Self::Form => error_code::UNKNOWN_ELICITATION,
        }
    }
}

impl Question {
    /// The one question of `kind` the stage's session holds, read by a client it is active on.
    async fn pending(client: &mut ServedClient, session: &str, kind: Kind) -> Self {
        client.resume(session).await;
        let mut held = pending(client, session, kind).await;
        assert_eq!(held.len(), 1, "the stage asks one question: {held:?}");
        let asked = held.remove(0);
        let id = asked[kind.id_key()].as_str().expect("an id").to_string();
        Self { id, asked, kind }
    }

    async fn answer(&self, client: &mut ServedClient, answer: &Value) -> Value {
        let mut params = json!({});
        params[self.kind.id_key()] = json!(self.id);
        params[self.kind.answer_key()] = answer.clone();
        client.call(self.kind.respond(), params).await
    }

    /// An answer the question takes.
    fn fitting(&self) -> Value {
        match self.kind {
            Kind::Permission => {
                json!({"outcome": "selected", "optionId": self.asked["options"][0]["optionId"]})
            }
            Kind::Form => {
                let (key, choice) = self.choice();
                accept(&key, &choice)
            }
        }
    }

    /// The form's first property that offers choices, and the first of them.
    fn choice(&self) -> (String, Value) {
        let properties = self.asked["requestedSchema"]["properties"]
            .as_object()
            .expect("a form's properties");
        properties
            .iter()
            .find_map(|(key, property)| {
                let choice = property["oneOf"][0].get("const");
                let choice = choice.or_else(|| property["enum"].get(0))?;
                Some((key.clone(), choice.clone()))
            })
            .unwrap_or_else(|| panic!("the stage's form asks a choice: {}", self.asked))
    }

    /// The question is still listed, and the backend was sent nothing.
    async fn untouched<S: Subject>(
        &self,
        client: &mut ServedClient,
        subject: &S,
    ) -> Result<(), Broken> {
        let held = pending(client, &subject.session(), self.kind).await;
        rule(held.contains(&self.asked), || {
            format!("the question left the pending ones: {held:?}")
        })?;
        let sent = subject.answers_sent();
        rule(sent == 0, || format!("the backend was sent {sent} answers"))
    }

    async fn resolves_ahead_of_its_reply(&self, client: &mut ServedClient) -> Outcome {
        client.take_passed_over();
        let answer = self.fitting();
        accepted(&self.answer(client, &answer).await)?;
        let ahead: Vec<Value> = client
            .take_passed_over()
            .into_iter()
            .filter(|frame| frame["method"] == self.kind.resolved())
            .map(|mut frame| frame["params"].take())
            .collect();
        let told = |resolved: &Value| {
            resolved[self.kind.id_key()] == json!(self.id)
                && resolved[self.kind.answer_key()] == answer
        };
        rule(matches!(ahead.as_slice(), [one] if told(one)), || {
            format!("wanted one resolution with {answer} ahead of the reply, got {ahead:?}")
        })?;
        Ok(Verdict::Kept)
    }

    async fn refuses_a_second_answer(&self, client: &mut ServedClient) -> Outcome {
        let answer = self.fitting();
        accepted(&self.answer(client, &answer).await)?;
        let second = self.answer(client, &answer).await;
        refused(&second, self.kind.unknown(), None)?;
        let settled = second["error"]["data"].get(self.kind.answer_key());
        rule(settled.is_none_or(|settled| *settled == answer), || {
            format!("resolved with {answer}, refused with {settled:?}")
        })?;
        Ok(Verdict::Kept)
    }
}

async fn pending(client: &mut ServedClient, session: &str, kind: Kind) -> Vec<Value> {
    let opened = client.open(session).await;
    listed_or_none(&opened[kind.pending_key()]).to_vec()
}

fn accept(key: &str, value: &Value) -> Value {
    let mut content = json!({});
    content[key] = value.clone();
    json!({"action": "accept", "content": content})
}

/// `docs/protocol/permissions.md` § The life of a request
pub async fn a_permission_answer_resolves_ahead_of_its_reply<S: Subject>() -> Outcome {
    let subject = S::at(Stage::AskingPermission).await;
    let mut client = client_of(&subject).await;
    let question = Question::pending(&mut client, &subject.session(), Kind::Permission).await;
    question.resolves_ahead_of_its_reply(&mut client).await
}

/// `docs/protocol/permissions.md` § `_sh.uniji/permission/respond`
pub async fn a_permission_option_not_offered_is_refused_and_stays_pending<S: Subject>() -> Outcome {
    let subject = S::at(Stage::AskingPermission).await;
    let mut client = client_of(&subject).await;
    let question = Question::pending(&mut client, &subject.session(), Kind::Permission).await;
    let unoffered = json!({"outcome": "selected", "optionId": "no-such-option"});
    let response = question.answer(&mut client, &unoffered).await;
    refused(&response, error_code::INVALID_PARAMS, None)?;
    question.untouched(&mut client, &subject).await?;
    Ok(Verdict::Kept)
}

/// `docs/protocol/permissions.md` § Cancelling
pub async fn a_permission_outcome_not_known_is_refused_and_stays_pending<S: Subject>() -> Outcome {
    let subject = S::at(Stage::AskingPermission).await;
    let mut client = client_of(&subject).await;
    let question = Question::pending(&mut client, &subject.session(), Kind::Permission).await;
    let unknown = json!({"outcome": "_vendor/postponed"});
    let response = question.answer(&mut client, &unknown).await;
    refused(&response, error_code::INVALID_PARAMS, None)?;
    question.untouched(&mut client, &subject).await?;
    Ok(Verdict::Kept)
}

/// `docs/protocol/permissions.md` § `_sh.uniji/permission/respond`
pub async fn a_second_permission_answer_is_refused_as_unknown<S: Subject>() -> Outcome {
    let subject = S::at(Stage::AskingPermission).await;
    let mut client = client_of(&subject).await;
    let question = Question::pending(&mut client, &subject.session(), Kind::Permission).await;
    question.refuses_a_second_answer(&mut client).await
}

/// `docs/protocol/permissions.md` § `_sh.uniji/permission/respond`
pub async fn a_permission_never_raised_is_refused_as_unknown<S: Subject>() -> Outcome {
    let subject = S::at(Stage::Idle).await;
    let mut client = client_of(&subject).await;
    let answer = json!({"permissionId": "never-raised", "outcome": {"outcome": "selected", "optionId": "allow"}});
    let response = client.call(method::PERMISSION_RESPOND, answer).await;
    refused(&response, error_code::UNKNOWN_PERMISSION, None)?;
    Ok(Verdict::Kept)
}

/// A subject whose agent asks a form, or `None` from a translator that raises none.
async fn asking_a_form<S: Subject>() -> Option<(S, ServedClient, Question)> {
    let idle = S::at(Stage::Idle).await;
    if !idle.hub().entry_kinds().contains(&ELICITATION) {
        return None;
    }
    let subject = S::at(Stage::AskingQuestion).await;
    let mut client = client_of(&subject).await;
    let question = Question::pending(&mut client, &subject.session(), Kind::Form).await;
    Some((subject, client, question))
}

const ELICITATION: &str = "_sh.uniji/elicitation";

/// `docs/protocol/elicitation.md` § Fan-out and the life of an elicitation
pub async fn a_form_answer_resolves_ahead_of_its_reply<S: Subject>() -> Outcome {
    let Some((_subject, mut client, question)) = asking_a_form::<S>().await else {
        return Ok(Verdict::NotDeclared(ELICITATION));
    };
    question.resolves_ahead_of_its_reply(&mut client).await
}

/// `docs/protocol/elicitation.md` § `_sh.uniji/elicitation/respond`
pub async fn a_form_answer_that_does_not_fit_is_refused_and_stays_pending<S: Subject>() -> Outcome {
    let Some((subject, mut client, question)) = asking_a_form::<S>().await else {
        return Ok(Verdict::NotDeclared(ELICITATION));
    };
    let (key, _) = question.choice();
    for (key, value) in [
        ("no-such-property", json!("x")),
        (&key, json!(7)),
        (&key, json!("no-such-choice")),
    ] {
        let response = question.answer(&mut client, &accept(key, &value)).await;
        refused(&response, error_code::INVALID_PARAMS, Some("answerRefused"))?;
        let named = &response["error"]["data"]["key"];
        rule(named == key, || {
            format!("{value} for {key} is refused naming {named}")
        })?;
        question.untouched(&mut client, &subject).await?;
    }
    Ok(Verdict::Kept)
}

/// `docs/protocol/elicitation.md` § `_sh.uniji/elicitation/respond`
pub async fn a_second_form_answer_is_refused_as_unknown<S: Subject>() -> Outcome {
    let Some((_subject, mut client, question)) = asking_a_form::<S>().await else {
        return Ok(Verdict::NotDeclared(ELICITATION));
    };
    question.refuses_a_second_answer(&mut client).await
}

fn archives(client: &ServedClient) -> bool {
    greeted_with(client)
        .capabilities
        .session_capabilities()
        .archive
        .is_some()
}

/// `docs/protocol/session-setup.md` § Archiving a session
pub async fn archiving_stops_the_running_turn<S: Subject>() -> Outcome {
    let subject = S::at(Stage::TurnRunning).await;
    let mut client = client_of(&subject).await;
    if !archives(&client) {
        return Ok(Verdict::NotDeclared("session.archive"));
    }
    let session = subject.session();
    client.resume(&session).await;
    let opened = client.open(&session).await;
    assert_eq!(opened["state"], "running", "the stage's turn runs");
    assert!(!subject.told_to_stop(), "the stage stops nothing");

    let params = json!({"sessionId": session});
    accepted(&client.call(method::ARCHIVE, params).await)?;

    let stopped = tokio::time::timeout(NEVER_COMES, async {
        while !subject.told_to_stop() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    rule(stopped.is_ok(), || {
        "the backend was not told to stop the turn".to_string()
    })?;
    Ok(Verdict::Kept)
}

/// `docs/protocol/session-setup.md` § Archiving a session
pub async fn archiving_files_the_session_asleep<S: Subject>() -> Outcome {
    let subject = S::at(Stage::Idle).await;
    let mut client = client_of(&subject).await;
    if !archives(&client) {
        return Ok(Verdict::NotDeclared("session.archive"));
    }
    let session = subject.session();
    client.resume(&session).await;
    let params = json!({"sessionId": session});
    accepted(&client.call(method::ARCHIVE, params).await)?;

    let filed = |frame: &Value| {
        let row = &frame["params"]["session"];
        frame["method"] == notification::SESSION_CHANGED
            && row["sessionId"] == json!(session)
            && row["archived"] == true
            && row["_meta"]["sh.uniji/session"]["archivedAt"].is_u64()
            && row["_meta"]["sh.uniji/session"]["state"] == "_sh.uniji/asleep"
    };
    let heard = client.until_within(NEVER_COMES, filed).await;
    rule(heard.is_some(), || {
        let heard = client.take_passed_over();
        format!("no row was pushed archived and asleep: {heard:?}")
    })?;
    Ok(Verdict::Kept)
}

/// `docs/protocol/session-setup.md` § Resuming a session
pub async fn resuming_an_archived_session_is_refused_and_leaves_it_archived<S: Subject>() -> Outcome
{
    let subject = S::at(Stage::Idle).await;
    let mut client = client_of(&subject).await;
    if !archives(&client) {
        return Ok(Verdict::NotDeclared("session.archive"));
    }
    let session = subject.session();
    let params = json!({"sessionId": session});
    accepted(&client.call(method::ARCHIVE, params.clone()).await)?;

    for asked in ["first", "second"] {
        let refused = client.call(method::RESUME, params.clone()).await;
        let reason = &refused["error"]["data"]["reason"];
        rule(
            reason == uniji_protocol::envelope::RpcError::SESSION_ARCHIVED,
            || format!("the {asked} resume was not refused as archived: {refused}"),
        )?;
    }
    Ok(Verdict::Kept)
}

const UPLOAD: &str = "sh.uniji/upload";

async fn uploaded(client: &mut ServedClient, session_id: &str) -> Value {
    let params = json!({
        "sessionId": session_id,
        "name": "dot.png",
        "mimeType": "image/png",
        "data": "iVBORw==",
    });
    client.call(method::FILE_UPLOAD, params).await
}

/// `docs/protocol/files.md` § Uploading a file
pub async fn an_upload_to_an_unknown_session_is_refused<S: Subject>() -> Outcome {
    let subject = S::at(Stage::Idle).await;
    let mut client = client_of(&subject).await;
    if greeted_with(&client).capabilities.upload().is_none() {
        return Ok(Verdict::NotDeclared(UPLOAD));
    }
    let response = uploaded(&mut client, "no-such-session").await;
    refused(&response, error_code::RESOURCE_NOT_FOUND, None)?;
    Ok(Verdict::Kept)
}

/// `docs/protocol/files.md` § What an upload link promises
pub async fn deleting_a_session_drops_its_uploads<S: Subject>() -> Outcome {
    let subject = S::at(Stage::Idle).await;
    let mut client = client_of(&subject).await;
    let capabilities = greeted_with(&client).capabilities;
    if capabilities.upload().is_none() {
        return Ok(Verdict::NotDeclared(UPLOAD));
    }
    if capabilities.session_capabilities().delete.is_none() {
        return Ok(Verdict::NotDeclared("session.delete"));
    }
    let session = subject.session();
    let link = uploaded(&mut client, &session).await;
    accepted(&link)?;
    let fetch = json!({"uri": link["result"]["uri"], "sessionId": session});
    accepted(&client.call(method::FILE_FETCH, fetch.clone()).await)?;

    let params = json!({"sessionId": session});
    accepted(&client.call(method::DELETE, params).await)?;

    let response = client.call(method::FILE_FETCH, fetch).await;
    refused(&response, error_code::RESOURCE_NOT_FOUND, None)?;
    Ok(Verdict::Kept)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    const KNOWN: Known = Known {
        case: "archiving_stops_the_running_turn",
        fails_with: "was not told",
        because: Because::Task("some-task"),
    };

    fn broken(what: &str) -> Outcome {
        Err(Broken(what.to_string()))
    }

    #[test]
    fn a_break_nobody_recorded_fails() {
        assert_eq!(judge(None, broken("late")), Err("late".to_string()));
    }

    #[test]
    fn a_known_break_passes_until_it_breaks_otherwise() {
        assert!(judge(Some(&KNOWN), broken("the host was not told")).is_ok());
        assert!(judge(Some(&KNOWN), broken("no answer at all")).is_err());
    }

    #[test]
    fn a_known_break_that_is_kept_or_skipped_fails_naming_its_task() {
        for verdict in [Verdict::Kept, Verdict::NotDeclared("session.archive")] {
            let failure = judge(Some(&KNOWN), Ok(verdict)).expect_err("no longer broken");
            assert!(failure.contains("some-task"), "{failure}");
        }
    }

    #[test]
    fn an_undeclared_case_is_skipped_with_a_note() {
        let note = judge(None, Ok(Verdict::NotDeclared("session.archive")));
        assert_eq!(note, Ok(Some("skipped, session.archive undeclared".into())));
    }

    #[test]
    fn every_case_is_named_once() {
        let distinct: BTreeSet<_> = NAMES.iter().collect();
        assert_eq!(distinct.len(), NAMES.len());
    }
}
