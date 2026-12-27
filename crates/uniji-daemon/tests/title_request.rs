//! `session/set_title` with no title: who answers it, whose title it may replace, and what
//! happens when the session is titled while it is generated.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crate::support::command_hook;
use serde_json::{Value, json};
use tokio::task::JoinHandle;
use uniji_config::{Hook, HookEvent, OnFailure, SecretStore, TitleSource, UserConfig};
use uniji_daemon::declared_setup::DeclaredSetup;
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::state::{LabelOrigin, SharedState};
use uniji_daemon::testing::{
    CONFIG_MODELS, CancelLog, ConfigOptionsStub, Gate, PromptLog, Wake, harness_hooked,
    session_options_stub_runner, waking_stub_runner,
};
use uniji_protocol::RpcError;
use uniji_protocol::daemon::{DaemonRequest, SetSelfTitleRequest};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    CloseSessionRequest, GenerateTitleRequest, NewSessionRequest, NewSessionResponse,
    SetSessionTitleRequest, generated_title,
};
use uniji_protocol::session_options::{SessionConfigOptionValue, SetSessionConfigOptionRequest};

const SOON: Duration = Duration::from_secs(10);
/// What every stub's turn says, and so what a side chat on one titles a session.
const SAID: &str = "hello from the stub";

fn titling(script: &str) -> Hook {
    command_hook(HookEvent::SessionTitle, script)
}

fn answering(title: &str) -> Hook {
    titling(&format!("echo '{{\"title\": \"{title}\"}}'"))
}

/// A hook whose first run says it began and answers `first` once `dir/go` exists, and whose
/// later runs answer `later` at once.
fn held_then(dir: &Path, first: &str, later: &str) -> Hook {
    let at = |name: &str| shell_words::quote(dir.join(name).to_str().unwrap()).into_owned();
    let (began, go) = (at("began"), at("go"));
    titling(&format!(
        "if mkdir {began} 2>/dev/null; then while [ ! -e {go} ]; do sleep 0.02; done; \
         echo '{{\"title\": \"{first}\"}}'; else echo '{{\"title\": \"{later}\"}}'; fi"
    ))
}

async fn until(what: &str, mut holds: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(SOON, async {
        while !holds().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

struct Daemon {
    state: Arc<SharedState>,
    session: String,
    dir: tempfile::TempDir,
}

async fn daemon_in(dir: tempfile::TempDir, stub: ConfigOptionsStub, hooks: Vec<Hook>) -> Daemon {
    let sessions = dir.path().join("sessions");
    std::fs::create_dir_all(&sessions).expect("the sessions directory");
    let runner = session_options_stub_runner("acp", stub);
    let (state, _events) = harness_hooked(sessions, vec![("claude".to_string(), runner)], hooks);
    let session = started(&state).await;
    Daemon {
        state,
        session,
        dir,
    }
}

async fn daemon(hooks: Vec<Hook>) -> Daemon {
    let dir = tempfile::tempdir().expect("a temp dir");
    daemon_in(dir, ConfigOptionsStub::new().declaring_a_mode(), hooks).await
}

async fn started(state: &Arc<SharedState>) -> String {
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
    .await
    .expect("starts");
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

impl Daemon {
    async fn title(&self) -> (String, LabelOrigin) {
        let sessions = self.state.sessions.lock().await;
        let entry = &sessions[&self.session];
        (entry.label.clone(), entry.label_origin)
    }

    async fn turns(&self) -> usize {
        let transcript = Arc::clone(&self.state.sessions.lock().await[&self.session].transcript);
        let held = transcript.lock().await;
        held.iter()
            .filter(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
            .count()
    }

    async fn prompt(&self, text: &str) {
        let ended = self.turns().await;
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(self.session.clone(), text.to_string())),
            &self.state,
        )
        .await
        .expect("accepted");
        until("the turn ends", async || self.turns().await > ended).await;
    }

    async fn ask(&self, request: GenerateTitleRequest) -> Result<Value, RpcError> {
        handle_request(ClientRequest::GenerateTitle(request), &self.state).await
    }

    fn persons(&self) -> GenerateTitleRequest {
        GenerateTitleRequest::new(self.session.clone())
    }

    fn asking(&self, request: GenerateTitleRequest) -> JoinHandle<Result<Value, RpcError>> {
        let state = Arc::clone(&self.state);
        tokio::spawn(
            async move { handle_request(ClientRequest::GenerateTitle(request), &state).await },
        )
    }

    async fn give(&self, title: &str) {
        handle_request(
            ClientRequest::SetTitle(SetSessionTitleRequest::new(self.session.clone(), title)),
            &self.state,
        )
        .await
        .expect("renames");
    }

    async fn rename_self(&self, title: Option<&str>) -> Result<Value, RpcError> {
        let tokens = self.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, self.session.clone());
        let request = SetSelfTitleRequest {
            token,
            title: title.map(str::to_string),
        };
        handle_daemon_request(DaemonRequest::SetSelfTitle(request), &self.state).await
    }

    async fn first_run_began(&self) {
        until("the first hook began", async || {
            self.dir.path().join("began").exists()
        })
        .await;
    }

    fn let_it_go(&self) {
        std::fs::write(self.dir.path().join("go"), "").expect("written");
    }

    fn records(&self, kind: &str) -> Vec<Value> {
        let files = std::fs::read_dir(self.dir.path().join("sessions")).expect("readable");
        files
            .flat_map(|file| {
                let text = std::fs::read_to_string(file.expect("an entry").path()).unwrap();
                text.lines()
                    .map(|line| serde_json::from_str::<Value>(line).expect("one record a line"))
                    .collect::<Vec<_>>()
            })
            .filter(|record| record.to_string().contains(&format!("\"{kind}\"")))
            .collect()
    }
}

fn reason(answer: Result<Value, RpcError>) -> String {
    let refused = answer.expect_err("refused");
    refused.reason().expect("a reason").to_string()
}

#[tokio::test]
async fn a_hooks_answer_titles_the_session_with_no_turn_spent() {
    let dir = tempfile::tempdir().unwrap();
    let fed = dir.path().join("fed");
    let quoted = shell_words::quote(fed.to_str().unwrap()).into_owned();
    let hook = titling(&format!(
        "cat > {quoted}; echo '{{\"title\": \" Parser \"}}'"
    ));
    let stub = ConfigOptionsStub::new().declaring_a_mode();
    let daemon = daemon_in(dir, stub.clone(), vec![hook]).await;
    daemon.prompt("Fix the parser").await;

    let answer = daemon.ask(daemon.persons()).await.expect("titled");

    assert_eq!(answer, json!({"title": "Parser"}));
    assert_eq!(stub.turns().len(), 1, "the person's own turn alone");
    let fed: Value = serde_json::from_str(&std::fs::read_to_string(fed).unwrap()).unwrap();
    assert_eq!(fed["hook_event_name"], "SessionTitle");
    assert_eq!(fed["session_id"], daemon.session);
    assert_eq!(fed["title"], "Fix the parser");
    assert_eq!(fed["title_source"], "prompt");
    assert_eq!(fed["current_title"], "Fix the parser");
}

#[tokio::test]
async fn with_no_hook_a_side_chat_on_the_sessions_model_is_handed_the_tail() {
    let prompts = PromptLog::new();
    let stub = ConfigOptionsStub::new()
        .declaring_a_mode()
        .recording_prompts(prompts.clone());
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon_in(dir, stub.clone(), vec![]).await;
    let large = CONFIG_MODELS[1].0;
    let set = SetSessionConfigOptionRequest::new(
        daemon.session.clone(),
        "model",
        SessionConfigOptionValue::Id {
            value: large.into(),
        },
    );
    handle_request(ClientRequest::SetConfigOption(set), &daemon.state)
        .await
        .expect("the model is set");
    daemon.prompt("Fix the parser").await;

    let answer = daemon.ask(daemon.persons()).await.expect("titled");

    assert_eq!(answer, json!({"title": SAID}));
    assert_eq!(daemon.turns().await, 1, "no turn of the session is spent");
    let turns = stub.turns();
    let [own, side] = turns.as_slice() else {
        panic!("the person's turn and the side chat's: {turns:?}");
    };
    assert_ne!(own.0, side.0);
    let ran_under = serde_json::to_value(&side.1).unwrap();
    let current = |id: &str| {
        let options = ran_under.as_array().unwrap();
        let option = options.iter().find(|option| option["id"] == id).unwrap();
        option["currentValue"].clone()
    };
    assert_eq!(current("model"), large);
    assert_eq!(current("mode"), "read-only");
    let asked = format!("{:?}", prompts.prompts()[1]);
    assert!(asked.contains("User: Fix the parser"), "{asked}");
    assert!(asked.contains(&format!("Agent: {SAID}")), "{asked}");
}

#[tokio::test]
async fn a_closed_or_an_empty_session_is_refused_unless_a_hook_answers() {
    let silent = daemon(vec![titling("true")]).await;
    assert_eq!(reason(silent.ask(silent.persons()).await), "nothingToName");
    silent.prompt("Fix the parser").await;
    close(&silent).await;
    assert_eq!(reason(silent.ask(silent.persons()).await), "sessionAsleep");
    assert_eq!(silent.title().await.0, "Fix the parser");

    let hooked = daemon(vec![answering("From the hook")]).await;
    hooked.ask(hooked.persons()).await.expect("an empty one");
    close(&hooked).await;
    hooked.ask(hooked.persons()).await.expect("a closed one");
    assert_eq!(hooked.title().await.0, "From the hook");
}

async fn close(daemon: &Daemon) {
    handle_request(
        ClientRequest::Close(CloseSessionRequest::new(daemon.session.clone())),
        &daemon.state,
    )
    .await
    .expect("closes");
}

#[tokio::test]
async fn a_failed_hook_refuses_naming_itself_and_leaves_the_title() {
    for (script, said) in [
        ("echo broken >&2; exit 1", "broken"),
        ("echo not json", "not a title's answer"),
        ("echo '{\"title\": \" \"}'", "cannot be empty"),
        ("echo 'not this one' >&2; exit 2", "not this one"),
    ] {
        let hook = titling(script);
        let command = hook.command.clone().unwrap();
        let daemon = daemon(vec![hook, answering("Never reached")]).await;
        daemon.prompt("Fix the parser").await;

        let refused = daemon.ask(daemon.persons()).await.expect_err("refused");

        let data = refused.data.as_ref().expect("data");
        assert_eq!(data["reason"], "titleRefused");
        assert_eq!(data["hook"], command);
        assert!(data["detail"].as_str().unwrap().contains(said), "{data}");
        assert_eq!(daemon.title().await.0, "Fix the parser");
    }
}

#[tokio::test]
async fn a_hook_failing_open_leaves_the_title_to_the_next() {
    let mut failing = titling("exit 1");
    failing.on_failure = Some(OnFailure::Allow);
    let daemon = daemon(vec![failing, answering("From the next")]).await;

    daemon.ask(daemon.persons()).await.expect("titled");

    assert_eq!(daemon.title().await.0, "From the next");
}

#[tokio::test]
async fn a_proposal_is_answered_and_leaves_the_title() {
    let daemon = daemon(vec![answering("Proposed")]).await;
    daemon.give("Typed").await;

    let persons = daemon.ask(daemon.persons().proposed()).await;
    let agents = daemon.ask(daemon.persons().generated().proposed()).await;

    assert_eq!(persons.expect("answered"), json!({"title": "Proposed"}));
    assert_eq!(agents.expect("answered"), json!({"title": "Proposed"}));
    assert_eq!(
        daemon.title().await,
        ("Typed".to_string(), LabelOrigin::Renamed)
    );
    assert_eq!(daemon.records("generated").len(), 0);
}

#[tokio::test]
async fn a_proposal_drops_no_title_being_generated() {
    let dir = tempfile::tempdir().unwrap();
    let hook = held_then(dir.path(), "First", "Proposed");
    let stub = ConfigOptionsStub::new().declaring_a_mode();
    let daemon = daemon_in(dir, stub, vec![hook]).await;
    let first = daemon.asking(daemon.persons());
    daemon.first_run_began().await;

    daemon
        .ask(daemon.persons().proposed())
        .await
        .expect("answered");
    daemon.let_it_go();

    first.await.unwrap().expect("titled");
    assert_eq!(daemon.title().await.0, "First");
}

#[tokio::test]
async fn a_persons_request_replaces_any_title_and_is_recorded_as_a_generated_rename() {
    let daemon = daemon(vec![answering("Generated")]).await;
    daemon.give("Typed").await;

    daemon.ask(daemon.persons()).await.expect("titled");

    assert_eq!(
        daemon.title().await,
        ("Generated".to_string(), LabelOrigin::Renamed)
    );
    let renames = daemon.records("renamed");
    assert_eq!(renames.len(), 2, "{renames:?}");
    assert!(!renames[0].to_string().contains("generated"), "{renames:?}");
    assert!(
        renames[1].to_string().contains("\"generated\":true"),
        "{renames:?}"
    );
}

#[tokio::test]
async fn an_agents_or_a_hooks_request_is_generated_and_never_displaces_a_persons() {
    let daemon = daemon(vec![answering("Generated")]).await;
    let hooks = daemon.persons().from_hook("a token".to_string());

    daemon.rename_self(None).await.expect("titled");
    assert_eq!(
        daemon.title().await,
        ("Generated".to_string(), LabelOrigin::Generated)
    );
    daemon.ask(hooks.clone()).await.expect("titled again");
    assert_eq!(daemon.title().await.1, LabelOrigin::Generated);

    daemon.give("Typed").await;
    let kept = json!({"title": "Typed"});
    assert_eq!(daemon.rename_self(None).await.expect("answered"), kept);
    assert_eq!(daemon.ask(hooks).await.expect("answered"), kept);
    assert_eq!(
        daemon.title().await,
        ("Typed".to_string(), LabelOrigin::Renamed)
    );

    daemon.rename_self(Some("Acting for them")).await.unwrap();
    assert_eq!(
        daemon.title().await,
        ("Acting for them".to_string(), LabelOrigin::Renamed)
    );
}

#[tokio::test]
async fn a_title_a_hook_sends_with_its_token_is_not_a_persons() {
    let daemon = daemon(vec![]).await;
    daemon.give("Typed").await;
    let request: SetSessionTitleRequest = serde_json::from_value(json!({
        "sessionId": daemon.session,
        "title": "The hook's",
        "_meta": {"sh.uniji/sessionSetTitle": {"generated": false, "hook": "a token"}},
    }))
    .unwrap();

    let answer = handle_request(ClientRequest::SetTitle(request), &daemon.state).await;

    assert_eq!(answer.expect("answered"), json!({"title": "Typed"}));
}

#[tokio::test]
async fn a_hook_reads_its_token_and_a_titling_one_cannot_ask_again() {
    let dir = tempfile::tempdir().unwrap();
    let token = dir.path().join("token");
    let quoted = shell_words::quote(token.to_str().unwrap()).into_owned();
    let hook = titling(&format!(
        "printf %s \"$UNIJI_HOOK\" > {quoted}; echo '{{\"title\": \"Once\"}}'"
    ));
    let stub = ConfigOptionsStub::new().declaring_a_mode();
    let daemon = daemon_in(dir, stub, vec![hook]).await;
    daemon.ask(daemon.persons()).await.expect("titled");
    let token = std::fs::read_to_string(token).unwrap();
    assert_ne!(token, "");

    let again = daemon.ask(daemon.persons().from_hook(token)).await;

    assert_eq!(reason(again), "titleRefused");
}

#[tokio::test]
async fn a_title_given_while_a_hook_generated_one_drops_it_and_tells_the_caller() {
    let dir = tempfile::tempdir().unwrap();
    let hook = held_then(dir.path(), "Too late", "unused");
    let stub = ConfigOptionsStub::new().declaring_a_mode();
    let daemon = daemon_in(dir, stub, vec![hook]).await;
    let asked = daemon.asking(daemon.persons());
    daemon.first_run_began().await;

    daemon.give("Typed meanwhile").await;
    daemon.let_it_go();

    let refused = asked.await.unwrap().expect_err("dropped");
    assert_eq!(refused.reason(), Some("titleSuperseded"));
    assert_eq!(refused.data.unwrap()["title"], "Typed meanwhile");
    assert_eq!(
        daemon.title().await,
        ("Typed meanwhile".to_string(), LabelOrigin::Renamed)
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_title_the_session_file_does_not_take_is_refused_and_changes_nothing() {
    use std::os::unix::fs::PermissionsExt as _;

    let daemon = daemon(vec![answering("Lost")]).await;
    daemon.give("Kept").await;
    let sessions = daemon.dir.path().join("sessions");
    let file = std::fs::read_dir(sessions)
        .unwrap()
        .map(|file| file.unwrap().path())
        .find(|path| path.extension().is_some_and(|end| end == "jsonl"))
        .expect("the session's file");
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o400)).unwrap();

    let refused = daemon.ask(daemon.persons()).await.expect_err("refused");
    assert_eq!(refused.code, uniji_protocol::error_code::INTERNAL_ERROR);
    let given = SetSessionTitleRequest::new(daemon.session.clone(), "Lost too");
    handle_request(ClientRequest::SetTitle(given), &daemon.state)
        .await
        .expect_err("refused");
    let kept = ("Kept".to_string(), LabelOrigin::Renamed);
    assert_eq!(daemon.title().await, kept);

    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
    daemon.ask(daemon.persons()).await.expect("titled");
}

#[tokio::test]
async fn a_title_given_while_a_side_chat_generated_one_drops_it() {
    let gate = Gate::closed();
    let stub = ConfigOptionsStub::new()
        .declaring_a_mode()
        .holding_sets_to("read-only", gate.clone());
    let dir = tempfile::tempdir().unwrap();
    let daemon = daemon_in(dir, stub, vec![]).await;
    daemon.prompt("Fix the parser").await;
    let asked = daemon.asking(daemon.persons().generated());
    until("the side chat started", async || {
        daemon.state.sessions.lock().await.len() == 2
    })
    .await;

    let another = SetSessionTitleRequest::new(daemon.session.clone(), "Another's");
    handle_request(
        ClientRequest::SetTitle(generated_title(another)),
        &daemon.state,
    )
    .await
    .expect("a generated title is set");
    gate.open();

    assert_eq!(reason(asked.await.unwrap()), "titleSuperseded");
    assert_eq!(
        daemon.title().await,
        ("Another's".to_string(), LabelOrigin::Generated)
    );
}

/// Two requests on one session, the first writing "Earlier" and the second "Later", both under
/// way before `ending` lets one finish and then the other.
async fn overlapping(
    requests: [GenerateTitleRequest; 2],
    ending: [usize; 2],
) -> (Daemon, [Result<Value, RpcError>; 2]) {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| {
        let path = dir.path().join(name);
        shell_words::quote(path.to_str().unwrap()).into_owned()
    };
    let run = |nth: usize, title: &str| {
        format!(
            "while [ ! -e {} ]; do sleep 0.02; done; echo '{{\"title\": \"{title}\"}}'",
            at(&format!("go-{nth}"))
        )
    };
    let hook = titling(&format!(
        "if mkdir {} 2>/dev/null; then {}; else mkdir {}; {}; fi",
        at("began-0"),
        run(0, "Earlier"),
        at("began-1"),
        run(1, "Later")
    ));
    let stub = ConfigOptionsStub::new().declaring_a_mode();
    let daemon = daemon_in(dir, stub, vec![hook]).await;
    let root = daemon.dir.path().to_path_buf();
    let mut asked = Vec::new();
    for (nth, mut request) in requests.into_iter().enumerate() {
        request.session_id.clone_from(&daemon.session);
        asked.push(Some(daemon.asking(request)));
        until("the hook began", async || {
            root.join(format!("began-{nth}")).exists()
        })
        .await;
    }
    let mut answers = [Ok(Value::Null), Ok(Value::Null)];
    for nth in ending {
        std::fs::write(root.join(format!("go-{nth}")), "").unwrap();
        answers[nth] = asked[nth].take().unwrap().await.unwrap();
    }
    (daemon, answers)
}

const EITHER_ENDING_FIRST: [[usize; 2]; 2] = [[0, 1], [1, 0]];

fn a_persons() -> GenerateTitleRequest {
    GenerateTitleRequest::new("")
}

#[tokio::test]
async fn of_two_requests_of_one_kind_the_later_wins_whichever_ends_first() {
    let hooks = a_persons().from_hook("a token".to_string());
    for (requests, origin) in [
        ([a_persons(), a_persons()], LabelOrigin::Renamed),
        ([a_persons().generated(), hooks], LabelOrigin::Generated),
    ] {
        for ending in EITHER_ENDING_FIRST {
            let (daemon, [earlier, later]) = overlapping(requests.clone(), ending).await;

            let kept = ("Later".to_string(), origin);
            assert_eq!(daemon.title().await, kept, "{ending:?}");
            later.expect("the later lands");
            if ending == [0, 1] {
                earlier.expect("nothing had landed after it");
            } else {
                assert_eq!(reason(earlier), "titleSuperseded");
            }
        }
    }
}

#[tokio::test]
async fn a_persons_request_beats_an_agents_or_a_hooks_whichever_is_asked_or_ends_first() {
    let hooks = a_persons().from_hook("a token".to_string());
    for others in [a_persons().generated(), hooks] {
        for (requests, persons) in [
            ([a_persons(), others.clone()], 0),
            ([others, a_persons()], 1),
        ] {
            for ending in EITHER_ENDING_FIRST {
                let (daemon, mut answers) = overlapping(requests.clone(), ending).await;

                let title = ["Earlier", "Later"][persons];
                let kept = (title.to_string(), LabelOrigin::Renamed);
                assert_eq!(daemon.title().await, kept, "{persons} {ending:?}");
                let [mine, other] = [persons, 1 - persons]
                    .map(|nth| std::mem::replace(&mut answers[nth], Ok(Value::Null)));
                assert_eq!(mine.expect("the person's lands"), json!({"title": title}));
                if ending[0] == persons {
                    assert_eq!(reason(other), "titleSuperseded");
                } else {
                    other.expect("it stands until the person's lands");
                }
            }
        }
    }
}

#[tokio::test]
async fn a_title_an_agent_gives_drops_another_agents_request_and_not_a_persons() {
    let request = a_persons();
    for (request, kept) in [
        (request.clone().generated(), "The agent's"),
        (request, "Asked for"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let hook = held_then(dir.path(), "Asked for", "unused");
        let (daemon, wake) = woken(dir, vec![hook]).await;
        let mut request = request;
        request.session_id.clone_from(&daemon.session);
        let asked = daemon.asking(request);
        daemon.first_run_began().await;

        agent_titles(&daemon, &wake, "The agent's").await;
        daemon.let_it_go();

        let answer = asked.await.unwrap();
        assert_eq!(daemon.title().await.0, kept);
        if kept == "Asked for" {
            answer.expect("the person's lands");
        } else {
            assert_eq!(reason(answer), "titleSuperseded");
        }
    }
}

#[tokio::test]
async fn a_title_a_hook_gives_leaves_a_persons_request_to_land() {
    let dir = tempfile::tempdir().unwrap();
    let hook = held_then(dir.path(), "Asked for", "unused");
    let stub = ConfigOptionsStub::new().declaring_a_mode();
    let daemon = daemon_in(dir, stub, vec![hook]).await;
    let asked = daemon.asking(daemon.persons());
    daemon.first_run_began().await;

    let given = serde_json::from_value(json!({
        "sessionId": daemon.session,
        "title": "The hook's",
        "_meta": {"sh.uniji/sessionSetTitle": {"hook": "a token"}},
    }))
    .unwrap();
    handle_request(ClientRequest::SetTitle(given), &daemon.state)
        .await
        .expect("set meanwhile");
    assert_eq!(daemon.title().await.0, "The hook's");
    daemon.let_it_go();

    asked.await.unwrap().expect("the person's lands");
    let kept = ("Asked for".to_string(), LabelOrigin::Renamed);
    assert_eq!(daemon.title().await, kept);
}

async fn woken(dir: tempfile::TempDir, hooks: Vec<Hook>) -> (Daemon, Wake) {
    woken_with(dir, hooks, None, &PromptLog::new()).await
}

async fn woken_with(
    dir: tempfile::TempDir,
    hooks: Vec<Hook>,
    gate: Option<Gate>,
    prompts: &PromptLog,
) -> (Daemon, Wake) {
    let sessions = dir.path().join("sessions");
    std::fs::create_dir_all(&sessions).expect("the sessions directory");
    let wake = Wake::new();
    let runner = waking_stub_runner(
        "acp",
        gate,
        CancelLog::new(),
        wake.clone(),
        prompts.clone(),
        None,
    );
    let (state, _events) = harness_hooked(sessions, vec![("claude".to_string(), runner)], hooks);
    let session = started(&state).await;
    let daemon = Daemon {
        state,
        session,
        dir,
    };
    (daemon, wake)
}

async fn send_agent_title(daemon: &Daemon, wake: &Wake, title: &str) {
    let acp = daemon.state.sessions.lock().await[&daemon.session]
        .acp_session_id
        .clone()
        .expect("bound");
    wake.raw(
        &acp,
        &json!({"sessionUpdate": "session_info_update", "title": title}),
    )
    .expect("the stub is up");
}

async fn agent_titles(daemon: &Daemon, wake: &Wake, title: &str) {
    send_agent_title(daemon, wake, title).await;
    until("the agent's title is adopted", async || {
        daemon.title().await.0 == title
    })
    .await;
}

#[tokio::test]
async fn person_over_generated_over_agent_over_prompt_survives_a_restart() {
    async fn restored(daemon: &Daemon) -> (String, LabelOrigin) {
        let restored = uniji_daemon::restore::restore(&daemon.dir.path().join("sessions")).await;
        let entry = &restored.sessions[&daemon.session];
        (entry.label.clone(), entry.label_origin)
    }
    let dir = tempfile::tempdir().unwrap();
    let (daemon, wake) = woken(dir, vec![answering("Generated")]).await;

    daemon.prompt("The prompt's").await;
    let prompts = ("The prompt's".to_string(), LabelOrigin::Prompt);
    assert_eq!(restored(&daemon).await, prompts);

    agent_titles(&daemon, &wake, "The agent's").await;
    daemon.prompt("A later prompt").await;
    let agents = ("The agent's".to_string(), LabelOrigin::Titled);
    assert_eq!(restored(&daemon).await, agents);

    daemon.rename_self(None).await.expect("titled");
    send_agent_title(&daemon, &wake, "The agent's again").await;
    daemon.prompt("After the agent's title").await;
    let generated = ("Generated".to_string(), LabelOrigin::Generated);
    assert_eq!(daemon.title().await, generated);
    assert_eq!(restored(&daemon).await, generated);

    daemon.give("The person's").await;
    daemon.rename_self(None).await.expect("answered");
    send_agent_title(&daemon, &wake, "The agent's last").await;
    daemon.prompt("After the agent's last title").await;
    let persons = ("The person's".to_string(), LabelOrigin::Renamed);
    assert_eq!(daemon.title().await, persons);
    assert_eq!(restored(&daemon).await, persons);
}

const ASK: &str = "Name this session with rename_session.";

/// A person's `Stop` hook: it logs what it read, and once `dir/go` exists asks for a name
/// unless the session has one of the person's or a generated one.
fn asking_for_a_name(dir: &Path) -> Hook {
    let at = |name: &str| shell_words::quote(dir.join(name).to_str().unwrap()).into_owned();
    let (log, go) = (at("stops.jsonl"), at("go"));
    command_hook(
        HookEvent::Stop,
        &format!(
            "input=$(cat); while [ ! -e {go} ]; do sleep 0.02; done; \
             case \"$input\" in \
             *'\"title_source\":\"person\"'*|*'\"title_source\":\"generated\"'*) ;; \
             *) echo '{{\"decision\":\"continue\",\"reason\":\"{ASK}\"}}' ;; esac; \
             printf '%s\\n' \"$input\" >> {log}"
        ),
    )
}

fn handed(prompts: &PromptLog) -> Vec<String> {
    let blocks = prompts.prompts().into_iter().flatten();
    blocks
        .map(|block| serde_json::to_value(block).expect("encodes")["text"].clone())
        .map(|text| text.as_str().expect("a text block").to_string())
        .collect()
}

impl Daemon {
    fn sources_read(&self) -> Vec<TitleSource> {
        let log = std::fs::read_to_string(self.dir.path().join("stops.jsonl")).unwrap_or_default();
        log.lines()
            .map(|line| serde_json::from_str::<Value>(line).expect("one input a line"))
            .map(|input| serde_json::from_value(input["title_source"].clone()).expect("a source"))
            .collect()
    }

    async fn until_stops(&self, count: usize) {
        until("the hook read each turn's end", async || {
            self.sources_read().len() >= count && self.turns().await >= count
        })
        .await;
    }
}

#[tokio::test]
async fn a_turn_end_hook_asks_until_the_agent_names_the_session() {
    use TitleSource::{Person, Prompt};
    let dir = tempfile::tempdir().unwrap();
    let hook = asking_for_a_name(dir.path());
    let (gate, prompts) = (Gate::closed(), PromptLog::new());
    gate.open();
    let (daemon, _wake) = woken_with(dir, vec![hook], Some(gate.clone()), &prompts).await;

    daemon.let_it_go();
    daemon.prompt("work").await;
    daemon.until_stops(2).await;
    assert_eq!(handed(&prompts), ["work", ASK], "asked once a chain");

    std::fs::remove_file(daemon.dir.path().join("go")).expect("removed");
    daemon.prompt("more").await;
    gate.close();
    daemon.let_it_go();
    until("the agent is asked again", async || {
        handed(&prompts).len() == 4
    })
    .await;
    daemon
        .rename_self(Some("🏷️ Named by the agent"))
        .await
        .expect("renames");
    gate.open();
    daemon.until_stops(4).await;

    daemon.prompt("later").await;
    daemon.until_stops(5).await;
    daemon.prompt("last").await;
    daemon.until_stops(6).await;
    assert_eq!(
        handed(&prompts),
        ["work", ASK, "more", ASK, "later", "last"]
    );
    assert_eq!(
        daemon.sources_read(),
        [Prompt, Prompt, Prompt, Person, Person, Person]
    );
    let named = ("🏷️ Named by the agent".to_string(), LabelOrigin::Renamed);
    assert_eq!(daemon.title().await, named);
}

#[tokio::test]
async fn a_turn_end_hook_asks_over_an_agents_own_title_and_not_over_a_generated_one() {
    use TitleSource::{Agent, Generated};
    let dir = tempfile::tempdir().unwrap();
    let hooks = vec![asking_for_a_name(dir.path()), answering("Generated")];
    let prompts = PromptLog::new();
    let (daemon, wake) = woken_with(dir, hooks, None, &prompts).await;
    daemon.let_it_go();

    agent_titles(&daemon, &wake, "The agent's").await;
    daemon.prompt("work").await;
    daemon.until_stops(2).await;
    daemon.rename_self(None).await.expect("titled");
    daemon.prompt("later").await;
    daemon.until_stops(3).await;
    daemon.prompt("last").await;
    daemon.until_stops(4).await;

    assert_eq!(handed(&prompts), ["work", ASK, "later", "last"]);
    assert_eq!(daemon.sources_read(), [Agent, Agent, Generated, Generated]);
}

/// Counts each run in `dir/runs`, and fails while `dir/broken` exists.
fn counted(dir: &Path, title: &str) -> Hook {
    let at = |name: &str| shell_words::quote(dir.join(name).to_str().unwrap()).into_owned();
    let (runs, broken) = (at("runs"), at("broken"));
    titling(&format!(
        "echo run >> {runs}; if [ -e {broken} ]; then exit 1; fi; \
         echo '{{\"title\": \"{title}\"}}'"
    ))
}

impl Daemon {
    /// Turns `[sessions] auto-title` on.
    fn titling_by_itself(self) -> Self {
        let config = UserConfig::parse("[sessions]\nauto-title = true", Path::new("config.toml"))
            .expect("parses");
        let secrets = SecretStore::at(self.dir.path().join("secrets.json"));
        let setup = DeclaredSetup::from_config(&config, &secrets);
        self.state.extensions.declare(setup);
        self
    }

    fn runs(&self) -> usize {
        std::fs::read_to_string(self.dir.path().join("runs")).map_or(0, |runs| runs.lines().count())
    }

    async fn until_titled(&self, title: &str) {
        until("the session is titled", async || {
            self.title().await == (title.to_string(), LabelOrigin::Generated)
        })
        .await;
    }
}

#[tokio::test]
async fn auto_title_names_a_session_once_with_no_turn_spent() {
    let dir = tempfile::tempdir().unwrap();
    let hook = counted(dir.path(), "Parser");
    let stub = ConfigOptionsStub::new().declaring_a_mode();
    let daemon = daemon_in(dir, stub.clone(), vec![hook])
        .await
        .titling_by_itself();

    daemon.prompt("Fix the parser").await;
    daemon.until_titled("Parser").await;
    daemon.prompt("Now the lexer").await;
    daemon.prompt("And the docs").await;

    assert_eq!(daemon.runs(), 1);
    assert_eq!(stub.turns().len(), 3, "the person's own turns alone");
}

#[tokio::test]
async fn auto_title_asks_the_sessions_own_agent_where_no_hook_answers() {
    let daemon = daemon(Vec::new()).await.titling_by_itself();
    daemon.prompt("Fix the parser").await;
    daemon.until_titled(SAID).await;
}

#[tokio::test]
async fn auto_title_is_off_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let hook = counted(dir.path(), "Parser");
    let stub = ConfigOptionsStub::new().declaring_a_mode();
    let daemon = daemon_in(dir, stub, vec![hook]).await;

    daemon.prompt("Fix the parser").await;
    daemon.prompt("Now the lexer").await;

    let prompts = ("Fix the parser".to_string(), LabelOrigin::Prompt);
    assert_eq!(daemon.title().await, prompts);
    assert_eq!(daemon.runs(), 0);
}

#[tokio::test]
async fn auto_title_replaces_an_agents_title_and_never_a_persons() {
    let dir = tempfile::tempdir().unwrap();
    let hook = counted(dir.path(), "Parser");
    let (daemon, wake) = woken(dir, vec![hook]).await;
    let daemon = daemon.titling_by_itself();
    agent_titles(&daemon, &wake, "The agent's").await;
    daemon.prompt("Fix the parser").await;
    daemon.until_titled("Parser").await;

    let dir = tempfile::tempdir().unwrap();
    let hook = counted(dir.path(), "Parser");
    let stub = ConfigOptionsStub::new().declaring_a_mode();
    let daemon = daemon_in(dir, stub, vec![hook]).await.titling_by_itself();
    daemon.give("Typed").await;
    daemon.prompt("Fix the parser").await;
    daemon.prompt("Now the lexer").await;
    let persons = ("Typed".to_string(), LabelOrigin::Renamed);
    assert_eq!(daemon.title().await, persons);
    assert_eq!(daemon.runs(), 0);
}

#[tokio::test]
async fn auto_title_tries_again_at_the_next_turn_end_after_a_failure() {
    let dir = tempfile::tempdir().unwrap();
    let hook = counted(dir.path(), "Parser");
    let stub = ConfigOptionsStub::new().declaring_a_mode();
    let daemon = daemon_in(dir, stub, vec![hook]).await.titling_by_itself();
    let broken = daemon.dir.path().join("broken");
    std::fs::write(&broken, "").unwrap();
    daemon.prompt("Fix the parser").await;
    until("the hook failed", async || daemon.runs() == 1).await;
    assert_eq!(daemon.title().await.1, LabelOrigin::Prompt);
    std::fs::remove_file(broken).unwrap();

    until("a later turn's end titles it", async || {
        daemon.prompt("Again").await;
        daemon.title().await == ("Parser".to_string(), LabelOrigin::Generated)
    })
    .await;
}

#[tokio::test]
async fn auto_title_generates_one_title_at_a_time() {
    let dir = tempfile::tempdir().unwrap();
    let hook = held_then(dir.path(), "First", "Second");
    let stub = ConfigOptionsStub::new().declaring_a_mode();
    let daemon = daemon_in(dir, stub, vec![hook]).await.titling_by_itself();
    daemon.prompt("Fix the parser").await;
    daemon.first_run_began().await;

    daemon.prompt("Now the lexer").await;
    daemon.prompt("And the docs").await;
    assert_eq!(daemon.title().await.1, LabelOrigin::Prompt);
    daemon.let_it_go();

    daemon.until_titled("First").await;
}
