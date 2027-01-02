//! `uniji session answer`, run as typed against a daemon of stub agents that ask.

use crate::common::{self, TestDaemon};

use std::path::Path;
use std::time::Duration;

use uniji_cli::exit::code_of;
use uniji_cli::session::{self, StartRequest, Until};
use uniji_cli::{SessionContext, run_session_argv};
use uniji_daemon::testing::{
    ElicitationLog, ElicitationShape, PermissionLog, asking_stub_runner, eliciting_stub_runner,
    writing_main,
};

const SOON: Duration = Duration::from_secs(5);

fn outside(_: &str) -> Option<String> {
    None
}

fn inside(name: &str) -> Option<String> {
    match name {
        "UNIJI_ADAPTER" => Some("default".to_string()),
        "UNIJI_GENERATION" => Some("1".to_string()),
        _ => None,
    }
}

async fn asking(log: &PermissionLog) -> (TestDaemon, String) {
    let runner = asking_stub_runner("ask", log.clone(), writing_main());
    waiting(common::start_daemon(runner).await).await
}

async fn eliciting(log: &ElicitationLog, shape: ElicitationShape) -> (TestDaemon, String) {
    let runner = eliciting_stub_runner("elicit", log.clone(), shape, Duration::ZERO);
    waiting(common::start_daemon(runner).await).await
}

/// A session of `daemon` whose first turn waits on the person.
async fn waiting(daemon: TestDaemon) -> (TestDaemon, String) {
    let mut out = Vec::new();
    let request = StartRequest {
        cwd: std::env::temp_dir(),
        prompt: Some("go".to_string()),
        ..StartRequest::default()
    };
    session::start(
        &daemon.instance,
        &daemon.wanted,
        request,
        &outside,
        true,
        &mut out,
    )
    .await
    .expect("the session starts");
    let started: serde_json::Value = serde_json::from_slice(&out).expect("json");
    let id = started["sessionId"].as_str().expect("an id").to_string();
    let error = reached(&daemon, &id, Until::RequiresAction)
        .await
        .expect_err("the turn waits on the person");
    assert_eq!(code_of(&error), 6, "{error:#}");
    (daemon, id)
}

async fn reached(daemon: &TestDaemon, id: &str, until: Until) -> anyhow::Result<()> {
    let socket = daemon.instance.socket();
    session::wait(&socket, id, until, Some(SOON), false, &mut Vec::new()).await
}

async fn run_in(
    daemon: &TestDaemon,
    env: session::Env<'_>,
    id: &str,
    arguments: &[&str],
) -> anyhow::Result<String> {
    let context = SessionContext {
        instance: &daemon.instance,
        wanted: Some(&daemon.wanted),
        env,
        cwd: Path::new("/"),
    };
    let mut out = Vec::new();
    let verb = ["uniji", "session", "answer", id];
    run_session_argv(verb.iter().chain(arguments), &context, &mut out).await?;
    Ok(String::from_utf8(out).expect("utf-8"))
}

async fn run(daemon: &TestDaemon, id: &str, arguments: &[&str]) -> anyhow::Result<String> {
    run_in(daemon, &outside, id, arguments).await
}

async fn refused(daemon: &TestDaemon, id: &str, arguments: &[&str]) -> (u8, String) {
    let error = run(daemon, id, arguments).await.expect_err("refused");
    (code_of(&error), format!("{error:#}"))
}

async fn listed(daemon: &TestDaemon, id: &str) -> serde_json::Value {
    serde_json::from_str(&run(daemon, id, &["--json"]).await.expect("printed")).expect("json")
}

/// The ids of what `id` waits on, permissions first.
async fn pending(daemon: &TestDaemon, id: &str) -> Vec<String> {
    let listed = listed(daemon, id).await;
    [
        ("pendingPermissions", "permissionId"),
        ("pendingElicitations", "elicitationId"),
    ]
    .iter()
    .flat_map(|(member, key)| {
        listed[member]
            .as_array()
            .expect("a list")
            .iter()
            .map(move |asked| asked[key].as_str().expect("an id").to_string())
    })
    .collect()
}

#[tokio::test]
async fn a_permission_is_printed_with_its_options_and_answered_by_one() {
    let log = PermissionLog::new();
    let (daemon, id) = asking(&log).await;

    let listed = listed(&daemon, &id).await;
    assert_eq!(listed["sessionId"], id);
    let options = &listed["pendingPermissions"][0]["options"];
    assert_eq!(options[1]["optionId"], "always");
    let request = pending(&daemon, &id).await.remove(0);
    let printed = run(&daemon, &id, &[]).await.expect("printed");
    for said in [
        &format!("permission {request}\n  Write src/main.rs\n"),
        "src/main.rs\n",
        "proposes:\n    | Replacing the entry point\n",
        "    | +fn main() {}\n",
        "--pick allow  Allow\n",
        "--pick reject  Reject\n",
        &format!("--request {request} --pick <OPTION>"),
    ] {
        assert!(printed.contains(said), "{said} in {printed}");
    }

    let (code, said) = refused(&daemon, &id, &["--pick", "maybe"]).await;
    assert_eq!(code, 2, "{said}");
    assert!(
        said.contains("allow (Allow), always (Always allow)"),
        "{said}"
    );
    let (code, said) = refused(&daemon, &id, &["--accept"]).await;
    assert_eq!(code, 2, "{said}");
    assert!(log.outcomes().is_empty(), "nothing refused was sent");

    let said = run(&daemon, &id, &["--pick", "always allow"]).await;
    assert_eq!(
        said.expect("answered"),
        format!("Answered {request}: Always allow\n")
    );
    reached(&daemon, &id, Until::Idle)
        .await
        .expect("the turn goes on to its end");
    assert_eq!(log.selected(), ["always"]);
}

#[tokio::test]
async fn a_question_is_printed_with_its_fields_and_answered_with_their_values() {
    let log = ElicitationLog::new();
    let (daemon, id) = eliciting(&log, ElicitationShape::Typed).await;

    let request = pending(&daemon, &id).await.remove(0);
    let printed = run(&daemon, &id, &[]).await.expect("printed");
    for said in [
        &format!("question {request}\n  A few questions before I continue\n"),
        "--field n=  a number, required\n    How many retries\n",
        "--field count=  a whole number\n",
        "--field ok=  true or false\n",
    ] {
        assert!(printed.contains(said), "{said} in {printed}");
    }

    for (arguments, field) in [
        (&["--accept"][..], "n"),
        (&["--accept", "--field", "n=many"][..], "n"),
        (
            &["--accept", "--field", "n=1", "--field", "count=1.5"][..],
            "count",
        ),
        (
            &["--accept", "--field", "n=1", "--field", "speed=2"][..],
            "speed",
        ),
    ] {
        let (code, said) = refused(&daemon, &id, arguments).await;
        assert_eq!(code, 2, "{said}");
        assert!(said.starts_with(&format!("--field {field}: ")), "{said}");
    }
    let (code, said) = refused(&daemon, &id, &["--pick", "allow"]).await;
    assert_eq!(code, 2, "{said}");
    assert!(log.responses().is_empty(), "nothing refused was sent");

    let fields = ["--accept", "--field", "n=2.5", "--field", "ok=no"];
    run(&daemon, &id, &fields).await.expect("answered");
    reached(&daemon, &id, Until::Idle)
        .await
        .expect("the turn goes on to its end");
    let responses = serde_json::to_value(log.responses()).expect("json");
    assert_eq!(
        responses,
        serde_json::json!([{"action": "accept", "content": {"n": 2.5, "ok": false}}])
    );
}

#[tokio::test]
async fn a_request_is_declined_or_dismissed_as_itself() {
    for (argument, action) in [("--decline", "decline"), ("--cancel", "cancel")] {
        let log = ElicitationLog::new();
        let (daemon, id) = eliciting(&log, ElicitationShape::Claude).await;
        run(&daemon, &id, &[argument]).await.expect("answered");
        reached(&daemon, &id, Until::Idle).await.expect("goes on");
        let responses = serde_json::to_value(log.responses()).expect("json");
        assert_eq!(responses, serde_json::json!([{"action": action}]));
    }

    let log = PermissionLog::new();
    let (daemon, id) = asking(&log).await;
    let (code, said) = refused(&daemon, &id, &["--decline"]).await;
    assert_eq!(code, 2, "{said}");
    run(&daemon, &id, &["--cancel"]).await.expect("dismissed");
    reached(&daemon, &id, Until::Idle).await.expect("goes on");
    let outcomes = serde_json::to_value(log.outcomes()).expect("json");
    assert_eq!(outcomes, serde_json::json!([{"outcome": "cancelled"}]));
}

#[tokio::test]
async fn with_several_pending_only_the_one_named_is_answered() {
    let (daemon, id) = eliciting(&ElicitationLog::new(), ElicitationShape::Exiting).await;
    let both = tokio::time::timeout(SOON, async {
        loop {
            let pending = pending(&daemon, &id).await;
            if pending.len() == 2 {
                return pending;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both are raised");

    let (code, said) = refused(&daemon, &id, &["--decline"]).await;
    assert_eq!(code, 2, "{said}");
    assert!(both.iter().all(|request| said.contains(request)), "{said}");
    assert_eq!(pending(&daemon, &id).await, both, "neither was answered");

    run(&daemon, &id, &["--request", &both[1], "--decline"])
        .await
        .expect("answered");
    assert_eq!(pending(&daemon, &id).await, both[..1]);
}

#[tokio::test]
async fn a_permission_answered_elsewhere_or_withdrawn_exits_11_saying_so() {
    let (daemon, id) = asking(&PermissionLog::new()).await;
    let request = pending(&daemon, &id).await.remove(0);
    let named = ["--request", &request, "--pick", "allow"];
    let (first, second) = tokio::join!(run(&daemon, &id, &named), run(&daemon, &id, &named));
    let lost = match (first, second) {
        (Ok(_), Err(lost)) | (Err(lost), Ok(_)) => lost,
        both => panic!("one answer wins: {both:?}"),
    };
    assert_eq!(code_of(&lost), 11, "{lost:#}");
    assert_eq!(
        format!("{lost:#}"),
        format!("{request} was already answered: Allow")
    );
    reached(&daemon, &id, Until::Idle).await.expect("goes on");
    let (code, said) = refused(&daemon, &id, &named).await;
    assert_eq!(code, 11, "{said}");
    assert!(said.ends_with("was already answered: Allow"), "{said}");
    let (code, said) = refused(&daemon, &id, &["--pick", "allow"]).await;
    assert_eq!(code, 11, "{said}");
    let (code, said) = refused(&daemon, &id, &["--request", "nope", "--cancel"]).await;
    assert_eq!(code, 11, "{said}");
    assert!(said.contains("was never asked"), "{said}");
    let printed = run(&daemon, &id, &[]).await.expect("printed");
    assert!(printed.ends_with("waits on nothing\n"), "{printed}");

    let (daemon, id) = asking(&PermissionLog::new()).await;
    let request = pending(&daemon, &id).await.remove(0);
    session::cancel(&daemon.instance.socket(), &id, &mut Vec::new())
        .await
        .expect("cancelled");
    reached(&daemon, &id, Until::Idle).await.expect("ended");
    let named = ["--request", &request, "--pick", "allow"];
    let (code, said) = refused(&daemon, &id, &named).await;
    assert_eq!(code, 11, "{said}");
    assert!(said.contains("dismissed or withdrawn"), "{said}");
}

#[tokio::test]
async fn a_question_answered_elsewhere_or_withdrawn_exits_11_saying_so() {
    let (daemon, id) = eliciting(&ElicitationLog::new(), ElicitationShape::Claude).await;
    let request = pending(&daemon, &id).await.remove(0);
    let named = ["--request", &request, "--decline"];
    let (first, second) = tokio::join!(run(&daemon, &id, &named), run(&daemon, &id, &named));
    let lost = match (first, second) {
        (Ok(_), Err(lost)) | (Err(lost), Ok(_)) => lost,
        both => panic!("one answer wins: {both:?}"),
    };
    assert_eq!(code_of(&lost), 11, "{lost:#}");
    assert_eq!(
        format!("{lost:#}"),
        format!("{request} was already answered: declined")
    );

    let (daemon, id) = eliciting(&ElicitationLog::new(), ElicitationShape::Abandoning).await;
    reached(&daemon, &id, Until::Idle).await.expect("ended");
    let mut printed = Vec::new();
    let turns = std::num::NonZeroU32::new(1);
    let socket = daemon.instance.socket();
    session::tail(&socket, &id, turns, true, &mut printed, &mut Vec::new())
        .await
        .expect("read");
    let turn: serde_json::Value = serde_json::from_slice(&printed).expect("json");
    let request = turn["transcript"]
        .as_array()
        .expect("entries")
        .iter()
        .find_map(|entry| entry["body"]["elicitationId"].as_str())
        .expect("it was asked")
        .to_string();
    let (code, said) = refused(&daemon, &id, &["--request", &request, "--decline"]).await;
    assert_eq!(code, 11, "{said}");
    assert!(said.contains("dismissed or withdrawn"), "{said}");
}

#[tokio::test]
async fn inside_a_session_it_refuses_and_says_the_person_answers() {
    let permissions = PermissionLog::new();
    let questions = ElicitationLog::new();
    let asking = asking(&permissions).await;
    let eliciting = eliciting(&questions, ElicitationShape::Claude).await;
    for ((daemon, id), arguments) in [
        (&asking, &["--pick", "allow"][..]),
        (&asking, &[][..]),
        (&eliciting, &["--accept"][..]),
        (&eliciting, &["--json"][..]),
    ] {
        let error = run_in(daemon, &inside, id, arguments)
            .await
            .expect_err("refused");
        assert_eq!(code_of(&error), 6, "{error:#}");
        assert!(
            format!("{error:#}").contains("a person answers"),
            "{error:#}"
        );
    }
    assert_eq!(permissions.outcomes().len(), 0);
    assert_eq!(questions.responses().len(), 0);
}

#[tokio::test]
async fn an_answer_is_one_and_a_field_belongs_to_an_accept() {
    let (daemon, id) = asking(&PermissionLog::new()).await;
    for arguments in [
        &["--pick", "allow", "--cancel"][..],
        &["--decline", "--field", "n=1"][..],
        &["--request", "r"][..],
        &["--cancel", "--json"][..],
        &["--accept", "--field", "n"][..],
    ] {
        let (code, said) = refused(&daemon, &id, arguments).await;
        assert_eq!(code, 2, "{arguments:?}: {said}");
    }
    let (code, said) = refused(&daemon, "gone", &["--cancel"]).await;
    assert_eq!(code, 10, "{said}");
}
