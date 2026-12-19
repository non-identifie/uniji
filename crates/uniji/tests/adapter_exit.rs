//! What a session is told when its hosted adapter exits under it, read from the built binary.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use uniji_adapter_host::hosted::AdapterSpawn;
use uniji_daemon::ipc::handle_request;
use uniji_protocol::entry::{EntryBody, ErrorBody, SessionFailure};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse,
};
use uniji_protocol::{RpcError, error_code};

type Events = tokio::sync::broadcast::Receiver<uniji_daemon::sequence::SequencedEvent>;

struct Prompted {
    dir: tempfile::TempDir,
    state: std::sync::Arc<uniji_daemon::state::SharedState>,
    events: Events,
    session_id: String,
}

struct Exit {
    /// The `lost` row's `lastError`.
    message: String,
    entry: ErrorBody,
    turn_error: RpcError,
    /// The transcript ahead of the error.
    before: Vec<EntryBody>,
}

/// An adapter that opens one session and runs `on_prompt` when prompted.
fn stub_adapter(dir: &Path, on_prompt: &str) -> String {
    let script = dir.join("adapter.sh");
    let text = r#"answer() { printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$id" "$1"; }
while IFS= read -r line; do
  id=$(printf '%s' "$line" | sed -E 's/^[^{]*[{][^{]*"id":("[^"]*"|[0-9]+).*/\1/')
  case "$line" in
    *'"method":"initialize"'*) answer '{"protocolVersion":1}' ;;
    *'"method":"session/new"'*) answer '{"sessionId":"acp"}' ;;
    *'"method":"session/prompt"'*) ON_PROMPT ;;
  esac
done
"#;
    std::fs::write(&script, text.replace("ON_PROMPT", on_prompt)).expect("the stub adapter");
    format!("sh {}", script.display())
}

fn hosted(dir: &Path) -> AdapterSpawn {
    AdapterSpawn::Hosted {
        program: PathBuf::from(env!("CARGO_BIN_EXE_uniji")),
        hosts_dir: dir.join("hosts"),
        idle_timeout: Duration::from_secs(1),
    }
}

async fn prompted(on_prompt: &str) -> Prompted {
    prompted_under(on_prompt, hosted).await
}

async fn prompted_under(on_prompt: &str, spawn: fn(&Path) -> AdapterSpawn) -> Prompted {
    prompted_with(on_prompt, spawn, |_| {}).await
}

async fn prompted_with(
    on_prompt: &str,
    spawn: fn(&Path) -> AdapterSpawn,
    before: fn(&uniji_daemon::state::SharedState),
) -> Prompted {
    let dir = tempfile::tempdir().expect("tempdir");
    let runner = uniji_daemon::acp::command_runner(
        stub_adapter(dir.path(), on_prompt),
        PathBuf::from("/tmp/uniji-declared.sock"),
        spawn(dir.path()),
    );
    let (state, events) = uniji_daemon::testing::harness(vec![("stub".to_string(), runner)]);
    before(&state);
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        &state,
    )
    .await
    .expect("a session");
    let session_id = serde_json::from_value::<NewSessionResponse>(created)
        .expect("a session id")
        .session_id
        .to_string();
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(session_id.clone(), "hi".to_string())),
        &state,
    )
    .await
    .expect("the prompt is taken");
    Prompted {
        dir,
        state,
        events,
        session_id,
    }
}

async fn transcript(prompted: &Prompted) -> Vec<EntryBody> {
    let opened = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: prompted.session_id.clone(),
            limit: None,
        }),
        &prompted.state,
    )
    .await
    .expect("the session opens");
    serde_json::from_value::<OpenSessionResponse>(opened)
        .expect("a transcript")
        .transcript
        .into_iter()
        .map(|entry| entry.body)
        .collect()
}

/// The turn's error, and the `lost` row's `lastError` once the row is announced.
async fn turn_error(prompted: &mut Prompted) -> (RpcError, Option<String>) {
    let mut message = None;
    let turn_error = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let event = prompted
                .events
                .recv()
                .await
                .expect("the events stay open")
                .event;
            if let Event::SessionChanged(changed) = &event
                && *changed.session.status() == uniji_protocol::session::SessionState::Lost
            {
                message.clone_from(&changed.session.uniji.last_error);
            }
            if let Some(error) = event.turn_end().and_then(|ended| ended.error.clone()) {
                return error;
            }
        }
    })
    .await
    .expect("the turn ends in an error");
    (turn_error, message)
}

async fn exit_mid_turn(on_prompt: &str) -> Exit {
    let mut prompted = prompted(on_prompt).await;
    let (turn_error, message) = turn_error(&mut prompted).await;
    // A second end would come after the first one is announced.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut transcript = transcript(&prompted).await;
    let (Some(EntryBody::TurnEnd(_)), Some(EntryBody::Error(entry))) =
        (transcript.pop(), transcript.pop())
    else {
        panic!("the turn ends on an error");
    };
    let kept: Vec<_> = std::fs::read_dir(prompted.dir.path().join("hosts"))
        .expect("the hosts dir")
        .filter_map(|file| Some(file.ok()?.file_name()))
        .filter(|name| name.to_string_lossy().contains(".log"))
        .collect();
    assert!(
        kept.is_empty(),
        "the host left {kept:?} {message:?} {entry:?} {turn_error:?}"
    );
    Exit {
        message: message.expect("the exit is announced"),
        entry,
        turn_error,
        before: transcript,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_exit_is_told_by_its_code_and_its_last_stderr_lines() {
    let exit =
        exit_mid_turn("printf 'loading the model\\n\\033[31mno space left\\033[0m\\n' >&2; exit 3")
            .await;

    let headline = "agent \"stub\" exited with code 3";
    let details = "loading the model\nno space left";
    assert_eq!(exit.message, format!("{headline}\n{details}"));
    assert_eq!(exit.entry.message, headline);
    assert_eq!(
        exit.entry.code,
        Some(error_code::AGENT_UNAVAILABLE.to_string())
    );
    let failure = SessionFailure {
        category: "connection".to_string(),
        reason: None,
        details: Some(details.to_string()),
        actions: Vec::new(),
        resets_at: None,
    };
    assert_eq!(exit.entry.failure.as_ref(), Some(&failure));
    assert_eq!(exit.turn_error.code, error_code::AGENT_UNAVAILABLE);
    assert_eq!(exit.turn_error.message, headline);
    assert_eq!(
        exit.turn_error
            .data
            .and_then(|data| data.get("sessionFailure").cloned()),
        serde_json::to_value(failure).ok()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn stderr_is_redacted_before_any_surface_shows_it() {
    let shaped = format!("ghp_{}", "a1B2".repeat(6));
    let exit = exit_mid_turn(&format!(
        "printf 'auth with {shaped}\\nat commit {sha}\\nauth_token: missing\\nall clean\\n' >&2; exit 2",
        sha = "0123456789abcdef".repeat(2),
    ))
    .await;

    let details = "auth with [redacted]\nat commit 0123456789abcdef0123456789abcdef\nauth_token: missing\nall clean";
    let recorded = exit.entry.failure.and_then(|failure| failure.details);
    assert_eq!(recorded.as_deref(), Some(details));
    let told = exit
        .turn_error
        .data
        .and_then(|data| data.pointer("/sessionFailure/details").cloned());
    assert_eq!(told, Some(serde_json::json!(details)));
    assert_eq!(
        exit.message,
        format!("agent \"stub\" exited with code 2\n{details}")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_clean_exit_with_nothing_on_stderr_is_one_sentence() {
    let exit = exit_mid_turn("exit 0").await;

    let headline = "agent \"stub\" exited with code 0";
    assert_eq!(exit.message, headline);
    assert_eq!(exit.entry.message, headline);
    assert_eq!(exit.entry.failure, None);
    assert_eq!(exit.turn_error.data, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_adapter_is_told_by_its_signal() {
    let exit = exit_mid_turn("kill -KILL $$").await;

    assert_eq!(
        exit.entry.message,
        "agent \"stub\" was ended by signal 9 (SIGKILL)"
    );
    assert_eq!(exit.entry.failure, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_adapter_whose_host_died_with_it_leaves_the_turn_unavailable() {
    let exit = exit_mid_turn("kill -KILL $PPID; exit 1").await;

    assert_eq!(exit.entry.message, "agent \"stub\" exited");
    assert_eq!(
        exit.entry.code,
        Some(error_code::AGENT_UNAVAILABLE.to_string())
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_stderr_is_cut_to_its_last_lines() {
    let exit = exit_mid_turn(
        "i=0; while [ $i -lt 400 ]; do printf 'line %s of a long and chatty stack trace\\n' $i >&2; i=$((i+1)); done; exit 1",
    )
    .await;

    let details = exit
        .entry
        .failure
        .and_then(|failure| failure.details)
        .expect("the last lines");
    assert!(details.ends_with("line 399 of a long and chatty stack trace"));
    assert!(details.lines().count() <= 20, "{details}");
    assert!(details.chars().count() <= 2000, "{details}");
    assert!(exit.message.ends_with(&details));
}

/// A child the adapter left behind holds its stdout and stderr open past its exit.
#[tokio::test(flavor = "multi_thread")]
async fn a_child_holding_the_pipes_open_does_not_hide_the_exit() {
    let exit = exit_mid_turn("sleep 60 & echo crashed >&2; exit 4").await;

    assert_eq!(exit.message, "agent \"stub\" exited with code 4\ncrashed");
}

#[tokio::test(flavor = "multi_thread")]
async fn what_the_agent_sent_before_it_died_is_ahead_of_the_error() {
    let chunk = r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"%s "}}}}"#;
    let exit = exit_mid_turn(&format!(
        "i=0; while [ $i -lt 300 ]; do printf '{chunk}\n' $i; i=$((i+1)); done; exit 1"
    ))
    .await;

    let said = serde_json::to_string(&exit.before).expect("serializes");
    assert!(said.contains("\"299 \""), "{said}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_the_agent_started_ends_once_when_its_adapter_exits() {
    let chunk = r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"woken"}}}}"#;
    let exit = exit_mid_turn(&format!(
        "answer '{{\"stopReason\":\"end_turn\"}}'; sleep 0.5; printf '{chunk}\\n'; sleep 0.5; exit 1"
    ))
    .await;

    let ends = exit
        .before
        .iter()
        .filter(|body| matches!(body, EntryBody::TurnEnd(_)))
        .count();
    assert_eq!(ends, 1, "{:?}", exit.before);
    assert_eq!(exit.entry.message, "agent \"stub\" exited with code 1");
}

/// `uniji run --ephemeral` spawns its adapter directly, with no host to report the exit,
/// so a hang-up ends the turn rather than a wait for a report that cannot come. The
/// connection's end is held, so it cannot close the turn first.
#[tokio::test(flavor = "multi_thread")]
async fn an_unhosted_hang_up_ends_the_turn_without_waiting_for_a_report() {
    let started = std::time::Instant::now();
    let mut prompted = prompted_with(
        "exec >&-; sleep 30",
        |_| AdapterSpawn::Direct,
        |state| state.fixtures.connection_end.arm(),
    )
    .await;
    let (turn_error, _) = turn_error(&mut prompted).await;
    prompted.state.fixtures.connection_end.release();

    let waited = started.elapsed();
    assert!(
        waited < Duration::from_secs(5),
        "the turn waited {waited:?} for a host's report, then ended on {turn_error:?}"
    );
    let reason = turn_error
        .data
        .as_ref()
        .and_then(|data| data.get("reason"))
        .cloned();
    assert_eq!(
        reason,
        Some(serde_json::json!("incoming_transport_closed")),
        "the connection's end closed the turn, not the hang-up: {turn_error:?}"
    );
}

/// The protocol's accounts page, § An agent's sign-in: no browser opens on the daemon's host.
#[tokio::test]
async fn an_adapter_however_spawned_is_told_to_open_no_browser() {
    const SAVES_IT: &str = r#"printf '%s' "${NO_BROWSER-unset}" > "$(dirname "$0")/seen"
    answer '{"stopReason":"end_turn"}'"#;
    for spawn in [
        hosted,
        (|_| AdapterSpawn::Direct) as fn(&Path) -> AdapterSpawn,
    ] {
        let prompted = prompted_under(SAVES_IT, spawn).await;
        let seen = prompted.dir.path().join("seen");
        let told = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                match std::fs::read_to_string(&seen) {
                    Ok(told) if !told.is_empty() => return told,
                    _ => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            }
        });
        assert_eq!(told.await.expect("the adapter was prompted"), "1");
    }
}
