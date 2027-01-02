//! A side chat follows its parent into the archive, out of it and into deletion, until it is
//! detached: the protocol's session-setup page § Detaching a side chat.

use crate::calls::{allow, archive, is_running, prompt, row, settled, start};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_config::{Hook, HookEvent};
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    ForkLog, boot_restored, cut_reader_packages, fixture_git, forking_stub_runner, harness_at,
    harness_hooked,
};
use uniji_protocol::archive::forced_archive;
use uniji_protocol::daemon::{ArchiveSelfRequest, DaemonRequest};
use uniji_protocol::event::Event;
use uniji_protocol::meta::{self, key};
use uniji_protocol::prompt::ContentBlock;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ArchiveSessionRequest, DeleteSessionRequest, DetachRequest, ForkSessionRequest,
    ForkSessionResponse, ListSessionsRequest, ListSessionsResponse, NewSessionRequest, NewWorktree,
    OriginKind, SessionId, SessionInfo, SessionNewMeta, SetParentRequest, SideChat,
    SideChatRequest, UnarchiveSessionRequest,
};
use uniji_protocol::{RpcError, error_code};

use crate::support::{archived, command_hook};
use crate::worktree_removal::sweep;

const SOON: Duration = Duration::from_secs(5);

const TIED: Option<SideChat> = Some(SideChat { detachable: true });

fn runners(log: &ForkLog) -> Vec<(String, uniji_daemon::adapter::AdapterRunner)> {
    let name = cut_reader_packages()[0].clone();
    vec![(
        "agent".to_string(),
        forking_stub_runner("acp", name, log.clone()),
    )]
}

/// A parent with one answered turn, and what its side chats are made from.
struct Family {
    state: Arc<SharedState>,
    log: ForkLog,
    parent: SessionId,
    dir: tempfile::TempDir,
}

async fn family() -> Family {
    family_guarded(Vec::new()).await
}

async fn family_guarded(hooks: Vec<Hook>) -> Family {
    let dir = tempfile::tempdir().expect("temp dir");
    let log = ForkLog::new();
    let sessions_dir = dir.path().join("data/sessions");
    std::fs::create_dir_all(&sessions_dir).expect("the sessions dir");
    let (state, _events) = if hooks.is_empty() {
        harness_at(sessions_dir, runners(&log))
    } else {
        harness_hooked(sessions_dir, runners(&log), hooks)
    };
    let parent = parent_in(&state, NewSessionRequest::default()).await;
    Family {
        state,
        log,
        parent,
        dir,
    }
}

async fn family_in_a_worktree() -> Family {
    let mut family = family().await;
    let root = repository(family.dir.path());
    let request = NewSessionRequest {
        cwd: Some(root),
        ..NewSessionRequest::default()
    }
    .with_worktree(NewWorktree {});
    family.parent = parent_in(&family.state, request).await;
    family
}

fn repository(tmp: &Path) -> PathBuf {
    let root = tmp.join("project");
    std::fs::create_dir(&root).expect("the repo dir");
    std::fs::write(root.join("f"), "x").expect("a file");
    for args in [
        &["init", "-q", "-b", "main"][..],
        &["add", "-A"],
        &["commit", "-qm", "first"],
    ] {
        let made = fixture_git(&root).args(args).output().expect("git runs");
        assert!(made.status.success(), "git {args:?}: {made:?}");
    }
    root
}

async fn parent_in(state: &Arc<SharedState>, request: NewSessionRequest) -> SessionId {
    let parent = started(state, request).await;
    prompt(state, &parent, "one").await;
    settled(state, &parent).await;
    parent
}

async fn started(state: &Arc<SharedState>, request: NewSessionRequest) -> SessionId {
    start(state, request.with_adapter("agent".to_string())).await
}

impl Family {
    async fn side_chat(&self) -> SessionId {
        let chat = self.busy_side_chat("why?").await;
        settled(&self.state, &chat).await;
        chat
    }

    async fn busy_side_chat(&self, text: &str) -> SessionId {
        let request = ForkSessionRequest::new(self.parent.clone())
            .with_side_chat(SideChatRequest::default())
            .with_prompt(vec![ContentBlock::from(text)]);
        self.forked(request).await
    }

    async fn forked(&self, request: ForkSessionRequest) -> SessionId {
        let made = asked(&self.state, ClientRequest::Fork(request))
            .await
            .expect("forks");
        serde_json::from_value::<ForkSessionResponse>(made)
            .expect("decodes")
            .session_id
            .to_string()
    }

    async fn started_by_the_parent(&self) -> SessionId {
        let mut request = NewSessionRequest::default();
        meta::update(
            &mut request.meta,
            key::SESSION_NEW,
            |held: &mut SessionNewMeta| held.parent = Some(self.parent.clone()),
        );
        started(&self.state, request).await
    }

    async fn detached_side_chat(&self) -> SessionId {
        let chat = self.side_chat().await;
        detach(&self.state, &chat).await.expect("detaches");
        chat
    }
}

async fn asked(state: &Arc<SharedState>, request: ClientRequest) -> Result<Value, RpcError> {
    handle_request(request, state).await
}

async fn detach(state: &Arc<SharedState>, session: &str) -> Result<Value, RpcError> {
    let request = DetachRequest {
        session_id: session.to_string(),
    };
    asked(state, ClientRequest::Detach(request)).await
}

async fn unarchive(state: &Arc<SharedState>, session: &str) {
    let request = UnarchiveSessionRequest::new(session.to_string());
    asked(state, ClientRequest::Unarchive(request))
        .await
        .expect("restores");
}

async fn delete(state: &Arc<SharedState>, session: &str) {
    let request = DeleteSessionRequest::new(session.to_string());
    asked(state, ClientRequest::Delete(request))
        .await
        .expect("deletes");
}

async fn set_parent(
    state: &Arc<SharedState>,
    session: &str,
    parent: Option<&str>,
) -> Result<Value, RpcError> {
    let request = SetParentRequest {
        session_id: session.to_string(),
        parent: parent.map(str::to_string),
    };
    asked(state, ClientRequest::SetParent(request)).await
}

async fn listed(state: &Arc<SharedState>, session: &str) -> Option<SessionInfo> {
    let request = ClientRequest::ListSessions(ListSessionsRequest::default());
    let rows = asked(state, request).await.expect("lists");
    serde_json::from_value::<ListSessionsResponse>(rows)
        .expect("decodes")
        .sessions
        .into_iter()
        .find(|row| row.id == session)
}

#[tokio::test]
async fn detaching_ends_the_tie_keeps_where_the_chat_came_from_and_is_announced() {
    let family = family().await;
    let chat = family.side_chat().await;
    assert_eq!(row(&family.state, &chat).await.uniji.side_chat, TIED);
    let mut events = family.state.events_tx.subscribe();

    let answer = detach(&family.state, &chat).await;

    assert_eq!(answer, Ok(json!({ "sessionId": chat })));
    let detached = row(&family.state, &chat).await.uniji;
    assert_eq!(detached.side_chat, None);
    assert_eq!(detached.parent.as_ref(), Some(&family.parent));
    let from = detached.origin.expect("an origin");
    assert_eq!(from.kind, OriginKind::SideChat);
    assert_eq!(from.session_id, family.parent);
    let announced = std::iter::from_fn(|| events.try_recv().ok()).any(|sequenced| {
        matches!(sequenced.event, Event::SessionChanged(changed)
            if changed.session.id == chat && changed.session.uniji.side_chat.is_none())
    });
    assert!(announced);
}

#[tokio::test]
async fn a_tie_and_its_end_survive_a_restart() {
    let family = family().await;
    let tied = family.side_chat().await;
    let detached = family.detached_side_chat().await;
    let Family {
        state,
        log,
        parent,
        dir,
    } = family;
    drop(state);

    let (state, _unsettled) = boot_restored(&dir.path().join("data/sessions"), runners(&log)).await;

    assert_eq!(row(&state, &tied).await.uniji.side_chat, TIED);
    let detached = row(&state, &detached).await.uniji;
    assert_eq!(detached.side_chat, None);
    assert_eq!(detached.parent, Some(parent));
}

#[tokio::test]
async fn only_a_tied_side_chat_is_detached() {
    let family = family().await;
    let detached = family.detached_side_chat().await;
    let started = family.started_by_the_parent().await;
    let fork = family
        .forked(ForkSessionRequest::new(family.parent.clone()))
        .await;

    for untied in [&family.parent, &detached, &started, &fork] {
        let refused = detach(&family.state, untied).await.expect_err("refused");
        assert_eq!(refused.reason(), Some("notDetachable"), "{refused:?}");
        assert_eq!(refused.code, error_code::INVALID_PARAMS);
    }
}

#[tokio::test]
async fn a_side_chat_moves_only_once_it_is_detached() {
    let family = family().await;
    let chat = family.side_chat().await;

    let refused = set_parent(&family.state, &chat, None).await;

    let refused = refused.expect_err("refused");
    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    let parent = row(&family.state, &chat).await.uniji.parent;
    assert_eq!(parent.as_ref(), Some(&family.parent));

    detach(&family.state, &chat).await.expect("detaches");
    set_parent(&family.state, &chat, None).await.expect("moves");
    assert_eq!(row(&family.state, &chat).await.uniji.parent, None);
}

#[tokio::test]
async fn archiving_and_restoring_a_parent_takes_its_tied_side_chats_alone() {
    let family = family().await;
    let tied = [family.side_chat().await, family.side_chat().await];
    let others = [
        family.detached_side_chat().await,
        family.started_by_the_parent().await,
        family
            .forked(ForkSessionRequest::new(family.parent.clone()))
            .await,
    ];

    archive(&family.state, &family.parent).await;

    for chat in &tied {
        assert!(archived(&family.state, chat).await);
    }
    for other in &others {
        assert!(!archived(&family.state, other).await);
        archive(&family.state, other).await;
    }

    unarchive(&family.state, &family.parent).await;

    for chat in &tied {
        assert!(!archived(&family.state, chat).await);
    }
    for other in &others {
        assert!(archived(&family.state, other).await);
    }
}

#[tokio::test]
async fn a_side_chat_archived_before_its_parent_stays_archived_when_the_parent_returns() {
    let family = family().await;
    let (alone, beside) = (family.side_chat().await, family.side_chat().await);
    archive(&family.state, &alone).await;
    archive(&family.state, &family.parent).await;
    assert!(archived(&family.state, &beside).await);

    unarchive(&family.state, &family.parent).await;

    assert!(archived(&family.state, &alone).await);
    assert!(!archived(&family.state, &beside).await);
}

#[tokio::test]
async fn a_restart_between_the_archive_and_the_restore_keeps_which_side_chats_return() {
    let family = family().await;
    let (alone, beside) = (family.side_chat().await, family.side_chat().await);
    archive(&family.state, &alone).await;
    archive(&family.state, &family.parent).await;
    assert!(archived(&family.state, &beside).await);
    let Family {
        state,
        log,
        parent,
        dir,
    } = family;
    drop(state);
    let (state, _unsettled) = boot_restored(&dir.path().join("data/sessions"), runners(&log)).await;

    unarchive(&state, &parent).await;

    assert!(archived(&state, &alone).await);
    assert!(!archived(&state, &beside).await);
}

#[tokio::test]
async fn prompting_an_archived_parent_restores_its_side_chats_too() {
    let family = family().await;
    let chat = family.side_chat().await;
    archive(&family.state, &family.parent).await;
    assert!(archived(&family.state, &chat).await);

    prompt(&family.state, &family.parent, "back").await;

    assert!(!archived(&family.state, &family.parent).await);
    assert!(!archived(&family.state, &chat).await);
}

#[tokio::test]
async fn deleting_a_parent_deletes_its_tied_side_chats_alone() {
    let family = family().await;
    let filed = family.side_chat().await;
    archive(&family.state, &filed).await;
    let tied = [family.side_chat().await, filed];
    let others = [
        family.detached_side_chat().await,
        family.started_by_the_parent().await,
        family
            .forked(ForkSessionRequest::new(family.parent.clone()))
            .await,
    ];

    delete(&family.state, &family.parent).await;

    for gone in tied.iter().chain([&family.parent]) {
        assert!(listed(&family.state, gone).await.is_none());
    }
    for other in &others {
        assert!(listed(&family.state, other).await.is_some());
    }
}

#[tokio::test]
async fn a_side_chat_mid_turn_is_cancelled_and_archived_with_its_parent() {
    let family = family().await;
    let chat = family.busy_side_chat("hold").await;
    assert!(is_running(&family.state, &chat).await);

    archive(&family.state, &family.parent).await;

    assert!(archived(&family.state, &chat).await);
    assert!(!is_running(&family.state, &chat).await);
}

fn holding_a_running_side_chat() -> Hook {
    command_hook(
        HookEvent::PreArchive,
        r#"grep -q '"running":true' && echo '{"decision":"deny","reason":"it works"}'; true"#,
    )
}

#[tokio::test]
async fn a_side_chat_its_own_guard_holds_stays_open_as_its_parent_is_archived() {
    let family = family_guarded(vec![holding_a_running_side_chat()]).await;
    let chat = family.busy_side_chat("hold").await;

    archive(&family.state, &family.parent).await;

    assert!(archived(&family.state, &family.parent).await);
    assert!(!archived(&family.state, &chat).await);
    assert!(is_running(&family.state, &chat).await);
}

#[tokio::test]
async fn a_forced_archive_of_a_parent_forces_its_side_chats() {
    let family = family_guarded(vec![holding_a_running_side_chat()]).await;
    let chat = family.busy_side_chat("hold").await;

    let request = forced_archive(ArchiveSessionRequest::new(family.parent.clone()));
    asked(&family.state, ClientRequest::Archive(request))
        .await
        .expect("archives");

    assert!(archived(&family.state, &chat).await);
}

/// `session`'s agent calls `archive_session`, on itself for `None`.
async fn agent_archives(
    state: &Arc<SharedState>,
    session: &str,
    other: Option<&str>,
    force: Option<bool>,
) {
    let tokens = state.extensions.session_tokens();
    let token = tokens.mint().expect("mints");
    tokens.bind(&token, session.to_string());
    let request = ArchiveSelfRequest {
        token,
        session_id: other.map(str::to_string),
        note: None,
        force,
    };
    handle_daemon_request(DaemonRequest::ArchiveSelf(request), state)
        .await
        .expect("answered");
}

async fn until_archived(state: &Arc<SharedState>, session: &str) {
    tokio::time::timeout(SOON, async {
        while !archived(state, session).await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("archives");
}

#[tokio::test]
async fn a_side_chat_archiving_its_parent_finishes_its_own_turn_first() {
    let family = family().await;
    let chat = family.busy_side_chat("hold").await;

    agent_archives(&family.state, &chat, Some(&family.parent), None).await;

    assert!(archived(&family.state, &family.parent).await);
    assert!(is_running(&family.state, &chat).await);
    let sessions = family.state.sessions.lock().await;
    assert!(sessions[&chat].is_archive_armed());
}

#[tokio::test]
async fn a_parents_worktree_waits_for_a_side_chat_that_still_runs_in_it() {
    let family = family_in_a_worktree().await;
    let tree = {
        let sessions = family.state.sessions.lock().await;
        let worktree = sessions[&family.parent].worktree.as_ref();
        worktree.expect("a worktree").path.clone()
    };
    let chat = family.busy_side_chat("hold until released").await;

    let archiving = {
        let (state, parent) = (family.state.clone(), family.parent.clone());
        tokio::spawn(async move { archive(&state, &parent).await })
    };
    until_archived(&family.state, &family.parent).await;
    sweep(&family.state).await;
    assert!(tree.exists(), "the side chat still runs in it");

    family.log.release_held();
    archiving.await.expect("joins");
    assert!(archived(&family.state, &chat).await);
    sweep(&family.state).await;
    assert!(!tree.exists());
}

struct Guarded {
    family: Family,
    notes: tempfile::TempDir,
}

/// `script` runs for the archive of the session [`Guarded::hold`] named, and no other.
async fn guarding_one(script: &str) -> Guarded {
    let notes = tempfile::tempdir().expect("temp dir");
    std::fs::write(notes.path().join("held"), "no session yet").expect("written");
    let script = format!(
        "cd '{}' && if grep -qFf held; then {script}; fi",
        notes.path().display()
    );
    let family = family_guarded(vec![command_hook(HookEvent::PreArchive, &script)]).await;
    Guarded { family, notes }
}

impl Guarded {
    fn hold(&self, session: &str) {
        std::fs::write(self.note("held"), format!("\"session_id\":\"{session}\""))
            .expect("written");
    }

    fn note(&self, name: &str) -> PathBuf {
        self.notes.path().join(name)
    }
}

async fn permission_asked(
    events: &mut tokio::sync::broadcast::Receiver<uniji_daemon::sequence::SequencedEvent>,
) -> String {
    tokio::time::timeout(SOON, async {
        loop {
            let heard = events.recv().await.expect("the bus is open");
            if let Event::PermissionRequested(requested) = heard.event {
                return requested.permission_id;
            }
        }
    })
    .await
    .expect("the agent asks")
}

const DENY: &str = r#"echo '{"decision":"deny","reason":"kept"}'"#;

#[tokio::test]
async fn an_agents_forced_archive_of_its_own_session_forces_its_side_chats_at_the_turns_end() {
    let guarded = guarding_one(DENY).await;
    let family = &guarded.family;
    let chat = family.side_chat().await;
    guarded.hold(&chat);
    let mut events = family.state.events_tx.subscribe();
    prompt(&family.state, &family.parent, "ask first").await;
    let permission_id = permission_asked(&mut events).await;

    agent_archives(&family.state, &family.parent, None, Some(true)).await;
    assert!(!archived(&family.state, &family.parent).await);
    allow(&family.state, permission_id).await;

    until_archived(&family.state, &family.parent).await;
    until_archived(&family.state, &chat).await;
}

#[tokio::test]
async fn a_side_chat_whose_agent_archives_the_parent_still_asks_its_own_guard() {
    let guarded = guarding_one(DENY).await;
    let family = &guarded.family;
    let chat = family.busy_side_chat("hold").await;
    guarded.hold(&chat);

    agent_archives(&family.state, &chat, Some(&family.parent), None).await;

    assert!(archived(&family.state, &family.parent).await);
    let sessions = family.state.sessions.lock().await;
    assert!(!sessions[&chat].is_archive_armed());
}

#[tokio::test]
async fn a_side_chat_archived_as_its_parent_returns_comes_back_too() {
    let guarded = guarding_one("touch asked; until [ -e go ]; do sleep 0.02; done").await;
    let family = &guarded.family;
    let chat = family.side_chat().await;
    guarded.hold(&chat);
    let archiving = {
        let (state, parent) = (family.state.clone(), family.parent.clone());
        tokio::spawn(async move { archive(&state, &parent).await })
    };
    tokio::time::timeout(SOON, async {
        while !guarded.note("asked").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the side chat's guard runs");

    unarchive(&family.state, &family.parent).await;
    std::fs::write(guarded.note("go"), "").expect("written");
    archiving.await.expect("joins");

    assert!(!archived(&family.state, &family.parent).await);
    assert!(!archived(&family.state, &chat).await);
}

#[tokio::test]
async fn a_parent_is_filed_after_a_side_chat_archived_in_the_same_moment() {
    let family = family().await;
    let (alone, beside) = (family.side_chat().await, family.side_chat().await);
    archive(&family.state, &alone).await;
    let same_moment = 4_102_444_800_000;
    if let Some(entry) = family.state.sessions.lock().await.get_mut(&alone) {
        entry.archived_at = Some(same_moment);
    }

    archive(&family.state, &family.parent).await;

    let filed = {
        let sessions = family.state.sessions.lock().await;
        [&family.parent, &beside].map(|session| sessions[session].archived_at)
    };
    assert_eq!(filed, [Some(same_moment + 1); 2]);
    unarchive(&family.state, &family.parent).await;
    assert!(archived(&family.state, &alone).await);
    assert!(!archived(&family.state, &beside).await);
}

#[tokio::test]
async fn a_side_chat_already_moved_elsewhere_is_tied_to_nothing() {
    let family = family().await;
    let chat = family.side_chat().await;
    let elsewhere = family.started_by_the_parent().await;
    if let Some(entry) = family.state.sessions.lock().await.get_mut(&chat) {
        entry.parent = Some(elsewhere.clone());
    }

    assert_eq!(row(&family.state, &chat).await.uniji.side_chat, None);
    delete(&family.state, &elsewhere).await;
    assert!(listed(&family.state, &chat).await.is_some());
}

/// Waits for whatever archive the session's turn was to settle.
async fn archive_settled(state: &Arc<SharedState>, session: &str) {
    settled(state, session).await;
    tokio::time::timeout(SOON, async {
        while state.sessions.lock().await[session].is_archive_armed() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the archive settles");
    // Held from the arm being taken until the archive has landed or been dropped.
    let admission = state.sessions.lock().await[session].admission.clone();
    drop(admission.write().await);
}

#[tokio::test]
async fn detaching_a_side_chat_ends_the_archive_it_waits_on_for_its_parent() {
    let family = family().await;
    let mut events = family.state.events_tx.subscribe();
    let chat = family.busy_side_chat("ask first").await;
    let permission_id = permission_asked(&mut events).await;
    agent_archives(&family.state, &chat, Some(&family.parent), None).await;

    detach(&family.state, &chat).await.expect("detaches");

    assert!(!family.state.sessions.lock().await[&chat].is_archive_armed());
    allow(&family.state, permission_id).await;
    settled(&family.state, &chat).await;
    assert!(!archived(&family.state, &chat).await);
}

#[tokio::test]
async fn detaching_a_side_chat_leaves_the_archive_its_own_agent_asked_for() {
    let family = family().await;
    let mut events = family.state.events_tx.subscribe();
    let chat = family.busy_side_chat("ask first").await;
    let permission_id = permission_asked(&mut events).await;
    agent_archives(&family.state, &chat, Some(&family.parent), None).await;
    agent_archives(&family.state, &chat, None, None).await;

    detach(&family.state, &chat).await.expect("detaches");

    allow(&family.state, permission_id).await;
    until_archived(&family.state, &chat).await;
}

#[tokio::test]
async fn a_side_chat_detached_while_its_guard_runs_outlives_its_turn() {
    let guarded = guarding_one("touch asked; until [ -e go ]; do sleep 0.02; done").await;
    let family = &guarded.family;
    let mut events = family.state.events_tx.subscribe();
    let chat = family.busy_side_chat("ask first").await;
    let permission_id = permission_asked(&mut events).await;
    guarded.hold(&chat);
    let archiving = {
        let (state, parent) = (family.state.clone(), family.parent.clone());
        tokio::spawn(async move { archive(&state, &parent).await })
    };
    tokio::time::timeout(SOON, async {
        while !guarded.note("asked").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the side chat's guard runs");

    detach(&family.state, &chat).await.expect("detaches");
    std::fs::write(guarded.note("go"), "").expect("written");
    archiving.await.expect("joins");
    allow(&family.state, permission_id).await;
    archive_settled(&family.state, &chat).await;

    let sessions = family.state.sessions.lock().await;
    assert_eq!(sessions[&chat].archived_at, None);
    assert!(sessions[&family.parent].archived_at.is_some());
}

#[tokio::test]
async fn a_side_chat_detached_while_another_is_deleted_outlives_the_parent() {
    let family = family().await;
    let chats = [family.side_chat().await, family.side_chat().await];
    let bindings = {
        let sessions = family.state.sessions.lock().await;
        chats.each_ref().map(|chat| sessions[chat].binding.clone())
    };
    let held = [bindings[0].lock().await, bindings[1].lock().await];
    let unused = bindings.each_ref().map(Arc::strong_count);
    let deleting = {
        let (state, parent) = (family.state.clone(), family.parent.clone());
        tokio::spawn(async move { delete(&state, &parent).await })
    };
    let kept = tokio::time::timeout(SOON, async {
        loop {
            let used = bindings.each_ref().map(Arc::strong_count);
            if let Some(deleted) = (0..2).find(|&chat| used[chat] > unused[chat]) {
                return &chats[1 - deleted];
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("a side chat is being deleted");

    detach(&family.state, kept).await.expect("detaches");
    drop(held);
    deleting.await.expect("joins");

    assert!(listed(&family.state, &family.parent).await.is_none());
    assert!(listed(&family.state, kept).await.is_some());
}
