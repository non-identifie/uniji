//! The `session_changed` notices every client hears as sessions start, block, read and close.

use super::*;

/// Drains whatever a broadcast receiver already holds, in arrival order.
/// `broadcast::Receiver` has no `iter()` of its own, so this is what makes
/// the tests below read the way the daemon's other publish-asserting tests
/// do — a `Vec` to search, gathered without waiting for anything more.
fn drain(events: &mut broadcast::Receiver<SequencedEvent>) -> Vec<Event> {
    let mut collected = Vec::new();
    while let Ok(event) = events.try_recv() {
        collected.push(event.event);
    }
    collected
}

/// Reading the row and publishing it used to be two steps: lock, build
/// the summary, drop the lock, *then* call `state.publish` — which is
/// where the sequence number is assigned. Two publishers of the same
/// session could interleave across that gap: A reads `Working`, B reads
/// `Idle`, B's send lands first (a lower sequence number) and A's lands
/// second — a client applying `session_changed` in sequence order
/// (`sessions[s.id] = s`) ends holding `Working` for an idle session,
/// permanently, with nothing to correct it. The fix is to hold one lock
/// across build *and* send.
///
/// **Forced, not raced for** — the same discipline
/// `a_stalled_recording_cannot_be_overtaken_on_disk` (the `transcript` module)
/// uses for the identical shape of claim, and for the identical reason:
/// a test that merely *usually* fails against the unfixed code is not a
/// regression test. `stall` holds `publish_session_changed` open exactly
/// between the read and the send; this test then tries, on a real
/// multi-threaded runtime, to acquire `state.sessions` from a second
/// task while the first is held there. Against the fix, that second
/// task cannot proceed — `sessions` is still held across the stall.
/// Against a shape that drops the lock before the send, it would already
/// be free by the time the stall is reached, and the second task would
/// acquire it immediately.
#[tokio::test(flavor = "multi_thread")]
async fn publishing_a_session_holds_the_lock_across_the_send() {
    let state = test_state();
    let session_id = mint(&state).await;

    let armed = state.stalls.publish.arm(&session_id);
    let publishing = tokio::spawn({
        let state = state.clone();
        let session_id = session_id.clone();
        async move { publish_session_changed(&state, &session_id).await }
    });
    // Waits for the publish to have genuinely reached the seam — not a
    // guess about timing, an actual signal from inside it.
    armed.reached().await;

    // Still inside the `sessions` critical section. Bounded: the claim is that this cannot
    // succeed while the publish is held, so a passing run must time out, not hang.
    let blocked =
        tokio::time::timeout(std::time::Duration::from_millis(200), state.sessions.lock()).await;
    assert!(
        blocked.is_err(),
        "a second task acquired `sessions` while the read summary had not yet been sent — \
         the build and the send are not one critical section"
    );

    armed.release();
    publishing
        .await
        .expect("the stalled publish completes once released");

    // And now that the publish has gone out, the lock is free again —
    // ruling out a version that simply never releases it.
    let _freed = tokio::time::timeout(std::time::Duration::from_millis(200), state.sessions.lock())
        .await
        .expect("the lock frees once the publish has actually gone out");
}

/// Creation only ever published `session_created`. A client whose session
/// list logic is `sessions[s.id] = s` on `session_changed` alone — the whole
/// point of this task — would never learn a freshly created session
/// exists, and it worked only by accident, riding a notification Task 9
/// deletes.
#[tokio::test]
async fn creating_a_session_tells_every_client_the_row_exists() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, mut events) = harness_at(dir.path().to_path_buf(), stub_adapter());

    let session_id = mint(&state).await;

    let changed = drain(&mut events)
        .into_iter()
        .find_map(|event| match event {
            Event::SessionChanged(params) if params.session.id == session_id => {
                Some(params.session.uniji.state)
            }
            _ => None,
        })
        .expect("creating a session publishes a session list change");

    assert_eq!(
        changed,
        Some(SessionState::Idle),
        "a session announced at creation is bound and runs nothing"
    );
}

/// Releasing a session told nobody. It emitted a lifecycle event and no client
/// event, so every other client's row went quietly stale with nothing to
/// prompt a re-read.
#[tokio::test]
async fn closing_a_session_tells_every_client_it_is_asleep() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, mut events) = harness_at(dir.path().to_path_buf(), stub_adapter());
    let session_id = mint(&state).await;
    // `mint` publishes its own `session_changed`; drained so only `close`'s is found below.
    drain(&mut events);

    handle_request(
        ClientRequest::Close(CloseSessionRequest::new(session_id.clone())),
        &state,
    )
    .await
    .expect("the close is served");

    let changed = drain(&mut events)
        .into_iter()
        .find_map(|event| match event {
            Event::SessionChanged(params) if params.session.id == session_id => {
                Some(params.session.uniji.state)
            }
            _ => None,
        })
        .expect("a close publishes a session list change");

    assert_eq!(
        changed,
        Some(SessionState::Asleep),
        "and it says the session now has no agent behind it"
    );
}

async fn finish_a_turn(state: &Arc<SharedState>, session_id: &str) -> Option<u64> {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            "hello".to_string(),
        )),
        state,
    )
    .await
    .expect("prompt is accepted");
    wait_for_turn_to_finish(state, session_id).await;
    state.sessions.lock().await[session_id].unread_since
}

async fn mark_read(state: &Arc<SharedState>, session_id: &str) {
    let answer = handle_request(
        ClientRequest::MarkRead(uniji_protocol::session::MarkReadRequest {
            session_id: session_id.to_string(),
        }),
        state,
    )
    .await
    .expect("a mark_read is served");
    assert_eq!(answer, json!({}));
}

#[tokio::test]
async fn a_turn_end_stays_unread_until_marked_read_across_a_restart() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, mut events) = harness_at(dir.path().to_path_buf(), stub_adapter());
    let session_id = mint(&state).await;

    let first = finish_a_turn(&state, &session_id).await;
    assert!(first.is_some(), "a turn end is unread");
    let second = finish_a_turn(&state, &session_id).await;
    assert_eq!(second, first, "the earliest unread turn end is kept");

    let restored = crate::restore::restore(dir.path()).await;
    assert_eq!(
        restored.sessions[&session_id].unread_since, first,
        "a restart keeps it"
    );

    drain(&mut events);
    mark_read(&state, &session_id).await;
    let pushed = drain(&mut events)
        .into_iter()
        .find_map(|event| match event {
            Event::SessionChanged(params) if params.session.id == session_id => {
                Some(params.session.uniji.unread_since)
            }
            _ => None,
        });
    assert_eq!(pushed, Some(None), "marking read pushes the row without it");
    mark_read(&state, &session_id).await;
    assert!(
        drain(&mut events).is_empty(),
        "a second mark changes nothing"
    );

    let restored = crate::restore::restore(dir.path()).await;
    assert_eq!(
        restored.sessions[&session_id].unread_since, None,
        "a restart keeps it read"
    );
}

#[tokio::test]
async fn marking_read_an_unknown_session_is_refused() {
    let state = test_state();
    let refused = handle_request(
        ClientRequest::MarkRead(uniji_protocol::session::MarkReadRequest {
            session_id: "nope".to_string(),
        }),
        &state,
    )
    .await
    .expect_err("an unknown session is refused");
    assert_eq!(refused, RpcError::unknown_session("nope"));
}

/// The cancel's sweep runs before the ask is held, while its call is still being applied.
#[tokio::test]
async fn a_cancel_sent_before_an_ask_is_held_withdraws_it() {
    let asked = PermissionLog::new();
    let mut adapters = stub_adapter();
    adapters.push((
        "asking".to_string(),
        asking_stub_runner("asking-session", asked.clone(), StubProposal::default()),
    ));
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, mut events) = harness_at(dir.path().to_path_buf(), adapters);
    let asking = mint_on(&state, "asking").await;
    let held = state.stalls.ask.arm(&asking);
    drive_prompt(&state, &asking, "write the file").await;
    held.reached().await;

    cancel_session(CancelSessionNotification::new(asking.clone()), &state)
        .await
        .expect("cancels");
    held.release();

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let event = events.recv().await.expect("publishing");
            if matches!(event.event, Event::PermissionResolved(_)) {
                return;
            }
        }
    })
    .await
    .expect("the ask is withdrawn");
    assert_eq!(state.asks.permissions.pending_for(&asking).len(), 0);
}

/// An elicitation follows the permission's rule: a cancel sent while its call was queued
/// withdraws it at once, rather than when the turn ends.
#[tokio::test]
async fn a_cancel_sent_before_an_elicitation_is_held_withdraws_it() {
    let mut adapters = stub_adapter();
    adapters.push((
        "eliciting".to_string(),
        crate::testing::eliciting_stub_runner(
            "eliciting-session",
            crate::testing::ElicitationLog::new(),
            crate::testing::ElicitationShape::Claude,
            std::time::Duration::ZERO,
        ),
    ));
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, mut events) = harness_at(dir.path().to_path_buf(), adapters);
    let asking = mint_on(&state, "eliciting").await;
    let held = state.stalls.ask.arm(&asking);
    drive_prompt(&state, &asking, "ask me").await;
    held.reached().await;

    cancel_session(CancelSessionNotification::new(asking.clone()), &state)
        .await
        .expect("cancels");
    held.release();

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let event = events.recv().await.expect("publishing");
            if matches!(event.event, Event::ElicitationResolved(_)) {
                return;
            }
        }
    })
    .await
    .expect("the elicitation is withdrawn");
    assert_eq!(state.asks.elicitations.pending_for(&asking).len(), 0);
}

/// A cancel is best-effort — it does not promise the turn stopped — so
/// the pending permissions it withdraws (`resolve_turn_asks`)
/// have to be announced immediately rather than left for the turn's own
/// eventual end to cover: that window is unbounded, since nothing here
/// guarantees the agent honours the cancel at all.
#[tokio::test]
async fn cancelling_a_blocked_turn_tells_every_client_it_is_no_longer_blocked() {
    let asked = PermissionLog::new();
    let mut adapters = stub_adapter();
    adapters.push((
        "asking".to_string(),
        asking_stub_runner("asking-session", asked, StubProposal::default()),
    ));
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, mut events) = harness_at(dir.path().to_path_buf(), adapters);
    let (asking, _permission_id) = raise_permission(&state, &mut events).await;
    drain(&mut events);

    cancel_session(CancelSessionNotification::new(asking.clone()), &state)
        .await
        .expect("the cancel is accepted");

    let changed = drain(&mut events)
        .into_iter()
        .find_map(|event| match event {
            Event::StateUpdate(params) if params.session_id == asking => Some(params.state),
            _ => None,
        })
        .expect("a cancel publishes the session's state");

    assert_eq!(
        changed,
        uniji_protocol::prompt::TurnState::Running,
        "the pending permission was withdrawn, and nothing here confirms the turn \
         actually stopped"
    );
}

/// The bind site: not one of [`SessionListTransition`]'s variants (the brief
/// enumerates eight, and this is not among them), but `resume_session`
/// (the `acp` module) is one of the seven publish sites the task calls for, and
/// closing a session and prompting it again is the one real path that
/// reaches it — every other bind in this suite starts a session already
/// bound (`spawn_session`), and never touches this function at all.
#[tokio::test]
async fn rebinding_a_closed_session_tells_every_client_it_is_no_longer_asleep() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, mut events) = harness_at(dir.path().to_path_buf(), stub_adapter());
    let session_id = mint(&state).await;

    handle_request(
        ClientRequest::Archive(uniji_protocol::session::ArchiveSessionRequest::new(
            session_id.clone(),
        )),
        &state,
    )
    .await
    .expect("the close is served");
    drain(&mut events);

    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.clone(),
            "hello again".to_string(),
        )),
        &state,
    )
    .await
    .expect("the prompt rebinds and is accepted");

    // The first row after the bind: the prompt's later publish reads `Working` and would mask
    // a deleted `resume_session` publish.
    let mut rows = drain(&mut events)
        .into_iter()
        .filter_map(|event| match event {
            Event::SessionChanged(params) if params.session.id == session_id => {
                Some(params.session)
            }
            _ => None,
        });
    let reopened = rows.next().expect("the implied resume publishes first");
    assert_eq!(
        (reopened.uniji.state, reopened.uniji.archived_at),
        (Some(SessionState::Asleep), None)
    );
    let changed = rows
        .next()
        .map(|session| session.uniji.state)
        .expect("the bind publishes a session list change");

    assert_eq!(
        changed,
        Some(SessionState::Idle),
        "the bind's own publish is the first: an agent is behind the session again, \
         but nothing has been accepted onto it yet"
    );
}

/// Like [`mint`], but on a named adapter rather than the daemon's default —
/// the permission transitions below need one that actually asks, and the
/// default "stub" adapter never does.
async fn mint_on(state: &Arc<SharedState>, adapter: &str) -> String {
    let result = handle_request(
        ClientRequest::NewSession(
            NewSessionRequest {
                cwd: None,
                config_options: Vec::new(),
                ..NewSessionRequest::default()
            }
            .with_adapter(adapter.to_string()),
        ),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string()
}

/// Waits, under a bound, for a `session_changed` naming `session_id` whose
/// `session.status` is `want`.
///
/// **Deliberately not "any `session_changed` arrived."** Several
/// transitions below mint or prompt a session before doing the thing under
/// test, and that setup step publishes its own row — reading `Working`,
/// from `prompt`'s own `turn_accepted` site — before the transition's own
/// publish has any chance to run. A generic "did *something* fire" check
/// would be satisfied by that setup alone and could never fail if the
/// transition's own site were deleted. Waiting for the specific
/// status only the transition's own site can produce closes it: skipping
/// straight to `Idle` after `close`, say, cannot happen unless whatever
/// published `Working` for the prompt is later followed by a *second*,
/// distinct publish this session's own transition is responsible for.
/// A Uniji client reads a bound row's turn state from its `state_update`,
/// which follows only a `session/changed` that moved it, and the rest from
/// the row.
fn client_reads(event: &Event, session_id: &str, want: &SessionState) -> bool {
    let state = match want {
        SessionState::Running => Some(uniji_protocol::prompt::TurnState::Running),
        SessionState::RequiresAction => Some(uniji_protocol::prompt::TurnState::RequiresAction),
        _ => None,
    };
    match event {
        Event::StateUpdate(params) => {
            params.session_id == session_id && Some(params.state) == state
        }
        Event::SessionChanged(params) => {
            params.session.id == session_id && params.session.uniji.state.as_ref() == Some(want)
        }
        _ => false,
    }
}

async fn wait_for_listed_status(
    events: &mut broadcast::Receiver<SequencedEvent>,
    session_id: &str,
    want: SessionState,
) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let received = events
                .recv()
                .await
                .expect("the broadcast channel outlives this wait");
            if client_reads(&received.event, session_id, &want) {
                return;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no session_changed moved {session_id} to {want:?} in time"));
}

/// Waits, under a bound, for a `session_changed` naming `session_id` that
/// reports a *failed* turn: idle, bound, and carrying a `last_error`.
///
/// [`wait_for_listed_status`] is not enough for that transition on its own.
/// A failing session's status is `Idle` — `status_of` does not consult
/// `last_error`, because a session between turns and a session whose last
/// turn failed are both bound and both running nothing — and `Idle` is also
/// what minting the session published a moment earlier. Waiting on the
/// status alone would therefore pass on the setup step, which is the hole
/// [`wait_for_listed_status`]'s own doc comment describes. `last_error` is
/// the part only `drive_turns`' `Err` arm can produce.
async fn wait_for_listed_failure(
    events: &mut broadcast::Receiver<SequencedEvent>,
    session_id: &str,
) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let received = events
                .recv()
                .await
                .expect("the broadcast channel outlives this wait");
            if let Event::SessionChanged(params) = received.event
                && params.session.id == session_id
                && params.session.uniji.state == Some(SessionState::Idle)
                && params.session.uniji.last_error.is_some()
            {
                return;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no session_changed reported {session_id}'s turn as failed"));
}

/// Sends a prompt and waits for it to be accepted — the common first step
/// of every prompt-driven transition below.
async fn drive_prompt(state: &Arc<SharedState>, session_id: &str, text: &str) {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            text.to_string(),
        )),
        state,
    )
    .await
    .expect("prompt is accepted");
}

/// Mints a session on the "asking" adapter and prompts it, waiting for
/// the permission it always raises. Returns the session id and the
/// pending request's id.
async fn raise_permission(
    state: &Arc<SharedState>,
    events: &mut broadcast::Receiver<SequencedEvent>,
) -> (String, String) {
    let asking = mint_on(state, "asking").await;
    drive_prompt(state, &asking, "write the file").await;
    // Synchronizes on the raise's publish: by then `state.asks.permissions` holds the request.
    wait_for_listed_status(events, &asking, SessionState::RequiresAction).await;
    let permission_id = state
        .asks
        .permissions
        .pending_for(&asking)
        .into_iter()
        .next()
        .expect("the wait above only returns once one is pending")
        .permission_id;
    (asking, permission_id)
}

/// Every transition a session list row can show.
///
/// `all()` is what makes adding one without a publish site fail
/// [`every_session_list_transition_publishes_a_session_changed`] rather than ship
/// silently, the guard turn-count transitions already have.
///
/// **One exception to that guarantee.** A permission withdrawn by
/// `Lease::drop` (the `asks` module) moves a row off `Blocked` with
/// no publish at all — a synchronous `Drop` cannot `await` — so there is no
/// variant here for `all()` to name it by, and no test can pin what does
/// not exist as a case.
#[derive(Debug, Clone, Copy)]
enum SessionListTransition {
    Rename,
    Close,
    AdapterDied,
    TurnAccepted,
    TurnFinished,
    TurnFailed,
    PermissionRaised,
    PermissionResolved,
}

impl SessionListTransition {
    fn all() -> Vec<Self> {
        vec![
            Self::Rename,
            Self::Close,
            Self::AdapterDied,
            Self::TurnAccepted,
            Self::TurnFinished,
            Self::TurnFailed,
            Self::PermissionRaised,
            Self::PermissionResolved,
        ]
    }

    /// Drives this transition against `session_id`, a session already
    /// minted on `state`'s default ("stub") adapter — except
    /// [`Self::PermissionRaised`] and [`Self::PermissionResolved`], which
    /// mint their own session on an adapter that actually asks
    /// permission, since the default stub never does.
    ///
    /// Returning is itself the assertion: every arm ends by waiting, on
    /// `events`, for the specific listed status only its own publish site
    /// can produce — see [`wait_for_listed_status`] — and panics under a
    /// bound if that publish never arrives.
    async fn drive(
        &self,
        state: &Arc<SharedState>,
        session_id: &SessionId,
        events: &mut broadcast::Receiver<SequencedEvent>,
    ) {
        match self {
            Self::Rename => {
                handle_request(
                    ClientRequest::SetTitle(SetSessionTitleRequest::new(
                        session_id.clone(),
                        "renamed".to_string(),
                    )),
                    state,
                )
                .await
                .expect("rename is accepted");
                // A rename does not itself move `state`; the session was
                // `Idle` (bound, no turn) since `mint`, and stays so.
                wait_for_listed_status(events, session_id, SessionState::Idle).await;
            }
            Self::Close => {
                handle_request(
                    ClientRequest::Close(CloseSessionRequest::new(session_id.clone())),
                    state,
                )
                .await
                .expect("close is accepted");
                wait_for_listed_status(events, session_id, SessionState::Asleep).await;
            }
            Self::AdapterDied => {
                // `next_generation` starts at 1, and this test spawns one connection of "stub".
                crate::adapter::fail_adapter_sessions(state, "stub", 1, "adapter died").await;
                wait_for_listed_status(events, session_id, SessionState::Lost).await;
            }
            Self::TurnAccepted => {
                drive_prompt(state, session_id, "hello").await;
                wait_for_listed_status(events, session_id, SessionState::Running).await;
            }
            Self::TurnFinished => {
                drive_prompt(state, session_id, "hello").await;
                // A row published before the prompt reads `Idle` too, so only
                // one published after the turn's end is this site's.
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    loop {
                        let received = events
                            .recv()
                            .await
                            .expect("the broadcast channel outlives this wait");
                        if received
                            .event
                            .turn_end()
                            .is_some_and(|ended| ended.session_id == *session_id)
                        {
                            return;
                        }
                    }
                })
                .await
                .expect("the turn ends");
                wait_for_listed_status(events, session_id, SessionState::Idle).await;
            }
            Self::TurnFailed => {
                // Driven, not hand-set: an adapter that errors every `session/prompt`,
                // as an expired credential or a provider 429 does.
                let failing = mint_on(state, "erroring").await;
                drive_prompt(state, &failing, "hello").await;
                // `status_of` ignores `last_error`, so only waiting on the error proves the
                // production site set it; see `wait_for_listed_failure`.
                wait_for_listed_failure(events, &failing).await;
            }
            Self::PermissionRaised => {
                raise_permission(state, events).await;
            }
            Self::PermissionResolved => {
                let (asking, permission_id) = raise_permission(state, events).await;
                handle_request(
                    ClientRequest::RespondPermission(RespondPermissionRequest {
                        permission_id,
                        outcome: v2::RequestPermissionOutcome::Selected(
                            v2::SelectedPermissionOutcome::new("allow"),
                        ),
                    }),
                    state,
                )
                .await
                .expect("the answer is accepted");
                // Answering moves the row off `Blocked`, back to `Working`.
                wait_for_listed_status(events, &asking, SessionState::Running).await;
            }
        }
    }
}

/// A transition that publishes nothing leaves every client's row stale
/// until something else happens to prompt a read, so the session list gets
/// the guard turn-count transitions already have.
#[tokio::test]
async fn every_session_list_transition_publishes_a_session_changed() {
    for transition in SessionListTransition::all() {
        let asked = PermissionLog::new();
        let mut adapters = stub_adapter();
        adapters.push((
            "asking".to_string(),
            asking_stub_runner("asking-session", asked, StubProposal::default()),
        ));
        adapters.push((
            "erroring".to_string(),
            erroring_stub_runner("erroring-session", "the credential expired"),
        ));
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, mut events) = harness_at(dir.path().to_path_buf(), adapters);
        let session_id = mint(&state).await;
        drain(&mut events);

        // `drive` is itself the assertion; see its doc and `wait_for_listed_status`.
        transition.drive(&state, &session_id, &mut events).await;
    }
}
