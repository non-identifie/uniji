//! The session list: each row's status, activity and title, and renaming.

use super::*;

#[tokio::test]
async fn set_title_on_an_archived_session_answers_the_trimmed_title_and_does_not_resume() {
    let (state, _events) = harness(vec![(
        "stub".to_string(),
        stub_runner(
            "stub-session",
            None,
            TraceLog::new(),
            Arc::new(AtomicUsize::new(0)),
        ),
    )]);
    let session_id = mint(&state).await;
    handle_request(
        ClientRequest::Archive(ArchiveSessionRequest::new(session_id.clone())),
        &state,
    )
    .await
    .expect("archived");

    let answer = handle_request(
        ClientRequest::SetTitle(SetSessionTitleRequest::new(
            session_id.clone(),
            "  Fix the parser  ".to_string(),
        )),
        &state,
    )
    .await
    .expect("set_title is served on an archived session");

    assert_eq!(answer, json!({"title": "Fix the parser"}));
    let sessions = state.sessions.lock().await;
    let entry = sessions.get(&session_id).expect("the session");
    assert_eq!(entry.label, "Fix the parser");
    assert!(entry.archived_at.is_some(), "still archived");
}

#[tokio::test]
async fn a_start_whose_prompt_is_refused_keeps_the_child_and_names_it() {
    let state = test_state();
    let parent = mint(&state).await;
    let tokens = state.extensions.session_tokens();
    let token = tokens.mint().expect("mints");
    tokens.bind(&token, parent.clone());
    state.shutdown.begin_drain();

    let refused = start_self(
        daemon::StartSelfRequest {
            token,
            prompt: Some("go".to_string()),
            ..daemon::StartSelfRequest::default()
        },
        &state,
    )
    .await
    .expect_err("a draining daemon takes no new turn");

    let child = refused
        .data
        .as_ref()
        .and_then(|data| data.get("sessionId"))
        .and_then(Value::as_str)
        .expect("the error names the child")
        .to_string();
    let sessions = state.sessions.lock().await;
    assert_eq!(
        sessions
            .get(&child)
            .and_then(|entry| entry.parent.as_deref()),
        Some(parent.as_str()),
        "the child is kept"
    );
}

#[tokio::test]
async fn a_scripted_start_reads_scripted_on_its_row() {
    let state = test_state();
    let scripted = mint_with(
        &state,
        json!({"_meta": {"sh.uniji/daemon": {"scripted": true}}}),
    )
    .await;
    let plain = mint(&state).await;

    let listed = list_sessions(ListSessionsRequest::default(), &state)
        .await
        .expect("the list is served");
    let result: ListSessionsResponse = serde_json::from_value(listed).expect("it decodes");
    let scripted_of = |id: &str| {
        result
            .sessions
            .iter()
            .find(|row| row.id == id)
            .map(uniji_protocol::daemon::is_scripted)
    };
    assert_eq!(scripted_of(&scripted), Some(true));
    assert_eq!(scripted_of(&plain), Some(false));
}

/// A rebound session keeps its minted id while the agent's own id moves on, so
/// a client holding only the agent's id (`CLAUDE_CODE_SESSION_ID`) can find its
/// session only through this field.
#[tokio::test]
async fn a_listed_session_carries_the_agents_own_id() {
    let state = test_state();
    let session_id = mint(&state).await;
    state
        .sessions
        .lock()
        .await
        .get_mut(&session_id)
        .expect("the session")
        .acp_session_id = Some("rebound-agent-id".to_string());

    let listed = list_sessions(ListSessionsRequest::default(), &state)
        .await
        .expect("the list is served");
    let result: ListSessionsResponse = serde_json::from_value(listed).expect("it decodes");
    let row = result
        .sessions
        .iter()
        .find(|row| row.id == session_id)
        .expect("the session is listed");

    assert_eq!(
        row.uniji.agent_session_id.as_deref(),
        Some("rebound-agent-id")
    );
}

/// Ordering by `created_at` says nothing about a long-lived session, and a
/// row that finished a turn a minute ago is drawn like one untouched for a
/// week. The transcript already knows; the summary did not carry it.
#[tokio::test]
async fn a_session_reports_when_it_last_did_anything() {
    let state = test_state();
    let session_id = mint(&state).await;

    let before = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(&session_id)
            .expect("the session")
            .last_activity_at
    };
    assert_eq!(before, None, "a session that has done nothing says nothing");

    let transcript = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(&session_id)
            .expect("the session")
            .transcript
            .clone()
    };
    record_entry(&state, &session_id, &transcript, user_text("hello")).await;

    let after = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(&session_id)
            .expect("the session")
            .last_activity_at
    };
    assert!(
        after.is_some(),
        "recording an entry is what makes a session recently active"
    );
}

#[tokio::test]
async fn the_list_runs_most_recently_active_first() {
    async fn listed_ids(state: &Arc<SharedState>) -> Vec<SessionId> {
        let listed = list_sessions(ListSessionsRequest::default(), state)
            .await
            .expect("the list is served");
        let result: ListSessionsResponse = serde_json::from_value(listed).expect("it decodes");
        result.sessions.into_iter().map(|row| row.id).collect()
    }

    let state = test_state();
    let older = mint(&state).await;
    let newer = mint(&state).await;
    let transcript = {
        let mut sessions = state.sessions.lock().await;
        sessions
            .get_mut(&newer)
            .expect("the newer session")
            .created_at = 2_000;
        let entry = sessions.get_mut(&older).expect("the older session");
        entry.created_at = 1_000;
        entry.transcript.clone()
    };
    assert_eq!(
        listed_ids(&state).await,
        [newer.clone(), older.clone()],
        "with no activity, the newer session leads"
    );

    record_entry(&state, &older, &transcript, user_text("hello")).await;
    assert_eq!(
        listed_ids(&state).await,
        [older, newer],
        "an entry in the older session moves it to the top"
    );
}

#[tokio::test]
async fn a_session_outside_a_managed_worktree_names_its_repo_in_its_checkout() {
    async fn checkout_in(
        state: &Arc<SharedState>,
        session_id: &SessionId,
        repo: Option<&str>,
    ) -> Option<Box<Checkout>> {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions.get_mut(session_id).expect("the session");
        entry.repo = repo.map(ToString::to_string);
        summary_of(state, session_id, entry).await.uniji.checkout
    }
    let state = test_state();
    let session_id = mint(&state).await;
    assert_eq!(checkout_in(&state, &session_id, None).await, None);
    assert_eq!(
        checkout_in(&state, &session_id, Some("app")).await,
        Some(Box::new(Checkout::in_repo("app".to_string())))
    );
}

/// Entries are pushed straight onto the transcript vector rather than
/// through `record_entry`, so no writer touches the session entry: a
/// headline that still follows them is read, not maintained.
#[tokio::test]
async fn a_sessions_headline_follows_its_transcript_with_no_writer() {
    let state = test_state();
    let session_id = mint(&state).await;
    let headline_now = || async {
        let sessions = state.sessions.lock().await;
        let entry = sessions.get(&session_id).expect("the session");
        summary_of(&state, &session_id, entry).await.uniji.headline
    };
    let transcript = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .expect("the session")
        .transcript
        .clone();
    let push = |text: &str| {
        let transcript = transcript.clone();
        let body = agent_text(text)(0);
        async move {
            transcript.lock().await.push(TranscriptEntry {
                id: 0,
                turn: 0,
                recorded_at: 0,
                updated_at: 0,
                body,
            });
        }
    };

    assert_eq!(headline_now().await, None);
    push("reading src/lib.rs").await;
    assert_eq!(headline_now().await.as_deref(), Some("reading src/lib.rs"));
    push("opened PR #57").await;
    assert_eq!(headline_now().await.as_deref(), Some("opened PR #57"));
}

/// The other half of `a_session_reports_when_it_last_did_anything`, and
/// the one nothing pinned before this: a *new* entry is activity, but a
/// streaming append or a body rewrite on an entry already recorded is
/// not. `append_entry` and `update_entry` never touch `state.sessions`,
/// unlike `record_entry` — this is what confirms it rather than assuming
/// it from reading the two functions.
#[tokio::test]
async fn appending_or_updating_an_entry_leaves_last_activity_at_alone() {
    use crate::session_file::{append_entry, update_entry};

    let state = test_state();
    let session_id = mint(&state).await;

    let transcript = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(&session_id)
            .expect("the session")
            .transcript
            .clone()
    };
    let entry_id = record_entry(&state, &session_id, &transcript, agent_text("hello")).await;

    let after_record = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(&session_id)
            .expect("the session")
            .last_activity_at
    };
    assert!(after_record.is_some(), "the new entry is activity");

    // `last_activity_at` is second-granularity: crossing a second boundary first is what
    // makes the assertion below discriminate.
    tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;

    append_entry(
        &state,
        &session_id,
        &transcript,
        entry_id,
        text_chunk(" world"),
    )
    .await;
    update_entry(
        &state,
        &session_id,
        &transcript,
        entry_id,
        agent_text("hello there")(entry_id),
    )
    .await;

    let after_growth = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(&session_id)
            .expect("the session")
            .last_activity_at
    };
    assert_eq!(
        after_record, after_growth,
        "a streaming append or a body rewrite is not new activity"
    );
}

/// The counterpart of the test above, and the reason the two stamps are
/// separate fields: an append and an update are *not* new session
/// activity, but they are new entry activity, and the entry has to say
/// so. `recorded_at` stays put — it is when the entry opened — while
/// `updated_at` follows the last chunk.
#[tokio::test]
async fn appending_or_updating_an_entry_moves_its_own_stamp() {
    use crate::session_file::{append_entry, update_entry};

    let state = test_state();
    let session_id = mint(&state).await;

    let transcript = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(&session_id)
            .expect("the session")
            .transcript
            .clone()
    };
    let entry_id = record_entry(&state, &session_id, &transcript, agent_text("hello")).await;

    let opened = {
        let held = transcript.lock().await;
        let entry = held.last().expect("the entry");
        assert!(entry.recorded_at > 0, "a live entry is stamped");
        assert_eq!(
            entry.updated_at, 0,
            "an entry that has not moved says so with a zero, not by repeating its stamp"
        );
        entry.recorded_at
    };

    append_entry(
        &state,
        &session_id,
        &transcript,
        entry_id,
        text_chunk(" world"),
    )
    .await;

    let grown = {
        let held = transcript.lock().await;
        let entry = held.last().expect("the entry");
        assert_eq!(entry.recorded_at, opened, "the open time does not move");
        assert!(
            entry.updated_at >= opened,
            "the chunk's time is the entry's now"
        );
        entry.updated_at
    };

    update_entry(
        &state,
        &session_id,
        &transcript,
        entry_id,
        agent_text("hello there")(entry_id),
    )
    .await;

    let held = transcript.lock().await;
    let entry = held.last().expect("the entry");
    assert_eq!(entry.recorded_at, opened);
    assert!(entry.updated_at >= grown, "a body swap moves the stamp too");
}

/// A continuation naming an entry with no text to grow is dropped, and
/// dropping it must move nothing: an entry reporting growth it never took
/// is a reading no consumer can tell from a real one.
#[tokio::test]
async fn a_dropped_continuation_moves_no_stamp() {
    use crate::session_file::append_entry;

    let state = test_state();
    let session_id = mint(&state).await;

    let transcript = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(&session_id)
            .expect("the session")
            .transcript
            .clone()
    };
    let entry_id = record_entry(&state, &session_id, &transcript, |_| {
        uniji_protocol::entry::EntryBody::TurnEnd(uniji_protocol::entry::TurnEndBody {
            stop_reason: "end_turn".to_string(),
        })
    })
    .await;

    append_entry(
        &state,
        &session_id,
        &transcript,
        entry_id,
        text_chunk(" nope"),
    )
    .await;

    let held = transcript.lock().await;
    assert_eq!(
        held.last().expect("the entry").updated_at,
        0,
        "a turn_end has no text to grow, so nothing about it moved"
    );
}

#[tokio::test]
async fn renaming_sets_the_label_and_broadcasts_it() {
    let (state, mut events) = harness(vec![(
        "stub".to_string(),
        stub_runner(
            "stub-session",
            None,
            TraceLog::new(),
            Arc::new(AtomicUsize::new(0)),
        ),
    )]);
    let session_id = mint(&state).await;

    handle_request(
        ClientRequest::SetTitle(SetSessionTitleRequest::new(
            session_id.clone(),
            "  auth work  ".to_string(),
        )),
        &state,
    )
    .await
    .expect("rename is accepted");

    // Trimmed on the way in, so the session list never shows padding the
    // caller did not mean to send.
    assert_eq!(
        state
            .sessions
            .lock()
            .await
            .get(&session_id)
            .expect("the session")
            .label,
        "auth work"
    );

    // Skipped past the mint's own `session_changed`: this asserts the rename's broadcast.
    let renamed = loop {
        if let Event::SessionChanged(params) = events.recv().await.expect("a broadcast").event
            && params.session.id == session_id
            && params.session.title == "auth work"
        {
            break params.session;
        }
    };
    assert_eq!(renamed.id, session_id);
    assert_eq!(renamed.title, "auth work");
}

/// The status the old vocabulary could not express: no agent behind the session,
/// and nothing wrong. `activity` called this `idle`, which is what a live
/// session waiting for a prompt also reports.
#[tokio::test]
async fn a_released_session_reads_asleep_rather_than_idle() {
    let state = test_state();
    let session_id = mint(&state).await;

    let mut sessions = state.sessions.lock().await;
    let entry = sessions.get_mut(&session_id).expect("the session");
    // What `close` does: drops the sender, and with it the turn.
    entry.prompt_tx = None;
    entry.turn = None;

    assert_eq!(
        status_of(&state, &session_id, entry),
        SessionState::Asleep,
        "a session with no agent behind it is not idle"
    );
}

/// `Lost` outranks `Asleep`: both are unbound, and only one has something to
/// say about why.
#[tokio::test]
async fn an_exited_adapter_reads_lost_rather_than_asleep() {
    let state = test_state();
    let session_id = mint(&state).await;

    let mut sessions = state.sessions.lock().await;
    let entry = sessions.get_mut(&session_id).expect("the session");
    // The watchdog's half of an adapter death, verbatim from `adapter.rs`.
    entry.errored = true;
    entry.prompt_tx = None;

    assert_eq!(
        status_of(&state, &session_id, entry),
        SessionState::Lost,
        "an adapter that died under a session is more than merely absent"
    );
}

/// Carries over `activity_of`'s own version of this test, which pinned the
/// same rule for `Activity::Working`: `errored` has to outrank a turn
/// counter that has not caught up yet, because the two are briefly
/// disagreeing in exactly the window a client reads in. The watchdog that
/// sets `errored` clears the prompt sender and the config handle but does
/// not touch the turn — the count is lowered separately, when the driving
/// task notices the dead pipe.
#[tokio::test]
async fn an_exited_adapter_reads_lost_before_its_turn_task_notices() {
    let state = test_state();
    let session_id = mint(&state).await;

    let mut sessions = state.sessions.lock().await;
    let entry = sessions.get_mut(&session_id).expect("the session");
    entry.errored = true;
    entry.prompt_tx = None;
    if let Some(turn) = &entry.turn {
        turn.accepted();
        assert!(
            turn.is_running(),
            "the fixture is wrong if the turn is not still counted as running"
        );
    }

    assert_eq!(
        status_of(&state, &session_id, entry),
        SessionState::Lost,
        "an adapter that has gone is not working, whatever its turn counter still says"
    );
}

/// The other half of what `activity_of`'s tests pinned: a permission raised
/// by an adapter that has since died is not a question anyone can answer,
/// so `errored` outranks a pending permission too — a separate assertion
/// from the turn-counter one above, since `Blocked` and `Working` are
/// reached through different checks in `status_of`.
#[tokio::test]
async fn an_exited_adapter_outranks_a_permission_left_pending() {
    let state = test_state();
    let session_id = mint(&state).await;

    // A real registration, since `has_pending_for` reads the registry. The receiver is held:
    // dropping it is how an answered permission goes away.
    let (_params, _answer) = state.permissions.register(
        None,
        session_id.clone(),
        RequestedPermission::default(),
        AskScope::Turn,
        |_| Ok(()),
    );
    assert!(
        state.permissions.has_pending_for(&session_id, None),
        "the fixture is wrong if nothing is pending"
    );

    let mut sessions = state.sessions.lock().await;
    let entry = sessions.get_mut(&session_id).expect("the session");
    entry.errored = true;

    assert_eq!(
        status_of(&state, &session_id, entry),
        SessionState::Lost,
        "nobody is left to act on a permission whose adapter is gone"
    );
}

/// The failing session: bound, alive, and unable to do any work. It reads
/// `Idle`, deliberately — its trouble is `last_error`'s to report, not this
/// field's. Task 3 gives it that field; this asserts the status does not move.
#[tokio::test]
async fn a_bound_session_with_no_turn_reads_idle() {
    let state = test_state();
    let session_id = mint(&state).await;

    let sessions = state.sessions.lock().await;
    let entry = sessions.get(&session_id).expect("the session");

    assert_eq!(
        status_of(&state, &session_id, entry),
        SessionState::Idle,
        "a bound session between turns is idle"
    );
}

/// An expired credential or a provider 429 fails every turn while the
/// adapter stays alive: the driver loop keeps running, `prompt_tx` stays
/// open, and `errored` is never set. Nothing on the summary said so.
#[tokio::test]
async fn a_failing_session_keeps_its_status_and_reports_its_trouble() {
    let state = test_state();
    let session_id = mint(&state).await;

    {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions.get_mut(&session_id).expect("the session");
        entry.last_error = Some("401 Unauthorized: token expired".to_string());
    }

    let sessions = state.sessions.lock().await;
    let entry = sessions.get(&session_id).expect("the session");

    assert_eq!(
        status_of(&state, &session_id, entry),
        SessionState::Idle,
        "a failing session is still bound and still idle; its trouble is a separate fact"
    );
    assert_eq!(
        entry.last_error.as_deref(),
        Some("401 Unauthorized: token expired"),
        "and the trouble is reported"
    );
}

/// Held until something works, not until something is tried: a session
/// that keeps failing stays flagged.
#[tokio::test]
async fn a_successful_turn_clears_the_last_error() {
    let state = test_state();
    let session_id = mint(&state).await;

    {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions.get_mut(&session_id).expect("the session");
        entry.last_error = Some("429 Too Many Requests".to_string());
    }

    clear_last_error(&state, &session_id).await;

    let sessions = state.sessions.lock().await;
    assert_eq!(
        sessions.get(&session_id).expect("the session").last_error,
        None,
        "a turn that succeeded is what says the trouble is over"
    );
}

/// The test above pins `clear_last_error` in isolation, called directly —
/// nothing drove a real turn through `drive_turns`'s own outcome match, so
/// swapping its two arms (`Ok(()) => clear_last_error` with
/// `Err(_) => set_last_error`) would have been completely invisible. This
/// drives an actual prompt to a real, successful end and checks the
/// outcome that match produced, not merely that something published.
///
/// Verified by the mutation itself: swapping the two arms in the `acp`
/// module's `drive_turns` turns this test red — `last_error`
/// comes back `Some("429 Too Many Requests")` instead of `None`, because
/// the successful turn ran `set_last_error` instead of `clear_last_error`.
#[tokio::test]
async fn a_real_successful_turn_clears_a_stale_last_error() {
    let state = test_state();
    let session_id = mint(&state).await;

    {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions.get_mut(&session_id).expect("the session");
        entry.last_error = Some("429 Too Many Requests".to_string());
    }

    handle_request(
        ClientRequest::Prompt(PromptRequest::text(session_id.clone(), "hello".to_string())),
        &state,
    )
    .await
    .expect("prompt is accepted");
    wait_for_turn_to_finish(&state, &session_id).await;

    // The error is cleared once the turn has stopped counting as running.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while state.sessions.lock().await[&session_id]
            .last_error
            .is_some()
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("a turn that actually ran and succeeded is what says the trouble is over");
}

#[tokio::test]
async fn list_sessions_returns_only_the_sessions_working_in_cwd() {
    let state = test_state();
    let here = std::env::temp_dir();
    let in_here = mint_with(&state, json!({ "cwd": here })).await;
    let _elsewhere = mint_with(&state, json!({ "cwd": "/" })).await;

    let params = ListSessionsRequest::new().cwd(here);
    let listed = list_sessions(params, &state)
        .await
        .expect("the list is served");
    let result: ListSessionsResponse = serde_json::from_value(listed).expect("it decodes");

    let ids: Vec<String> = result.sessions.into_iter().map(|row| row.id).collect();
    assert_eq!(ids, [in_here]);
}

#[tokio::test]
async fn list_sessions_refuses_a_relative_cwd() {
    let state = test_state();
    let params = ListSessionsRequest::new().cwd(PathBuf::from("work"));
    let refused = list_sessions(params, &state).await.expect_err("refused");
    assert_eq!(refused.code, error_code::INVALID_PARAMS);
}

/// A snapshot with no sequence cannot be ordered against the pushes it
/// races. `open_session` already carries the one its transcript reflects;
/// the session list snapshot needs the same, or a stale list silently overwrites
/// a newer row.
#[tokio::test]
async fn list_sessions_carries_the_sequence_its_snapshot_reflects() {
    let state = test_state();
    let _ = mint(&state).await;

    let listed = list_sessions(ListSessionsRequest::default(), &state)
        .await
        .expect("the list is served");
    let result: ListSessionsResponse = serde_json::from_value(listed).expect("it decodes");

    let current = state.sequences.session_list();
    assert_eq!(
        result.seq(),
        current,
        "the snapshot names the session list sequence it was taken at"
    );
}

/// The test above pins the *value* `seq` carries; it cannot tell a
/// sequence read under the lock from one read after it dropped, because
/// nothing races it. This pins the *ordering*: `list_sessions` must not
/// be able to hand back a `seq` sampled once `sessions` is free to move
/// again, or a concurrent writer could land between the snapshot and the
/// sequence naming it — the same race `open_session` closed for its own
/// pair, one step further along.
///
/// **Forced, not raced for** — the same discipline
/// `publishing_a_session_holds_the_lock_across_the_send` uses for the
/// identical shape of claim. `list_stall` holds `list_sessions` open
/// exactly where the sequence is read, still inside the `sessions`
/// critical section; this test then tries, on a real multi-threaded
/// runtime, to acquire `state.sessions` from a second task while the
/// first is parked there. Against the code as written, that second task
/// cannot proceed. Against a version where the sequence read has moved
/// past `drop(sessions)`, the lock would already be free by the time the stall is reached, and
/// the second task would acquire it immediately.
#[tokio::test(flavor = "multi_thread")]
async fn list_sessions_holds_the_lock_across_the_sequence_read() {
    let state = test_state();
    let _ = mint(&state).await;

    let armed = state.stalls.list.arm();
    let listing = tokio::spawn({
        let state = Arc::clone(&state);
        async move { list_sessions(ListSessionsRequest::default(), &state).await }
    });
    // Waits for `list_sessions` to have genuinely reached the seam — not
    // a guess about timing, an actual signal from inside it.
    armed.reached().await;

    // Still inside the `sessions` critical section. Bounded: the claim is that this cannot
    // succeed while `list_sessions` is held, so a passing run must time out, not hang.
    let blocked =
        tokio::time::timeout(std::time::Duration::from_millis(200), state.sessions.lock()).await;
    assert!(
        blocked.is_err(),
        "a second task acquired `sessions` while the sequence had not yet been read under \
         it — the snapshot and the sequence naming it are not one critical section"
    );

    armed.release();
    listing
        .await
        .expect("the stalled call completes once released")
        .expect("the list is served");

    // And now that the call has returned, the lock is free again —
    // ruling out a version that simply never releases it.
    let _freed = tokio::time::timeout(std::time::Duration::from_millis(200), state.sessions.lock())
        .await
        .expect("the lock frees once list_sessions has actually returned");
}

#[tokio::test]
async fn a_generated_title_leaves_a_persons_title_alone() {
    let state = test_state();
    let session_id = mint(&state).await;
    let set = |title: &str, generated: bool| {
        let request = SetSessionTitleRequest::new(session_id.clone(), title.to_string());
        ClientRequest::SetTitle(if generated {
            uniji_protocol::session::generated_title(request)
        } else {
            request
        })
    };
    let stored = |answer: Value| {
        serde_json::from_value::<SetSessionTitleResponse>(answer)
            .expect("a title")
            .title
    };

    let answer = handle_request(set("Fix the parser", true), &state)
        .await
        .expect("a generated title is accepted");
    assert_eq!(stored(answer), "Fix the parser");
    assert_eq!(
        state.sessions.lock().await[&session_id].label_origin,
        LabelOrigin::Generated
    );

    handle_request(set("Mine", false), &state)
        .await
        .expect("a person's title is accepted");
    let answer = handle_request(set("Another guess", true), &state)
        .await
        .expect("a generated title over a person's is answered");
    assert_eq!(stored(answer), "Mine");
    let entry = &state.sessions.lock().await[&session_id];
    assert_eq!(
        (entry.label.as_str(), entry.label_origin),
        ("Mine", LabelOrigin::Renamed)
    );
}

#[tokio::test]
async fn a_renamed_session_lists_under_its_new_label() {
    let state = test_state();
    let session_id = mint(&state).await;

    handle_request(
        ClientRequest::SetTitle(SetSessionTitleRequest::new(
            session_id.clone(),
            "auth work".to_string(),
        )),
        &state,
    )
    .await
    .expect("rename is accepted");

    // Asserted through `list_sessions`, since `SessionInfo.title` is what a client reads.
    let listed = handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        &state,
    )
    .await
    .expect("lists");
    let sessions = serde_json::from_value::<uniji_protocol::session::ListSessionsResponse>(listed)
        .expect("a session list")
        .sessions;
    assert_eq!(
        sessions
            .iter()
            .find(|session| session.id == session_id)
            .expect("the session is listed")
            .title,
        "auth work"
    );
}

#[tokio::test]
async fn renaming_leaves_the_label_ordinal_alone() {
    let state = test_state();
    let session_id = mint(&state).await;

    handle_request(
        ClientRequest::SetTitle(SetSessionTitleRequest::new(
            session_id.clone(),
            "auth work".to_string(),
        )),
        &state,
    )
    .await
    .expect("rename is accepted");

    assert_eq!(
        state
            .sessions
            .lock()
            .await
            .get(&session_id)
            .expect("the session")
            .label_n,
        1,
        "the ordinal `next_label` mints from must survive a rename"
    );
}

#[tokio::test]
async fn renaming_an_unknown_session_is_refused() {
    let state = test_state();

    let error = handle_request(
        ClientRequest::SetTitle(SetSessionTitleRequest::new(
            "nope".to_string(),
            "auth work".to_string(),
        )),
        &state,
    )
    .await
    .expect_err("an unknown session is refused");

    assert_eq!(error, RpcError::unknown_session("nope"));
}

#[tokio::test]
async fn an_empty_or_oversized_title_is_refused() {
    let state = test_state();
    let session_id = mint(&state).await;
    let before = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .expect("the session")
        .label
        .clone();

    let oversized = "x".repeat(201);
    for title in ["", "   ", oversized.as_str()] {
        let error = handle_request(
            ClientRequest::SetTitle(SetSessionTitleRequest::new(
                session_id.clone(),
                title.to_string(),
            )),
            &state,
        )
        .await
        .expect_err("an empty or over-cap title is refused");
        assert_eq!(error.code, error_code::INVALID_PARAMS);
    }

    // Refused means unchanged, not partially applied.
    assert_eq!(
        state
            .sessions
            .lock()
            .await
            .get(&session_id)
            .expect("the session")
            .label,
        before
    );
}
