//! The session tokens an agent holds, across the restart.

use super::*;

#[test]
fn a_reattach_hands_out_no_new_tokens() {
    let restart = Restart::new();
    let session = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        id
    });
    let before = restart.tokens_kept();
    assert_eq!(before.len(), 1, "{before:?}");

    restart.second_daemon(async |_state, report| {
        assert_eq!(report.bound, vec![session.clone()]);
    });
    assert_eq!(restart.tokens_kept(), before);
}

#[test]
fn a_reattached_sessions_token_still_resolves() {
    let restart = Restart::new();
    let session = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        id
    });
    let token = restart
        .tokens_kept()
        .keys()
        .next()
        .cloned()
        .expect("the session's token is kept");

    restart.second_daemon(async |state, _report| {
        assert_eq!(
            state.extensions.session_tokens().session(&token),
            Some(session.clone())
        );
        uniji_daemon::ipc::handle_daemon_request(
            DaemonRequest::ArchiveSelf(ArchiveSelfRequest::new(token.clone(), None)),
            &state,
        )
        .await
        .expect("the session tool reaches its session");
    });
}

#[test]
fn a_token_for_a_session_gone_while_down_is_dropped() {
    let restart = Restart::new();
    let (kept, gone) = restart.first_daemon(async |state| {
        let kept = new_session(&state).await;
        prompt(&state, &kept).await;
        let gone = new_session(&state).await;
        prompt(&state, &gone).await;
        (kept, gone)
    });
    std::fs::remove_file(
        restart
            .sessions_dir
            .join(uniji_daemon::session_file::transcript_file_name(&gone)),
    )
    .expect("the session's file is removed");

    restart.second_daemon(async |_state, _report| {});
    let sessions: Vec<String> = restart
        .tokens_kept()
        .values()
        .filter_map(|session| session.as_str().map(str::to_string))
        .collect();
    assert_eq!(sessions, vec![kept]);
}

#[test]
fn a_token_survives_a_restart_that_cannot_read_its_session() {
    let restart = Restart::new();
    let session = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        id
    });
    let file = restart
        .sessions_dir
        .join(uniji_daemon::session_file::transcript_file_name(&session));
    let readable = std::fs::read(&file).expect("the session's file is written");
    std::fs::write(
        &file,
        b"{\"kind\":\"header\",\"spelled\":\"by a later build\"}\n",
    )
    .expect("the session's file is replaced");

    let unreadable = std::fs::read(&file).expect("the replaced file reads");
    let token = restart
        .tokens_kept()
        .keys()
        .next()
        .cloned()
        .expect("the session's token is kept");
    restart.lose_hosts();
    let fresh = restart.second_daemon(async |state, _report| {
        let tokens = state.extensions.session_tokens();
        assert!(!tokens.holds(&token), "a dormant token reaches no server");
        assert_eq!(tokens.session(&token), None);
        new_session(&state).await
    });
    let generation = |id: &str| id.split(':').nth(1).and_then(|n| n.parse::<u64>().ok());
    assert!(
        generation(&fresh) > generation(&session),
        "{fresh} reuses the generation of the dormant {session}"
    );
    assert_eq!(
        std::fs::read(&file).expect("the unreadable file is still there"),
        unreadable
    );
    assert_eq!(
        restart.tokens_kept().get(&token).and_then(|id| id.as_str()),
        Some(session.as_str())
    );

    std::fs::write(&file, readable).expect("the session's file is restored");
    restart.second_daemon(async |state, _report| {
        assert_eq!(
            state.extensions.session_tokens().session(&token),
            Some(session.clone())
        );
    });
}
