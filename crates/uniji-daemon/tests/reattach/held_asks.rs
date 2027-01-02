//! What a phone is told of the asks an adapter host held across the restart.

use uniji_daemon::testing::{ELICITATION_MESSAGE, start_push};

use super::*;
use crate::push::{PushService, body_of, register_keyed};

const TITLES: [&str; 4] = ["first", "second", "third", "fourth"];
/// Past the hold a daemon waits by default.
const HELD: Duration = Duration::from_millis(3500);

#[test]
fn a_reheld_ask_is_not_told_again_and_the_one_behind_it_is() {
    let restart = Restart::gated();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        restart.stub_has_the_prompt().await;
        let acp = acp_session_id(&state, &id).await;
        for (n, title) in TITLES.iter().enumerate() {
            restart
                .wake()
                .ask_permission_titled(&acp, title)
                .expect("asks");
            until("the ask waits", async || {
                state.asks.permissions.pending_for(&id).len() == n + 1
            })
            .await;
        }
        id
    });

    restart.second_daemon(async |state, _| {
        let service = PushService::start().await;
        register_keyed(&state, &service).await;
        start_push(&state);
        until("every ask waits again", async || {
            state.asks.permissions.pending_for(&id).len() == TITLES.len()
        })
        .await;
        let pending = state.asks.permissions.pending_for(&id);
        let titles: Vec<&str> = pending.iter().map(|asked| asked.title.as_str()).collect();
        assert_eq!(titles, TITLES);
        tokio::time::sleep(HELD).await;
        assert!(service.pushes().is_empty(), "the held ask was told already");

        allow(&state, pending[0].permission_id.clone()).await;
        service.until_pushed(1).await;
        assert_eq!(body_of(&service.pushes()[0]), "second");
    });
}

#[test]
fn a_question_reheld_behind_a_permission_stays_behind_it() {
    let restart = Restart::gated();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        restart.stub_has_the_prompt().await;
        let acp = acp_session_id(&state, &id).await;
        restart.wake().ask_permission(&acp).expect("asks");
        until("the permission waits", async || {
            state.asks.permissions.pending_for(&id).len() == 1
        })
        .await;
        restart.wake().elicit(&acp).expect("asks");
        until("the question waits", async || {
            state.asks.elicitations.pending_for(&id).len() == 1
        })
        .await;
        id
    });

    restart.second_daemon(async |state, _| {
        let service = PushService::start().await;
        register_keyed(&state, &service).await;
        start_push(&state);
        until("both wait again", async || {
            state.asks.permissions.pending_for(&id).len() == 1
                && state.asks.elicitations.pending_for(&id).len() == 1
        })
        .await;
        tokio::time::sleep(HELD).await;
        assert!(service.pushes().is_empty(), "the held ask was told already");
        let permission = state.asks.permissions.pending_for(&id).remove(0);
        allow(&state, permission.permission_id).await;
        service.until_pushed(1).await;
        assert_eq!(body_of(&service.pushes()[0]), ELICITATION_MESSAGE);
    });
}

/// Its form reaches the second daemon with no turn running, so only its mark says a later turn
/// does not take it.
#[test]
fn an_async_question_reheld_is_still_no_turns() {
    let restart = Restart::gated();
    let pending = |state: &Arc<SharedState>, id: &str| {
        let asked = state.asks.elicitations.pending_for(id);
        asked
            .into_iter()
            .map(|asked| asked.elicitation_id)
            .collect::<Vec<_>>()
    };
    let (id, asked) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = acp_session_id(&state, &id).await;
        restart.wake().elicit_async(&acp).expect("asks");
        until("the question waits", async || {
            pending(&state, &id).len() == 1
        })
        .await;
        let asked = pending(&state, &id);
        (id, asked)
    });

    restart.second_daemon(async |state, _| {
        until("the question waits again", async || {
            pending(&state, &id) == asked
        })
        .await;
        let acp = acp_session_id(&state, &id).await;
        restart.wake().start(&acp).expect("starts");
        calls::turn_running(&state, &id).await;
        restart.wake().end(&acp).expect("ends");
        calls::settled(&state, &id).await;
        assert_eq!(pending(&state, &id), asked);

        calls::prompt(&state, &id, "Use SQLite").await;
        until("the message closes it", async || {
            pending(&state, &id).is_empty()
        })
        .await;
    });
}
