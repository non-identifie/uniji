//! What a restart sends an agent that outlived it.

use uniji_daemon::testing::TitleLog;
use uniji_protocol::session::SetSessionTitleRequest;

use super::*;

#[test]
fn an_agent_that_outlived_the_daemon_is_not_told_its_title_again() {
    let mut restart = Restart::new();
    let titles = TitleLog::advertised();
    restart.kit.titles = Some(titles.clone());
    let session = restart.first_daemon_idle();

    restart.second_daemon(async |state, report| {
        assert_eq!(report.bound, vec![session.clone()]);
        rename(&state, &session, "Fix the parser").await;
        calls::until("the title to arrive", async || titles.sent().len() == 1).await;
    });
    restart.second_daemon(async |state, report| {
        assert_eq!(report.bound, vec![session.clone()]);
        prompt(&state, &session).await;
        assert_eq!(titles.sent().len(), 1, "{:?}", titles.sent());

        rename(&state, &session, "Fix the lexer").await;
        calls::until("the next title to arrive", async || {
            titles.sent().len() == 2
        })
        .await;
    });
}

#[test]
fn a_title_set_while_asleep_reaches_an_agent_its_host_still_holds() {
    let mut restart = Restart::new();
    let titles = TitleLog::advertised();
    restart.kit.titles = Some(titles.clone());
    let session = restart.first_daemon(async |state| {
        let session = new_session(&state).await;
        prompt(&state, &session).await;
        archive(&state, &session).await;
        session
    });

    restart.second_daemon(async |state, _report| {
        rename(&state, &session, "Fix the parser").await;
        let unarchive = UnarchiveSessionRequest::new(session.clone());
        handle_request(ClientRequest::Unarchive(unarchive), &state)
            .await
            .expect("unarchives");
        prompt(&state, &session).await;
        calls::until("the title to arrive", async || titles.sent().len() == 1).await;
    });
    assert_eq!(restart.agents_started(), 1);
}

async fn rename(state: &Arc<SharedState>, session: &str, title: &str) {
    let request = SetSessionTitleRequest::new(session.to_string(), title);
    handle_request(ClientRequest::SetTitle(request), state)
        .await
        .expect("renames");
}
