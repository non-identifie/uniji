//! The in-process pipe the app embeds: how it opens, fails, and lets go.

use crate::common;

use std::time::Duration;

use uniji_hermes::testing::FakeHermes;
use uniji_hermes::{Login, OpenError, SharedSession, open_pipe, open_pipe_sharing};

use common::{PASSWORD, TAPE, USERNAME};

fn login(url: String, password: &str) -> Login {
    Login {
        url,
        username: USERNAME.into(),
        password: password.into(),
    }
}

async fn taped() -> FakeHermes {
    let fake = FakeHermes::start(USERNAME, PASSWORD).await;
    fake.play(TAPE);
    fake
}

#[tokio::test]
async fn a_wrong_password_is_a_refusal() {
    let fake = taped().await;

    let opened = open_pipe(login(fake.url(), "wrong")).await;

    assert!(
        matches!(opened, Err(OpenError::Refused(_))),
        "{:?}",
        opened.err()
    );
}

#[tokio::test]
async fn a_dashboard_nothing_answers_at_is_unreachable() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port");
    let url = format!("http://{}", listener.local_addr().expect("bound"));
    drop(listener);

    let opened = open_pipe(login(url, PASSWORD)).await;

    assert!(
        matches!(opened, Err(OpenError::Unreachable(_))),
        "{:?}",
        opened.err()
    );
}

#[tokio::test]
async fn dropping_the_pipe_closes_the_dashboard_socket() {
    let fake = taped().await;
    let pipe = open_pipe(login(fake.url(), PASSWORD)).await.expect("opens");
    assert_eq!(fake.open_sockets(), 1);

    drop(pipe);

    tokio::time::timeout(Duration::from_secs(5), async {
        while fake.open_sockets() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the socket outlived its pipe");
}

#[tokio::test(flavor = "multi_thread")]
async fn translators_starting_together_share_one_login() {
    let fake = taped().await;
    let dir = tempfile::tempdir().unwrap();
    let open = || {
        let login = login(fake.url(), PASSWORD);
        let session = SharedSession::in_dir(dir.path(), &login);
        open_pipe_sharing(login, session)
    };

    let (first, second, third) = tokio::join!(open(), open(), open());

    let _open = (first.unwrap(), second.unwrap(), third.unwrap());
    assert_eq!(fake.logins(), 1);
}

#[tokio::test]
async fn a_shared_login_the_dashboard_no_longer_honours_is_replaced_once() {
    use std::os::unix::fs::PermissionsExt as _;
    let fake = taped().await;
    let dir = tempfile::tempdir().unwrap();
    let open = || {
        let login = login(fake.url(), PASSWORD);
        let session = SharedSession::in_dir(dir.path(), &login);
        open_pipe_sharing(login, session)
    };
    drop(open().await.unwrap());
    let file = std::fs::read_dir(dir.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert_eq!(
        std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let kept = std::fs::read_to_string(&file).unwrap();
    std::fs::write(
        &file,
        kept.replace("hermes_session_at=access", "hermes_session_at=lapsed"),
    )
    .unwrap();
    let before = fake.logins();

    let _second = open().await.unwrap();
    let _third = open().await.unwrap();

    assert_eq!(fake.logins(), before + 1);
}
