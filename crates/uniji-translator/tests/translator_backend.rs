//! A declared translator backend is reached through `uniji-translator`, started
//! as a child process by the terminal client's connectors.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use uniji_cli::tui::{Translator, backends};
use uniji_client::handshake;
use uniji_client::merge::{LinkState, Merge, Reach};
use uniji_config::{Credential, CredentialStore, UserConfig};
use uniji_protocol::initialize::Implementation;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::ListSessionsRequest;

/// The one backend `config.toml` declares, `desk`, against `paseo`, with `password` kept.
fn declared_desk(
    home: &std::path::Path,
    paseo: &uniji_paseo::testing::FakePaseo,
    password: Option<&str>,
) -> uniji_tui::Backends {
    let credential = Credential {
        fields: [(
            uniji_cli::translated::CLIENT_ID.to_string(),
            "translator-backend-test".into(),
        )]
        .into(),
        password: password.map(Into::into),
        ..Credential::default()
    };
    declared_with(
        home,
        &format!("kind = \"paseo\"\naddress = \"{}\"\n", paseo.url),
        credential,
    )
}

/// The one backend `config.toml` declares, `desk`, whose table is `table`.
fn declared_with(
    home: &std::path::Path,
    table: &str,
    credential: Credential,
) -> uniji_tui::Backends {
    let path = home.join("config.toml");
    let config = UserConfig::parse(&format!("[servers.desk]\n{table}"), &path).expect("parses");
    let credentials = CredentialStore::at(home.join("credentials.toml"));
    credentials
        .set("desk", credential)
        .expect("keeps the credential");
    let translator = Translator {
        program: env!("CARGO_BIN_EXE_uniji-translator").into(),
        data_dir: home.join("data"),
        open_within: None,
    };
    let kinds = [uniji_cli::ServerKind::uniji()]
        .into_iter()
        .chain(uniji_cli::translated::kinds())
        .collect::<Vec<_>>();
    backends(&config, &credentials, &translator, &kinds).expect("backends")
}

#[tokio::test]
async fn a_paseo_backend_refusing_its_password_is_refused() {
    let paseo = uniji_paseo::testing::FakePaseo::start(Some("right")).await;
    let home = tempfile::tempdir().expect("a home");
    let backends = declared_desk(home.path(), &paseo, Some("wrong"));
    let [declared] = backends.declared.reached.as_slice() else {
        panic!("one backend reached");
    };
    let client = Implementation::new("translator-backend-test", "1");
    let Err(error) = backends.connectors.dial(declared.clone(), client).await else {
        panic!("a wrong password is refused");
    };
    assert!(uniji_client::Refused::within(&error), "{error:#}");
}

#[tokio::test]
async fn a_declared_paseo_backend_is_reached() {
    let paseo = uniji_paseo::testing::FakePaseo::start(None).await;
    let home = tempfile::tempdir().expect("a home");
    let backends = declared_desk(home.path(), &paseo, None);
    let [declared] = backends.declared.reached.as_slice() else {
        panic!("one backend reached: {:?}", backends.declared);
    };
    let link = backends
        .connectors
        .link(declared.clone())
        .await
        .expect("a link to the translator");
    let client = Implementation::new("translator-backend-test", "1");
    let mut connection = tokio::time::timeout(Duration::from_secs(30), handshake(link, &client))
        .await
        .expect("the handshake answers")
        .expect("a handshake");
    connection
        .writer
        .send(ClientRequest::ListSessions(ListSessionsRequest::default()))
        .await
        .expect("asks for the list");
    let listed = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let heard = connection
                .lines
                .next_line()
                .await
                .expect("reads")
                .expect("the translator stays");
            if heard.contains("\"sessions\"") {
                return heard;
            }
        }
    })
    .await
    .expect("the list answers");
    assert!(listed.contains("\"a1\""), "{listed}");
}

#[tokio::test]
async fn a_translator_whose_backend_goes_ends_while_its_client_is_idle() {
    let paseo = uniji_paseo::testing::FakePaseo::start(None).await;
    let home = tempfile::tempdir().expect("a home");
    let backends = declared_desk(home.path(), &paseo, None);
    let [declared] = backends.declared.reached.as_slice() else {
        panic!("one backend reached");
    };
    let client = Implementation::new("translator-backend-test", "1");
    let mut connection = backends
        .connectors
        .dial(declared.clone(), client)
        .await
        .expect("a handshake");
    drop(paseo);
    let ended = tokio::time::timeout(Duration::from_secs(15), async {
        while let Ok(Some(_)) = connection.lines.next_line().await {}
    })
    .await;
    assert!(ended.is_ok(), "the link stayed open after Paseo went");
}

/// Declares `desk` as `table` says, and expects the refusal's words after one dial.
async fn is_dialled_once_for_cleartext(table: &str, credential: Credential) {
    let home = tempfile::tempdir().expect("a home");
    let mut backends = declared_with(home.path(), table, credential);
    let declared = backends.declared.reached.remove(0);
    let redial = Arc::new(backends.connectors).redial(
        declared,
        Implementation::new("translator-backend-test", "1"),
    );
    let dials = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&dials);
    let merge = Merge::reaching(vec![(
        "desk".into(),
        Reach::Redialled {
            connected: None,
            redial: Box::new(move || {
                counted.fetch_add(1, Ordering::Relaxed);
                redial()
            }),
        },
    )]);

    let reason = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match merge.link(&"desk".into()) {
                Some(LinkState::Connecting) => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Some(LinkState::Down {
                    reason: Some(reason),
                }) => return reason,
                other => panic!("down with a reason; got {other:?}"),
            }
        }
    })
    .await
    .expect("the dial fails");

    assert!(
        reason.contains("refusing to send the credential to work in cleartext"),
        "{reason}"
    );
    assert!(!reason.contains("cannot be reached"), "{reason}");
    assert!(!reason.contains("refused the connection"), "{reason}");
    assert_eq!(dials.load(Ordering::Relaxed), 1);
}

fn with_password() -> Credential {
    Credential {
        password: Some("secret".into()),
        ..Credential::default()
    }
}

fn with_token() -> Credential {
    Credential {
        token: Some("secret".into()),
        ..Credential::default()
    }
}

#[tokio::test]
async fn a_paseo_password_refused_for_cleartext_is_dialled_once() {
    is_dialled_once_for_cleartext(
        "kind = \"paseo\"\naddress = \"ws://work:9/ws\"\n",
        with_password(),
    )
    .await;
}

#[tokio::test]
async fn a_hydra_token_refused_for_cleartext_is_dialled_once() {
    is_dialled_once_for_cleartext(
        "kind = \"hydra-acp\"\naddress = \"ws://work:9\"\n",
        with_token(),
    )
    .await;
}

#[tokio::test]
async fn a_hermes_password_refused_for_cleartext_is_dialled_once() {
    is_dialled_once_for_cleartext(
        "kind = \"hermes\"\naddress = \"http://work:9\"\n[servers.desk.hermes]\nusername = \"operator\"\n",
        with_password(),
    )
    .await;
}

#[tokio::test]
async fn an_opencode_token_refused_for_cleartext_is_dialled_once() {
    is_dialled_once_for_cleartext(
        "kind = \"opencode\"\naddress = \"http://work:9\"\n",
        with_token(),
    )
    .await;
}
