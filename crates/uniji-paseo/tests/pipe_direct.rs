use std::time::Duration;
use uniji_protocol::initialize::InitializeRequestExt;

use serde_json::{Value, json};
use uniji_paseo::relay::Timing;
use uniji_paseo::testing::FakePaseo;
use uniji_paseo::{Delivery, Endpoint, OpenError, Pipe, open_pipe, open_pipe_timed};

async fn ask(pipe: &mut Pipe, id: i64, method: &str, params: Value) -> Value {
    let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
    pipe.send(request.to_string()).expect("open");
    loop {
        let delivery = tokio::time::timeout(Duration::from_secs(5), pipe.next())
            .await
            .expect("answered in time");
        let Delivery::Frame(frame) = delivery else {
            panic!("closed before answering: {delivery:?}");
        };
        let reply: Value = serde_json::from_str(&frame).expect("json");
        if reply["id"] == json!(id) {
            return reply;
        }
    }
}

fn initialize_params() -> Value {
    let initialize = uniji_protocol::initialize::InitializeRequest::uniji_client(
        uniji_protocol::initialize::Implementation::new("uniji-test", "0.0.0"),
    );
    serde_json::to_value(initialize).expect("encodes")
}

fn direct(paseo: &FakePaseo, password: &str) -> Endpoint {
    Endpoint::Direct {
        url: paseo.url.clone(),
        password: Some(password.into()),
        client_id: "client-test".into(),
    }
}

#[tokio::test]
async fn a_direct_pipe_says_whose_it_is() {
    let paseo = FakePaseo::start(Some("pw")).await;
    let _pipe = open_pipe(direct(&paseo, "pw")).await.expect("opens");
    let hellos = paseo.hellos.lock().expect("unpoisoned").clone();
    assert_eq!(hellos[0]["clientId"], "client-test");
}

#[tokio::test]
async fn a_direct_hello_carries_the_password_too() {
    let paseo = FakePaseo::start(Some("pw")).await;
    paseo.check_direct_hellos();
    let _pipe = open_pipe(direct(&paseo, "pw")).await.expect("opens");
    let hellos = paseo.hellos.lock().expect("unpoisoned").clone();
    insta::with_settings!({omit_expression => true}, {
        insta::assert_json_snapshot!(hellos[0]["auth"]);
    });
}

#[tokio::test]
async fn a_direct_pipe_ends_when_paseo_goes_silent() {
    let paseo = FakePaseo::start(Some("pw")).await;
    let timing = Timing {
        ping_every: Duration::from_millis(500),
        pong_within: Duration::from_secs(1),
        ..Timing::default()
    };
    let mut pipe = open_pipe_timed(direct(&paseo, "pw"), timing)
        .await
        .expect("opens");
    ask(&mut pipe, 1, "initialize", initialize_params()).await;
    paseo.ignore_pings();
    let silence = timing.ping_every + timing.pong_within;
    let closed = tokio::time::timeout(silence * 20, async {
        loop {
            if let Delivery::Closed(reason) = pipe.next().await {
                return reason;
            }
        }
    })
    .await
    .expect("the pipe outlived a Paseo that stopped answering");
    assert!(closed.is_some(), "closed with no reason");
}

#[tokio::test]
async fn a_wss_address_is_dialed_over_tls() {
    let paseo = FakePaseo::start(Some("pw")).await;
    let opened = open_pipe(Endpoint::Direct {
        url: paseo.url.replace("ws://", "wss://"),
        password: Some("pw".into()),
        client_id: "client-test".into(),
    })
    .await;
    assert!(
        matches!(opened, Err(OpenError::Unreachable(_))),
        "a plain socket answered a wss address: {:?}",
        opened.err()
    );
}

#[tokio::test]
async fn a_direct_pipe_lists_the_daemons_agent() {
    let paseo = FakePaseo::start(Some("pw")).await;
    let mut pipe = open_pipe(direct(&paseo, "pw")).await.expect("opens");
    let greeted = ask(&mut pipe, 1, "initialize", initialize_params()).await;
    assert!(greeted["result"].is_object(), "{greeted}");
    let listed = ask(
        &mut pipe,
        2,
        "session/list",
        json!({"_meta": {"sh.uniji/sessionList": {"reread": true}}}),
    )
    .await;
    let sessions = listed["result"]["sessions"].as_array().expect("sessions");
    assert_eq!(sessions.len(), 1, "{listed}");
}

/// Paseo going while calls keep arriving: each pipe must close with a reason,
/// never leave a call unanswered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pipe_closes_when_paseo_dies_under_calls() {
    for round in 0..50 {
        let paseo = FakePaseo::start(Some("pw")).await;
        let mut pipe = open_pipe(direct(&paseo, "pw")).await.expect("opens");
        ask(&mut pipe, 1, "initialize", initialize_params()).await;
        drop(paseo);
        let closed = tokio::time::timeout(Duration::from_secs(5), async {
            let mut id = 2;
            loop {
                let request =
                    json!({"jsonrpc": "2.0", "id": id, "method": "session/list", "params": {}});
                id += 1;
                let _ = pipe.send(request.to_string());
                if let Ok(Delivery::Closed(reason)) =
                    tokio::time::timeout(Duration::from_millis(50), pipe.next()).await
                {
                    return reason;
                }
            }
        })
        .await;
        let reason = closed.unwrap_or_else(|_| panic!("round {round}: never closed"));
        assert!(
            reason.is_some_and(|reason| reason.contains("paseo connection closed")),
            "round {round}"
        );
    }
}

#[tokio::test]
async fn a_wrong_password_is_refused_by_name() {
    let paseo = FakePaseo::start(Some("pw")).await;
    let refused = open_pipe(direct(&paseo, "nope")).await;
    let Err(OpenError::Refused(message)) = refused else {
        panic!("not refused: {:?}", refused.err());
    };
    assert!(message.to_lowercase().contains("password"), "{message}");
}

#[tokio::test]
async fn an_unreachable_daemon_is_named() {
    let closed = std::net::TcpListener::bind("127.0.0.1:0").expect("binds");
    let address = closed.local_addr().expect("bound");
    drop(closed);
    let opened = tokio::time::timeout(
        Duration::from_secs(2),
        open_pipe(Endpoint::Direct {
            url: format!("ws://{address}/ws"),
            password: None,
            client_id: "client-test".into(),
        }),
    )
    .await
    .expect("answered in time");
    assert!(
        matches!(opened, Err(OpenError::Unreachable(_))),
        "{:?}",
        opened.err()
    );
}
