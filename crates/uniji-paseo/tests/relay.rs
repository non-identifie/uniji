use std::time::Duration;
use uniji_protocol::initialize::InitializeRequestExt;

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;
use uniji_paseo::relay::{self, Channel, Offer, OfferError};
use uniji_paseo::testing::FakePaseo;
use uniji_paseo::{Delivery, Endpoint, OpenError, Pipe, open_pipe};

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/tweetnacl-bundle.json")).expect("fixture")
}

/// The vector's secret keys are consecutive bytes from `first`, as its `source` generates them.
fn secret(first: u8) -> [u8; 32] {
    std::array::from_fn(|index| first + u8::try_from(index).expect("below 32"))
}

fn key(value: &Value) -> [u8; 32] {
    STANDARD
        .decode(value.as_str().expect("a key"))
        .expect("base64")
        .try_into()
        .expect("32 bytes")
}

fn offer_link(offer: &Value) -> String {
    format!(
        "https://app.paseo.sh/#offer={}",
        URL_SAFE_NO_PAD.encode(offer.to_string())
    )
}

#[test]
fn a_pairing_link_reads_as_a_relay_endpoint() {
    let link = offer_link(&json!({
        "v": 2, "serverId": "srv_abc", "daemonPublicKeyB64": fixture()["daemonPublicKey"],
        "relay": {"endpoint": "relay.paseo.sh:443", "useTls": true},
    }));
    let endpoint = Endpoint::declared("paseo+wss://Desk", None, Some(link), "c".into())
        .expect("a relay endpoint");
    assert!(matches!(endpoint, Endpoint::Relay { .. }));
    let direct = Endpoint::declared("host:6767", None, None, "c".into()).expect("direct");
    assert!(matches!(direct, Endpoint::Direct { url, .. } if url == "ws://host:6767/ws"));
}

#[test]
fn an_offer_link_parses() {
    let link = offer_link(&json!({
        "v": 2, "serverId": "srv_abc", "daemonPublicKeyB64": fixture()["daemonPublicKey"],
        "relay": {"endpoint": "relay.paseo.sh:443", "useTls": true},
    }));
    let offer = Offer::parse(&link).expect("parses");
    assert_eq!(offer.server_id, "srv_abc");
    assert_eq!(offer.daemon_public_key, key(&fixture()["daemonPublicKey"]));
    assert_eq!(offer.endpoint, "relay.paseo.sh:443");
    assert!(offer.use_tls);
}

#[test]
fn an_offer_without_use_tls_defaults_to_tls() {
    let link = offer_link(&json!({
        "v": 2, "serverId": "srv_abc", "daemonPublicKeyB64": fixture()["daemonPublicKey"],
        "relay": {"endpoint": "relay.paseo.sh:443"},
    }));
    assert!(Offer::parse(&link).expect("parses").use_tls);
}

#[test]
fn a_relay_uri_is_refused_by_name() {
    let refused = Offer::parse("relay://relay.paseo.sh:443/srv_abc?key=abc&ssl=true");
    assert!(
        matches!(refused, Err(OfferError::NotAnOfferLink)),
        "{refused:?}"
    );
}

#[test]
fn a_short_daemon_key_is_refused() {
    let link = offer_link(&json!({
        "v": 2, "serverId": "srv_abc", "daemonPublicKeyB64": STANDARD.encode([1u8; 16]),
        "relay": {"endpoint": "relay.paseo.sh:443", "useTls": true},
    }));
    assert!(matches!(Offer::parse(&link), Err(OfferError::Key)));
}

#[test]
fn a_tweetnacl_bundle_opens() {
    let vector = fixture();
    let daemon =
        Channel::new(&key(&vector["clientPublicKey"]), &secret(1)).expect("a contributory key");
    let bundle = STANDARD
        .decode(vector["bundle"].as_str().expect("bundle"))
        .expect("base64");
    let opened = daemon.open(&bundle).expect("opens");
    assert_eq!(
        opened,
        vector["plaintext"].as_str().expect("text").as_bytes()
    );
}

/// The identity point makes every shared secret zero, so anyone could read
/// the channel; Paseo's own client refuses it.
#[test]
fn a_low_order_key_is_refused() {
    assert!(Channel::new(&[0; 32], &secret(33)).is_err());
}

#[tokio::test]
async fn an_offer_with_a_low_order_key_is_refused_by_name() {
    let paseo = FakePaseo::start_relay(None).await;
    let mut offer = Offer::parse(paseo.offer_link.as_deref().expect("a relay")).expect("parses");
    offer.daemon_public_key = [0; 32];
    let opened = open_pipe(Endpoint::Relay {
        offer,
        password: None,
        client_id: "client-test".into(),
    })
    .await;
    let Err(OpenError::Refused(message)) = opened else {
        panic!("not refused: {:?}", opened.err());
    };
    assert!(message.contains("key"), "{message}");
}

#[test]
fn a_sealed_bundle_round_trips() {
    let vector = fixture();
    let client =
        Channel::new(&key(&vector["daemonPublicKey"]), &secret(33)).expect("a contributory key");
    let daemon =
        Channel::new(&key(&vector["clientPublicKey"]), &secret(1)).expect("a contributory key");
    let sealed = client.seal(b"ping");
    assert_eq!(sealed.len(), 24 + 16 + 4);
    assert_eq!(daemon.open(&sealed).expect("opens"), b"ping");
    assert!(daemon.open(&sealed[..30]).is_err());
}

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
    serde_json::to_value(uniji_protocol::initialize::InitializeRequest::uniji_client(
        uniji_protocol::initialize::Implementation::new("uniji-test", "0.0.0"),
    ))
    .expect("encodes")
}

fn relayed(paseo: &FakePaseo, password: Option<&str>) -> Endpoint {
    Endpoint::Relay {
        offer: Offer::parse(paseo.offer_link.as_deref().expect("a relay")).expect("parses"),
        password: password.map(str::to_string),
        client_id: "client-test".into(),
    }
}

#[tokio::test]
async fn a_relay_pipe_lists_the_daemons_agent() {
    let paseo = FakePaseo::start_relay(Some("pw")).await;
    let mut pipe = open_pipe(relayed(&paseo, Some("pw"))).await.expect("opens");
    ask(&mut pipe, 1, "initialize", initialize_params()).await;
    let listed = ask(
        &mut pipe,
        2,
        "session/list",
        json!({"_meta": {"sh.uniji/sessionList": {"reread": true}}}),
    )
    .await;
    let sessions = listed["result"]["sessions"].as_array().expect("sessions");
    assert_eq!(sessions.len(), 1, "{listed}");
    let hellos = paseo.hellos.lock().expect("unpoisoned").clone();
    insta::with_settings!({omit_expression => true}, {
        insta::assert_json_snapshot!(hellos[0]["auth"]);
    });
    assert_eq!(hellos[0]["clientId"], "client-test");
    assert_eq!(hellos[0]["clientType"], "mobile");
}

/// Past a second the client has said hello twice, and each hello gets its own
/// `e2ee_ready`; the late one must not read as a frame that failed to open.
#[tokio::test]
async fn a_daemon_slow_to_answer_the_handshake_still_opens() {
    let paseo = FakePaseo::start_relay(None).await;
    paseo.answer_handshake_after(Duration::from_millis(1500));
    let mut pipe = open_pipe(relayed(&paseo, None)).await.expect("opens");
    let greeted = ask(&mut pipe, 1, "initialize", initialize_params()).await;
    assert!(greeted["result"].is_object(), "{greeted}");
}

#[tokio::test]
async fn a_relay_whose_daemon_never_answers_has_no_daemon() {
    let paseo = FakePaseo::start_relay(None).await;
    paseo.answer_handshake_after(Duration::from_secs(5));
    let timing = relay::Timing {
        handshake: Duration::from_millis(300),
        ..relay::Timing::default()
    };
    let opened = uniji_paseo::open_pipe_timed(relayed(&paseo, None), timing).await;
    let Err(OpenError::Failed(message)) = opened else {
        panic!("not a missing daemon: {:?}", opened.err());
    };
    assert!(message.contains("is it running"), "{message}");
}

#[tokio::test]
async fn a_wrong_relay_password_is_refused_by_name() {
    let paseo = FakePaseo::start_relay(Some("pw")).await;
    let refused = open_pipe(relayed(&paseo, Some("nope"))).await;
    let Err(OpenError::Refused(message)) = refused else {
        panic!("not refused: {:?}", refused.err());
    };
    assert!(message.to_lowercase().contains("password"), "{message}");
}

#[tokio::test]
async fn a_wrong_daemon_key_fails_by_name_in_time() {
    let paseo = FakePaseo::start_relay(None).await;
    let mut offer = Offer::parse(paseo.offer_link.as_deref().expect("a relay")).expect("parses");
    offer.daemon_public_key = key(&fixture()["clientPublicKey"]);
    let opened = tokio::time::timeout(
        Duration::from_secs(5),
        open_pipe(Endpoint::Relay {
            offer,
            password: None,
            client_id: "client-test".into(),
        }),
    )
    .await
    .expect("answered in time");
    let Err(OpenError::Failed(message)) = opened else {
        panic!("not closed: {:?}", opened.err());
    };
    assert!(message.contains("pair"), "{message}");
}

#[tokio::test]
async fn a_20_mib_upload_crosses_the_relay() {
    let paseo = FakePaseo::start_relay(None).await;
    let offer = Offer::parse(paseo.offer_link.as_deref().expect("a relay")).expect("parses");
    let (mut sink, _stream) = relay::dial(&offer, relay::Timing::default())
        .await
        .expect("dials");
    let upload = vec![7u8; 20 * 1024 * 1024];
    sink.send(Message::binary(upload)).await.expect("sends");
    let waited = tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            if let Some(size) = *paseo.last_binary.lock().expect("unpoisoned") {
                return size;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("arrived in time");
    assert_eq!(waited, 20 * 1024 * 1024);
}

#[tokio::test]
async fn a_relay_that_stops_answering_ends_the_link() {
    let paseo = FakePaseo::start_relay(None).await;
    paseo.ignore_pings();
    let offer = Offer::parse(paseo.offer_link.as_deref().expect("a relay")).expect("parses");
    let timing = relay::Timing {
        handshake: Duration::from_secs(2),
        ping_every: Duration::from_millis(100),
        pong_within: Duration::from_millis(150),
    };
    let (_sink, mut stream) = relay::dial(&offer, timing).await.expect("dials");
    let ended = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(Ok(_)) = stream.next().await {}
    })
    .await;
    assert!(
        ended.is_ok(),
        "the link outlived a relay that stopped answering"
    );
}
