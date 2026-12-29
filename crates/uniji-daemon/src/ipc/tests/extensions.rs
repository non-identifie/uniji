//! Linked extensions: the prefixes and capabilities they own and what they hear.

use super::*;

#[tokio::test]
async fn a_daemon_without_extensions_serves_no_review() {
    let state = test_state();
    let result = initialize_result_from(&state).await;
    assert_eq!(
        result.capabilities.capability::<Value>("sh.uniji/review"),
        None
    );

    let mut promoted = None;
    initialize(&mut promoted, &state).await;
    let refused = dispatch(
        "review/list",
        json!({"sessionId": "stub:1:s"}),
        &mut promoted,
        &state,
    )
    .await
    .expect_err("refused");
    assert_eq!(refused.code, error_code::METHOD_NOT_FOUND);
}

#[tokio::test]
async fn a_linked_extension_owns_its_prefix_and_capability() {
    let state = test_state();
    state.extensions.link(vec![Arc::new(
        crate::extension::stub::StubExtension::default(),
    )]);
    let result = initialize_result_from(&state).await;
    assert_eq!(
        result
            .capabilities
            .capability::<Value>(crate::extension::stub::CAPABILITY),
        Some(json!({}))
    );

    let mut promoted = None;
    initialize(&mut promoted, &state).await;
    let answered = dispatch("stub/echo", json!({"n": 1}), &mut promoted, &state)
        .await
        .expect("routed to the extension");
    assert_eq!(answered, json!({"method": "stub/echo", "params": {"n": 1}}));

    let unowned = dispatch("stubborn", json!({}), &mut promoted, &state)
        .await
        .expect_err("no owner");
    assert_eq!(unowned.code, error_code::METHOD_NOT_FOUND);
}

use crate::extension::stub;

fn stub_linked() -> (Arc<SharedState>, Arc<stub::StubExtension>) {
    let state = test_state();
    let stub = Arc::new(stub::StubExtension::default());
    state.extensions.link(vec![stub.clone()]);
    (state, stub)
}

#[tokio::test]
async fn an_extensions_method_is_withheld_from_the_trusted_profile_unless_granted() {
    let (state, _stub) = stub_linked();
    let mut promoted = None;
    initialize_as(Profile::Trusted, &mut promoted, &state).await;

    let refused = dispatch("stub/echo", json!({}), &mut promoted, &state)
        .await
        .expect_err("withheld");
    assert_eq!(refused.code, error_code::METHOD_NOT_GRANTED);

    dispatch(stub::TRUSTED, json!({}), &mut promoted, &state)
        .await
        .expect("granted");
}

#[tokio::test]
async fn what_an_extension_owes_after_its_reply_follows_it() {
    let (state, _stub) = stub_linked();
    let mut promoted = None;
    initialize_as(Profile::Client, &mut promoted, &state).await;

    let wire = promoted.as_mut().expect("opened");
    wire.send(json!({"jsonrpc": "2.0", "id": 2, "method": stub::FOLLOWED, "params": {}}))
        .await;
    let frames = wire
        .read_until("the reply and what follows it", |frames| {
            frames.iter().any(|frame| frame["method"] == stub::FOLLOWED)
        })
        .await;

    let reply = answers(&frames, 2).expect("answered");
    assert!(frames[reply].get("result").is_some(), "{frames:?}");
    let followed = frames
        .iter()
        .position(|frame| frame["method"] == stub::FOLLOWED)
        .expect("followed");
    assert!(reply < followed, "{frames:?}");
}

#[tokio::test]
async fn an_extension_refuses_an_initialize_before_the_connection_is_promoted() {
    let (state, _stub) = stub_linked();
    let mut promoted = None;
    let mut params = initialize_params(Profile::Client);
    params["_meta"][stub::REFUSED] = json!(true);

    let refused = dispatch(method::INITIALIZE, params, &mut promoted, &state)
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    dispatch(method::LIST_SESSIONS, Value::Null, &mut promoted, &state)
        .await
        .expect_err("the connection was not greeted");
}

#[tokio::test]
async fn an_extension_hears_of_a_connection_ending() {
    let (state, stub) = stub_linked();
    let lease = ConnectionLease::new(state.clone());
    let id = lease.id();
    assert_eq!(stub.calls(), Vec::<String>::new());

    drop(lease);

    assert_eq!(stub.calls(), [format!("disconnected {id}")]);
}

#[tokio::test]
async fn an_extension_notifies_the_connection_that_asked_and_no_other() {
    let (state, _stub) = stub_linked();
    let mut asking = Wire::open(&state).await;
    let mut other = Wire::open(&state).await;

    asking
        .send(json!({"jsonrpc": "2.0", "id": 2, "method": stub::NOTIFIED, "params": {}}))
        .await;
    asking
        .read_until("the notification", |frames| {
            frames.iter().any(|frame| frame["method"] == stub::NOTIFIED)
        })
        .await;

    other
        .send(json!({"jsonrpc": "2.0", "id": 2, "method": method::LIST_SESSIONS}))
        .await;
    let before_the_reply = other
        .read_until("the reply", |frames| answers(frames, 2).is_some())
        .await;
    assert!(
        before_the_reply
            .iter()
            .all(|frame| frame["method"] != stub::NOTIFIED),
        "got {before_the_reply:?}"
    );
}

#[tokio::test]
async fn an_extensions_key_is_on_every_row_and_sent_again_when_it_says_so() {
    let (state, _stub) = stub_linked();
    let session_id = mint(&state).await;
    let mut client = Wire::open(&state).await;

    client
        .send(json!({"jsonrpc": "2.0", "id": 2, "method": method::LIST_SESSIONS}))
        .await;
    let frames = client
        .read_until("the list", |frames| answers(frames, 2).is_some())
        .await;
    let listed = &frames[answers(&frames, 2).expect("answered")]["result"]["sessions"][0];
    assert_eq!(listed["_meta"][stub::ROW_KEY], json!(session_id));

    client
        .send(
            json!({"jsonrpc": "2.0", "id": 3, "method": stub::REPUBLISHED,
            "params": {"sessionId": session_id}}),
        )
        .await;
    let is_row = |frame: &Value| frame["method"] == notification::SESSION_CHANGED;
    let frames = client
        .read_until("the row", |frames| frames.iter().any(is_row))
        .await;
    let row = frames.iter().find(|frame| is_row(frame)).expect("sent");
    let meta = &row["params"]["session"]["_meta"];
    assert_eq!(meta[stub::ROW_KEY], json!(session_id));
    assert!(meta["sh.uniji/session"].is_object(), "{meta}");
}
