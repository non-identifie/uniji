//! Property tests over arbitrary lines sent to a connection.

use std::sync::atomic::{AtomicUsize, Ordering};

use proptest::prelude::*;
use proptest::sample::select;
use proptest::test_runner::{TestCaseError, TestRunner};

use super::*;

#[derive(Clone, Copy, Debug)]
enum Stage {
    BeforeHandshake,
    Client,
    Trusted,
}

struct Answer {
    response: Option<Envelope>,
    deferred: Option<RequestId>,
}

/// Every verb `decode_request` and `dispatch` name, so a generated
/// request reaches each decoder rather than `method_not_found`.
const VERBS: &[&str] = &[
    method::INITIALIZE,
    method::LIST_SESSIONS,
    method::NEW_SESSION,
    method::SESSION_OPTIONS,
    method::OPEN_SESSION,
    method::PAGE,
    method::PROMPT,
    method::FILE_UPLOAD,
    method::FILE_FETCH,
    uniji_protocol::daemon::method::SHUTDOWN,
    method::PERMISSION_RESPOND,
    method::ELICITATION_RESPOND,
    method::SET_TITLE,
    method::TOOL_CALL_CANCEL,
    method::TERMINAL_CANCEL,
    method::REWIND,
    method::FORK,
    method::CLOSE,
    method::RESUME,
    method::DELETE,
    method::ARCHIVE,
    method::UNARCHIVE,
    uniji_protocol::daemon::method::RUN_HOOKS,
    uniji_protocol::daemon::method::SELF_ARCHIVE,
    uniji_protocol::daemon::method::SELF_NEEDS_USER,
    uniji_protocol::daemon::method::SELF_SET_TITLE,
    uniji_protocol::daemon::method::SELF_FORK,
    uniji_protocol::daemon::method::SELF_START,
    uniji_protocol::daemon::method::SELF_LIST,
    uniji_protocol::daemon::method::SELF_CLOSE,
    uniji_protocol::daemon::method::SELF_CONFIGURE,
    method::MARK_READ,
    method::SET_MARK,
    method::SET_PARENT,
    method::DETACH,
    method::DISMISS_ATTENTION,
    method::DISARM_ARCHIVE,
    method::DIFF,
    method::REFERENCES,
    method::EXPLAIN,
    method::PUSH_REGISTER,
    method::SET_CONFIG_OPTION,
    method::SUBSCRIBE,
    method::LIST_DIRECTORY,
    method::LIST_AGENTS,
];

/// The verbs a bare `null` is a complete request for, and that touch
/// nothing but the daemon's own state.
const ANSWERED_WITHOUT_PARAMS: &[&str] = &[
    method::LIST_SESSIONS,
    method::LIST_AGENTS,
    uniji_protocol::daemon::method::SHUTDOWN,
];

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime")
}

fn serve(rt: &tokio::runtime::Runtime, stage: Stage, line: &str) -> Answer {
    rt.block_on(async {
        let daemon = test_state();
        let mut wire = match stage {
            Stage::BeforeHandshake => Wire::raw(&daemon),
            Stage::Client => Wire::open(&daemon).await,
            Stage::Trusted => Wire::greeted(Profile::Trusted, &daemon).await,
        };
        Answer {
            response: wire.reply_to(line).await,
            deferred: None,
        }
    })
}

fn stage() -> impl Strategy<Value = Stage> {
    prop_oneof![
        1 => Just(Stage::BeforeHandshake),
        2 => Just(Stage::Client),
        1 => Just(Stage::Trusted),
    ]
}

fn json_value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        any::<f64>().prop_map(Value::from),
        any::<String>().prop_map(Value::from),
    ];
    leaf.prop_recursive(3, 24, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
            prop::collection::hash_map(".{0,6}", inner, 0..4)
                .prop_map(|fields| Value::Object(fields.into_iter().collect())),
        ]
    })
}

fn request_id() -> impl Strategy<Value = RequestId> {
    prop_oneof![
        any::<i64>().prop_map(RequestId::Number),
        any::<String>().prop_map(RequestId::Text),
    ]
}

fn envelope_line(envelope: &Envelope) -> String {
    serde_json::to_string(envelope).expect("an envelope serializes")
}

/// Text, JSON that is mostly not an envelope, and well-formed
/// envelopes under invented and real method names.
fn line() -> impl Strategy<Value = String> {
    prop_oneof![
        any::<String>(),
        json_value().prop_map(|value| value.to_string()),
        (request_id(), any::<String>(), json_value())
            .prop_map(|(id, name, params)| { envelope_line(&Envelope::request(id, name, params)) }),
        (
            prop_oneof![
                Just(notification::CLIENT_PRESENCE.to_owned()),
                any::<String>()
            ],
            json_value()
        )
            .prop_map(|(name, params)| envelope_line(&Envelope::notification(name, params))),
    ]
}

#[test]
fn arbitrary_text_never_panics_and_malformed_lines_are_answered_by_kind() {
    let runtime = runtime();
    let parse_errors = AtomicUsize::new(0);
    let invalid_requests = AtomicUsize::new(0);

    TestRunner::default()
        .run(&(stage(), line()), |(stage, line)| {
            let answer = serve(&runtime, stage, &line);
            let expected = match serde_json::from_str::<Value>(&line) {
                Err(_) => Some((error_code::PARSE_ERROR, &parse_errors)),
                Ok(value) if serde_json::from_value::<Envelope>(value.clone()).is_err() => {
                    Some((error_code::INVALID_REQUEST, &invalid_requests))
                }
                Ok(_) => None,
            };
            let Some((code, counter)) = expected else {
                return Ok(());
            };
            counter.fetch_add(1, Ordering::Relaxed);
            let Some(Envelope::Response {
                id: None,
                payload: ResponsePayload::Error(error),
            }) = &answer.response
            else {
                return Err(TestCaseError::fail(format!(
                    "a malformed line was not answered with an id-less error: {:?}",
                    answer.response
                )));
            };
            prop_assert_eq!(error.code, code);
            Ok(())
        })
        .expect("a malformed line is answered with the code its kind owns");

    assert!(
        parse_errors.load(Ordering::Relaxed) > 0,
        "the generator never produced text that is not JSON"
    );
    assert!(
        invalid_requests.load(Ordering::Relaxed) > 0,
        "the generator never produced JSON that is not an envelope"
    );
}

#[test]
fn a_real_method_with_arbitrary_params_answers_with_the_requests_id() {
    let runtime = runtime();
    let requests = AtomicUsize::new(0);
    let results = AtomicUsize::new(0);
    let arbitrary = (stage(), request_id(), select(VERBS), json_value());
    let bare = (
        stage(),
        request_id(),
        select(ANSWERED_WITHOUT_PARAMS),
        Just(Value::Null),
    );

    TestRunner::default()
        .run(
            &prop_oneof![arbitrary, bare],
            |(stage, id, name, params)| {
                requests.fetch_add(1, Ordering::Relaxed);
                let line = envelope_line(&Envelope::request(id.clone(), name, params));
                let answer = serve(&runtime, stage, &line);
                match (answer.response, answer.deferred) {
                    (
                        Some(Envelope::Response {
                            id: Some(answered),
                            payload,
                        }),
                        None,
                    ) => {
                        prop_assert_eq!(answered, id);
                        if matches!(payload, ResponsePayload::Result(_)) {
                            results.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    (None, Some(held)) => prop_assert_eq!(held, id),
                    (response, deferred) => {
                        return Err(TestCaseError::fail(format!(
                            "{name} was not answered: {response:?}, deferred {deferred:?}"
                        )));
                    }
                }
                Ok(())
            },
        )
        .expect("every request is answered, or held, under its own id");

    let requests = requests.load(Ordering::Relaxed);
    let results = results.load(Ordering::Relaxed);
    assert!(
        results * 10 >= requests,
        "only {results} of {requests} requests reached a result; the generator is \
         exercising refusals alone"
    );
}
