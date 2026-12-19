//! Properties over the wire envelope and the canonical frames in `frames/`.
//!
//! Failing cases are persisted beside this file as `wire_properties.proptest-regressions` and
//! committed, so a shrunk counterexample replays on every run until the bug is fixed.

// allow-expect-in-tests covers only `#[test]` functions, and a helper panicking
// is how a test reports a broken fixture.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::PathBuf;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicUsize, Ordering};

use proptest::prelude::*;
use proptest::sample::Index;
use proptest::test_runner::{Config, FileFailurePersistence, TestCaseError, TestRunner};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use uniji_protocol::account::{BalanceUnit, UsageBalance, UsageLevel, UsageWindow};
use uniji_protocol::event::Event;
use uniji_protocol::initialize::InitializeResponse;
use uniji_protocol::prompt::CancelToolCallRequest;
use uniji_protocol::session::{
    ArchiveSessionRequest, ListSessionsResponse, NewSessionResponse, OpenSessionResponse,
};
use uniji_protocol::{Envelope, RequestId, ResponsePayload, RpcError};

fn runner() -> TestRunner {
    TestRunner::new(Config {
        source_file: Some(file!()),
        failure_persistence: Some(Box::new(FileFailurePersistence::WithSource(
            "proptest-regressions",
        ))),
        ..Config::default()
    })
}

fn json_value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        any::<u64>().prop_map(Value::from),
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

fn non_null_json_value() -> impl Strategy<Value = Value> {
    json_value().prop_filter("`data: null` decodes as an absent `data`", |value| {
        !value.is_null()
    })
}

fn rpc_error() -> impl Strategy<Value = RpcError> {
    (
        any::<i64>(),
        any::<String>(),
        prop::option::of(non_null_json_value()),
    )
        .prop_map(|(code, message, data)| RpcError {
            code,
            message,
            data,
        })
}

fn envelope() -> impl Strategy<Value = Envelope> {
    let request = (
        request_id(),
        any::<String>(),
        prop::option::of(json_value()),
    )
        .prop_map(|(id, method, params)| Envelope::Request { id, method, params });
    let notification = (any::<String>(), prop::option::of(json_value()))
        .prop_map(|(method, params)| Envelope::Notification { method, params });
    let result = (request_id(), json_value()).prop_map(|(id, result)| Envelope::Response {
        id: Some(id),
        payload: ResponsePayload::Result(result),
    });
    let error =
        (prop::option::of(request_id()), rpc_error()).prop_map(|(id, error)| Envelope::Response {
            id,
            payload: ResponsePayload::Error(error),
        });
    prop_oneof![request, notification, result, error]
}

fn decodes_back_equal(envelope: &Envelope) -> Result<(), TestCaseError> {
    let line = serde_json::to_string(envelope).expect("an envelope serializes");
    let decoded: Envelope = serde_json::from_str(&line)
        .map_err(|error| TestCaseError::fail(format!("{line} does not decode: {error}")))?;
    prop_assert_eq!(&decoded, envelope);
    Ok(())
}

#[test]
fn an_envelope_survives_a_hop_through_text() {
    runner()
        .run(&envelope(), |envelope| decodes_back_equal(&envelope))
        .expect("every envelope decodes back equal");
}

#[test]
fn a_reused_request_carries_its_session_id_unchanged() {
    runner()
        .run(&(any::<String>(), any::<String>()), |(session_id, call)| {
            let archive = serde_json::to_value(ArchiveSessionRequest::new(session_id.as_str()))
                .expect("a request serializes");
            prop_assert_eq!(&archive, &serde_json::json!({"sessionId": session_id}));
            let cancel = CancelToolCallRequest::new(session_id.as_str(), call.as_str());
            let wire = serde_json::to_value(&cancel).expect("a request serializes");
            prop_assert_eq!(
                &wire,
                &serde_json::json!({"sessionId": session_id, "toolCallId": call})
            );
            let decoded: CancelToolCallRequest =
                serde_json::from_value(wire).expect("a request decodes");
            prop_assert_eq!(decoded.session_id.to_string(), session_id);
            prop_assert_eq!(decoded.tool_call_id.to_string(), call);
            Ok(())
        })
        .expect("every session id survives the wire");
}

fn envelope_shaped_json() -> impl Strategy<Value = Value> {
    let member = |key: &'static str, value: BoxedStrategy<Value>| {
        prop::option::weighted(0.6, value).prop_map(move |value| value.map(|v| (key, v)))
    };
    let id = prop_oneof![
        request_id().prop_map(|id| serde_json::to_value(id).expect("an id serializes")),
        Just(Value::Null),
    ]
    .boxed();
    let method = any::<String>().prop_map(Value::from).boxed();
    let version = prop_oneof![9 => Just(Value::from("2.0")), 1 => json_value()].boxed();
    (
        member("jsonrpc", version),
        member("id", id),
        member("method", method),
        member("params", json_value().boxed()),
        member("result", json_value().boxed()),
        member("error", json_value().boxed()),
    )
        .prop_map(|(version, id, method, params, result, error)| {
            Value::Object(
                [version, id, method, params, result, error]
                    .into_iter()
                    .flatten()
                    .map(|(key, value)| (key.to_string(), value))
                    .collect(),
            )
        })
}

#[test]
fn arbitrary_json_decodes_as_an_envelope_or_fails_without_panic() {
    let decoded = AtomicUsize::new(0);
    runner()
        .run(
            &prop_oneof![json_value(), envelope_shaped_json()],
            |value| {
                if let Ok(envelope) = serde_json::from_value::<Envelope>(value) {
                    decoded.fetch_add(1, Ordering::Relaxed);
                    decodes_back_equal(&envelope)?;
                }
                Ok(())
            },
        )
        .expect("what decodes re-encodes to an envelope that decodes equal");
    assert!(
        decoded.load(Ordering::Relaxed) > 0,
        "no generated JSON decoded as an envelope, so the round trip read nothing"
    );
}

#[test]
fn arbitrary_text_decodes_as_an_envelope_or_fails_without_panic() {
    runner()
        .run(&any::<String>(), |text| {
            if let Ok(envelope) = serde_json::from_str::<Envelope>(&text) {
                decodes_back_equal(&envelope)?;
            }
            Ok(())
        })
        .expect("text decodes as an envelope or is refused");
}

enum Read {
    Push,
    Result(fn(&Value) -> Option<Value>),
}

struct Frame {
    name: String,
    raw: Value,
    read: Option<Read>,
}

fn result_of<T: DeserializeOwned + Serialize>(payload: &Value) -> Option<Value> {
    let typed = serde_json::from_value::<T>(payload.clone()).ok()?;
    serde_json::to_value(typed).ok()
}

fn read_for(name: &str) -> Option<Read> {
    if name.starts_with("push.") {
        return Some(Read::Push);
    }
    let result: fn(&Value) -> Option<Value> = match name {
        "response.initialize" => result_of::<InitializeResponse>,
        "response.session-list" => result_of::<ListSessionsResponse>,
        "response.session-new" => result_of::<NewSessionResponse>,
        "response._sh.uniji-session-open" => result_of::<OpenSessionResponse>,
        _ => return None,
    };
    Some(Read::Result(result))
}

static FRAMES: LazyLock<Vec<Frame>> = LazyLock::new(|| {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("frames");
    let mut frames: Vec<Frame> = std::fs::read_dir(dir)
        .expect("frames/ lists")
        .map(|entry| entry.expect("frames/ lists").path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "json")
        })
        .map(|path| {
            let name = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .expect("frame names are UTF-8")
                .to_string();
            let text = std::fs::read_to_string(&path).expect("a frame reads");
            let raw = serde_json::from_str(&text).expect("a frame is JSON");
            let read = read_for(&name);
            Frame { name, raw, read }
        })
        .collect();
    frames.sort_by(|a, b| a.name.cmp(&b.name));
    frames
});

fn method_and_payload(read: &Read, envelope: Envelope) -> Option<(String, Value)> {
    match (read, envelope) {
        (Read::Push, Envelope::Notification { method, params }) => {
            Some((method, Envelope::params_or_null(params.as_ref())))
        }
        (
            Read::Result(_),
            Envelope::Response {
                payload: ResponsePayload::Result(result),
                ..
            },
        ) => Some((String::new(), result)),
        _ => None,
    }
}

fn read_typed(read: &Read, method: &str, payload: &Value) -> Option<Value> {
    match read {
        Read::Push => match Event::from_notification(method, payload.clone()) {
            Some(Ok(event)) => event.params().ok(),
            _ => None,
        },
        Read::Result(result) => result(payload),
    }
}

#[derive(Clone, Debug)]
enum Edit {
    Replace(Value),
    DeleteKey,
    HalveString,
}

#[derive(Clone, Debug)]
enum Step {
    Key(String),
    Index(usize),
}

fn paths(value: &Value) -> Vec<Vec<Step>> {
    fn walk(value: &Value, here: &mut Vec<Step>, out: &mut Vec<Vec<Step>>) {
        out.push(here.clone());
        match value {
            Value::Object(fields) => {
                for (key, child) in fields {
                    here.push(Step::Key(key.clone()));
                    walk(child, here, out);
                    here.pop();
                }
            }
            Value::Array(items) => {
                for (index, child) in items.iter().enumerate() {
                    here.push(Step::Index(index));
                    walk(child, here, out);
                    here.pop();
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(value, &mut Vec::new(), &mut out);
    out
}

fn node_mut<'a>(root: &'a mut Value, path: &[Step]) -> Option<&'a mut Value> {
    path.iter().try_fold(root, |node, step| match step {
        Step::Key(key) => node.get_mut(key),
        Step::Index(index) => node.get_mut(*index),
    })
}

fn apply(root: &mut Value, selector: usize, edit: &Edit) {
    let all = paths(root);
    let path = &all[selector % all.len()];
    match edit {
        Edit::Replace(value) => {
            if let Some(node) = node_mut(root, path) {
                *node = value.clone();
            }
        }
        Edit::HalveString => {
            if let Some(Value::String(text)) = node_mut(root, path) {
                let kept = text.chars().count() / 2;
                *text = text.chars().take(kept).collect();
            }
        }
        Edit::DeleteKey => {
            let Some((last, parent_path)) = path.split_last() else {
                return;
            };
            match (node_mut(root, parent_path), last) {
                (Some(Value::Object(fields)), Step::Key(key)) => {
                    fields.remove(key);
                }
                (Some(Value::Array(items)), Step::Index(index)) => {
                    items.remove(*index);
                }
                _ => {}
            }
        }
    }
}

fn edit() -> impl Strategy<Value = Edit> {
    prop_oneof![
        2 => json_value().prop_map(Edit::Replace),
        2 => Just(Edit::DeleteKey),
        1 => Just(Edit::HalveString),
    ]
}

#[test]
fn every_unmutated_frame_the_table_reaches_decodes() {
    let mut reached = 0;
    for frame in FRAMES.iter() {
        let Some(read) = &frame.read else { continue };
        let envelope: Envelope = serde_json::from_value(frame.raw.clone())
            .unwrap_or_else(|error| panic!("{} is not an envelope: {error}", frame.name));
        let (method, payload) = method_and_payload(read, envelope)
            .unwrap_or_else(|| panic!("{} is not the kind its reading expects", frame.name));
        assert!(
            read_typed(read, &method, &payload).is_some(),
            "{} does not decode as its type",
            frame.name
        );
        reached += 1;
    }
    let pushes = FRAMES
        .iter()
        .filter(|frame| frame.name.starts_with("push."))
        .count();
    assert_eq!(
        reached,
        pushes + 4,
        "the table reaches a frame it should not, or misses one"
    );
}

#[test]
fn a_mutated_frame_never_panics_and_its_typed_decode_is_idempotent() {
    let decoded = AtomicUsize::new(0);
    let strategy = (
        any::<Index>(),
        prop::collection::vec((any::<usize>(), edit()), 1..=3),
    );
    runner()
        .run(&strategy, |(which, edits)| {
            let frame = &FRAMES[which.index(FRAMES.len())];
            let mut mutated = frame.raw.clone();
            for (selector, edit) in &edits {
                apply(&mut mutated, *selector, edit);
            }
            let Ok(envelope) = serde_json::from_value::<Envelope>(mutated) else {
                return Ok(());
            };
            let Some(read) = &frame.read else {
                return Ok(());
            };
            let Some((method, payload)) = method_and_payload(read, envelope) else {
                return Ok(());
            };
            let Some(first) = read_typed(read, &method, &payload) else {
                return Ok(());
            };
            decoded.fetch_add(1, Ordering::Relaxed);
            let second = read_typed(read, &method, &first);
            prop_assert_eq!(
                second.as_ref(),
                Some(&first),
                "{} decodes differently on the second pass",
                frame.name
            );
            Ok(())
        })
        .expect("a mutated frame is refused or decodes idempotently");
    assert!(
        decoded.load(Ordering::Relaxed) > 0,
        "no mutated frame decoded, so the property read nothing"
    );
}

fn finite_f64() -> impl Strategy<Value = f64> {
    prop::num::f64::NORMAL | prop::num::f64::SUBNORMAL | prop::num::f64::ZERO
}

fn usage_window(used_pct: Option<f64>) -> UsageWindow {
    UsageWindow {
        id: "weekly".into(),
        label: "Weekly".into(),
        short_label: None,
        primary: true,
        used_pct,
        duration: None,
        resets_at: None,
        runs_out_at: None,
        level: UsageLevel::Normal,
    }
}

fn usage_balance(used: Option<f64>, remaining: Option<f64>, limit: Option<f64>) -> UsageBalance {
    UsageBalance {
        id: "extra".into(),
        label: "Extra".into(),
        unit: BalanceUnit::Usd,
        used,
        remaining,
        limit,
        resets_at: None,
        level: UsageLevel::Normal,
    }
}

fn survives_a_hop<T>(value: &T) -> Result<(), TestCaseError>
where
    T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let text = serde_json::to_string(value).expect("serializes");
    let back: T = serde_json::from_str(&text).expect("decodes");
    prop_assert_eq!(&back, value);
    Ok(())
}

#[test]
fn an_f64_in_the_account_types_survives_a_hop_through_text() {
    let reading = || prop::option::of(finite_f64());
    runner()
        .run(
            &(reading(), reading(), reading(), reading()),
            |(used_pct, used, remaining, limit)| {
                survives_a_hop(&usage_window(used_pct))?;
                survives_a_hop(&usage_balance(used, remaining, limit))
            },
        )
        .expect("a reading decodes back equal");
}

#[test]
fn the_float_that_lost_a_bit_survives_a_hop() {
    let drifted = -3.183_547_458_882_860_4e-152;
    survives_a_hop(&usage_window(Some(drifted))).expect("used_pct holds");
    survives_a_hop(&usage_balance(Some(drifted), None, None)).expect("used holds");
}
