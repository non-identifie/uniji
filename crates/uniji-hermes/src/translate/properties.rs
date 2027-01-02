use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::TestRunner;
use serde_json::{Number, Value, json};

use super::*;

const KINDS: [&str; 8] = [
    "message.delta",
    "reasoning.delta",
    "tool.start",
    "tool.complete",
    "session.usage",
    "todo.updated",
    "message.complete",
    "status.update",
];
const TOOLS: [&str; 8] = [
    "terminal",
    "execute_code",
    "read_file",
    "write_file",
    "patch",
    "search_files",
    "web_extract",
    "unheard_of",
];
const STATUSES: [&str; 6] = [
    "interrupted",
    "error",
    "in_progress",
    "completed",
    "cancelled",
    "pending",
];

fn json_value() -> BoxedStrategy<Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        any::<i64>().prop_map(Value::from),
        any::<u64>().prop_map(Value::from),
        any::<f64>().prop_map(|float| Number::from_f64(float).map_or(Value::Null, Value::Number)),
        any::<String>().prop_map(Value::String),
    ];
    leaf.prop_recursive(3, 32, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
            prop::collection::hash_map(any::<String>(), inner, 0..4)
                .prop_map(|map| Value::Object(map.into_iter().collect())),
        ]
    })
    .boxed()
}

/// Mostly the shape the translator reads, sometimes anything: arbitrary JSON
/// alone only proves the decoders refuse.
fn or_hostile(shaped: impl Strategy<Value = Value> + 'static) -> BoxedStrategy<Value> {
    prop_oneof![4 => shaped, 1 => json_value()].boxed()
}

fn string() -> BoxedStrategy<Value> {
    or_hostile(any::<String>().prop_map(Value::from))
}

fn word(words: &'static [&'static str]) -> BoxedStrategy<Value> {
    or_hostile(prop::sample::select(words.to_vec()).prop_map(Value::from))
}

fn count() -> BoxedStrategy<Value> {
    or_hostile(prop_oneof![0_u64..200, any::<u64>()].prop_map(Value::from))
}

fn exit_code() -> BoxedStrategy<Value> {
    or_hostile(prop::sample::select(vec![0_i64, 1, 130, -1]).prop_map(Value::from))
}

fn tool_result() -> BoxedStrategy<Value> {
    let object = (string(), string(), exit_code(), any::<bool>()).prop_map(
        |(output, error, exit_code, truncated)| {
            json!({ "output": output, "error": error, "exit_code": exit_code,
                    "truncated": truncated })
        },
    );
    or_hostile(prop_oneof![
        any::<String>().prop_map(Value::from),
        object.clone(),
        object.prop_map(|object| Value::from(object.to_string())),
    ])
}

fn todos() -> BoxedStrategy<Value> {
    let todo = (word(&STATUSES), string(), string()).prop_map(
        |(status, content, id)| json!({ "status": status, "content": content, "id": id }),
    );
    or_hostile(prop::collection::vec(todo, 0..4).prop_map(Value::Array))
}

fn payload_of(kind: &str) -> BoxedStrategy<Value> {
    match kind {
        "message.delta" | "reasoning.delta" => {
            string().prop_map(|text| json!({ "text": text })).boxed()
        }
        "tool.start" => (string(), word(&TOOLS), string(), json_value())
            .prop_map(|(tool_id, name, context, args)| {
                json!({ "tool_id": tool_id, "name": name, "context": context, "args": args })
            })
            .boxed(),
        "tool.complete" => (string(), tool_result())
            .prop_map(|(tool_id, result)| json!({ "tool_id": tool_id, "result": result }))
            .boxed(),
        "session.usage" => (count(), count())
            .prop_map(|(used, max)| {
                json!({ "usage": { "context_used": used, "context_max": max } })
            })
            .boxed(),
        "todo.updated" => todos().prop_map(|todos| json!({ "todos": todos })).boxed(),
        "message.complete" => (word(&STATUSES), string(), string())
            .prop_map(|(status, text, error)| {
                json!({ "status": status, "text": text, "error": error })
            })
            .boxed(),
        _ => json_value(),
    }
}

fn gateway_event() -> BoxedStrategy<GatewayEvent> {
    prop_oneof![
        prop::sample::select(KINDS.to_vec()).prop_map(String::from),
        any::<String>(),
    ]
    .prop_flat_map(|kind| {
        (payload_of(&kind), any::<String>(), any::<Option<u64>>()).prop_map(
            move |(payload, session_id, seq)| GatewayEvent {
                kind: kind.clone(),
                session_id,
                payload,
                seq,
                admission: None,
                generation: None,
            },
        )
    })
    .boxed()
}

fn delivery_row() -> BoxedStrategy<Value> {
    let timestamp = or_hostile(
        any::<f64>().prop_map(|float| Number::from_f64(float).map_or(Value::Null, Value::Number)),
    );
    let display_kind = or_hostile(
        prop::sample::select(vec!["internal_notification", "steer", "user"]).prop_map(Value::from),
    );
    let text = or_hostile(
        prop_oneof![
            any::<String>(),
            "\\[Cronjob \"[a-z ]{0,8}\" output[^\n]{0,12}\n+[ -~]{0,12}",
        ]
        .prop_map(Value::from),
    );
    (timestamp, display_kind, text)
        .prop_map(|(timestamp, display_kind, text)| {
            json!({ "timestamp": timestamp, "display_kind": display_kind, "text": text })
        })
        .boxed()
}

#[test]
fn every_known_kind_is_reached_with_output() {
    let mut runner = TestRunner::deterministic();
    for kind in KINDS.iter().filter(|kind| **kind != "status.update") {
        let reached = (0..200).any(|_| {
            let payload = payload_of(kind)
                .new_tree(&mut runner)
                .expect("tree")
                .current();
            let gateway = GatewayEvent {
                kind: (*kind).into(),
                session_id: "s".into(),
                payload,
                seq: None,
                admission: None,
                generation: None,
            };
            !event(&gateway, "s").is_empty()
        });
        assert!(reached, "{kind}: no generated payload produced output");
    }
}

proptest! {
    #[test]
    fn a_hostile_payload_never_panics_the_translator(gateway in gateway_event()) {
        let translated = event(&gateway, "s");
        if !KINDS.contains(&gateway.kind.as_str()) {
            prop_assert!(translated.is_empty());
        }
        if gateway.kind == "message.complete" {
            let ends = matches!(
                translated.last(),
                Some(Translated::TurnEnd { .. } | Translated::Failed { .. })
            );
            prop_assert!(ends);
        }
    }

    #[test]
    fn a_hostile_row_never_panics_the_row_readers(row in delivery_row()) {
        let seconds = row["timestamp"].as_f64();
        prop_assert_eq!(written(&row).is_some(), seconds.is_some_and(|s| s >= 0.0));
        if row["display_kind"] != "internal_notification" {
            prop_assert_eq!(delivery_of(&row), None);
        }
        let _ = delivery_text(row["text"].as_str().unwrap_or_default());
    }

    #[test]
    fn arbitrary_text_never_panics_the_delivery_reader(text in any::<String>()) {
        let _ = delivery_text(&text);
    }

    #[test]
    fn a_delivery_is_read_back_as_written(
        name in "[^\\n]*",
        output in any::<String>(),
    ) {
        let text = format!("[Cronjob \"{name}\" output \u{2014} scheduled job.]\n\n{output}");
        let row = json!({ "display_kind": "internal_notification", "text": text });
        let expected = (name, output.trim_start_matches('\n').to_string());
        prop_assert_eq!(delivery_text(&text), Some(expected.clone()));
        prop_assert_eq!(delivery_of(&row), Some(expected));
    }
}
