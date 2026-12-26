//! How the open session's config options are read and folded, from a snapshot, a pushed
//! update and the answer to a set.

use super::tests::*;
use super::*;

/// A set holding one select, `model`, at `current`.
fn model_at(current: &str) -> Value {
    serde_json::json!({"configOptions": [{
        "configId": "model", "name": "Model", "category": "model", "type": "select",
        "currentValue": current,
        "options": [{"value": "a", "name": "A"}, {"value": "b", "name": "B"}],
    }]})
}

fn model(backend: &Backend) -> Option<String> {
    let options = &backend.open.as_ref()?.options;
    let value = serde_json::to_value(options.first()?).ok()?;
    value["currentValue"].as_str().map(str::to_string)
}

fn options_at(current: &str) -> Vec<SessionConfigOption> {
    read_options(&"local".into(), "s", &model_at(current)).expect("a set of options")
}

#[test]
fn an_option_update_without_its_options_leaves_the_open_ones() {
    let mut backend = opened_backend();
    let update = |options: Option<Value>| {
        let mut update = serde_json::json!({"sessionUpdate": CONFIG_OPTION_UPDATE});
        if let Some(options) = options {
            update["configOptions"] = options;
        }
        serde_json::json!({"sessionId": "s", "update": update})
    };
    assert!(backend.fold_listed(update(Some(model_at("a")["configOptions"].clone()))));
    assert!(!backend.fold_listed(update(None)), "no options is not none");
    assert!(!backend.fold_listed(update(Some(serde_json::json!("model")))));
    assert_eq!(model(&backend).as_deref(), Some("a"));
}

#[test]
fn a_pushed_set_the_open_snapshot_covers_is_dropped() {
    let mut backend = opened_backend();
    let asked = RequestId::Number(3);
    if let Some(open) = &mut backend.open {
        open.awaited = Some(asked.clone());
    }
    assert!(!backend.fold_options("s", Some(19), options_at("a")));
    let mut snapshot = model_at("b");
    snapshot["transcript"] = serde_json::json!([]);
    snapshot["seq"] = serde_json::json!(20);
    snapshot["state"] = serde_json::json!("idle");
    snapshot["pendingPermissions"] = serde_json::json!([]);
    snapshot["pendingElicitations"] = serde_json::json!([]);
    assert!(backend.read_open(&asked, &ResponsePayload::Result(snapshot)));
    assert_eq!(
        model(&backend).as_deref(),
        Some("b"),
        "an early set it covers is dropped"
    );

    assert!(
        !backend.fold_options("s", Some(19), options_at("a")),
        "a delayed set the snapshot covers is dropped"
    );
    assert_eq!(model(&backend).as_deref(), Some("b"));
    assert!(backend.fold_options("s", Some(21), options_at("a")));
    assert!(!backend.fold_options("s", Some(21), options_at("b")));
    assert_eq!(model(&backend).as_deref(), Some("a"));
    assert!(
        backend.fold_options("s", None, options_at("b")),
        "a set with no seq is newer than every recorded one"
    );
}

#[test]
fn a_sets_answer_is_taken_in_the_order_the_link_carries_it() {
    let shared: Shared = Arc::new(Mutex::new(vec![opened_backend()]));
    let asked = RequestId::Number(4);
    let (sent, mut answered) = oneshot::channel();
    with_backend(&shared, 0, |held| {
        held.waiting.insert(asked.clone(), sent);
        held.option_sets.insert(asked.clone(), "s".to_string());
    });

    assert!(answer(
        &shared,
        0,
        &asked,
        ResponsePayload::Result(model_at("a"))
    ));
    assert!(answered.try_recv().is_ok(), "the request has its answer");
    let pushed_after = options_at("b");
    assert_eq!(
        with_backend(&shared, 0, |held| {
            held.fold_options("s", Some(1), pushed_after);
            model(held)
        })
        .flatten()
        .as_deref(),
        Some("b"),
        "a set pushed after the answer stands"
    );
    assert!(
        !answer(
            &shared,
            0,
            &RequestId::Number(5),
            ResponsePayload::Result(model_at("a"))
        ),
        "an answer to no set changes no option"
    );
}
