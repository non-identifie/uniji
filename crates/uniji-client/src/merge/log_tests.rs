//! What the merge logs of what it cannot decode.

use super::tests::*;
use super::*;
use crate::captured::Captured;

#[test]
fn a_config_option_that_does_not_decode_is_logged_by_its_ids_and_left_out() {
    let captured = Captured::start();
    let mut backend = opened_backend();
    let changed = backend.fold_listed(serde_json::json!({"sessionId": "s", "update": {
        "sessionUpdate": "config_option_update",
        "configOptions": [
            {"configId": "model", "name": 424_242},
            {"configId": "fast", "name": "Fast", "type": "boolean", "currentValue": true},
        ],
    }}));

    assert!(changed);
    let options = &backend.open.as_ref().expect("an open session").options;
    let kept: Vec<_> = options.iter().map(|o| o.config_id.to_string()).collect();
    assert_eq!(kept, ["fast"]);

    let log = captured.log();
    assert!(log.contains("left out a config option"), "{log}");
    assert!(
        log.contains("backend=local session=\"s\" option=\"model\" kind=Data"),
        "{log}"
    );
    assert!(!log.contains("424242"), "{log}");
}

#[tokio::test]
async fn a_transcript_update_that_does_not_decode_is_logged_by_its_ids() {
    let captured = Captured::start();
    let shared: Shared = Arc::new(Mutex::new(vec![opened_backend()]));
    let writer: Writer = Arc::default();
    let notify = Arc::new(watch::channel(0).0);
    let reader = OpenReader {
        shared: &shared,
        writer: &writer,
        notify: &notify,
        at: 0,
    };
    let asked = Asked {
        sessions: RequestId::Number(1),
        accounts: None,
    };
    let line = serde_json::json!({"jsonrpc": "2.0", "method": "session/update", "params": {
        "sessionId": "s",
        "update": {},
        "_meta": {"sh.uniji/entry": "a secret prompt"},
    }});
    let envelope = serde_json::from_value(line).expect("an envelope");

    assert!(reader.take(envelope, &asked).await.is_none());

    let log = captured.log();
    assert!(log.contains("left out a transcript update"), "{log}");
    assert!(
        log.contains("backend=local session=\"s\" kind=Data"),
        "{log}"
    );
    assert!(!log.contains("secret"), "{log}");
}
