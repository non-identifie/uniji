//! The parent a start on a relayed server names.

use super::*;

/// The `sessionNew` that `beta` is sent for a start on its agent under `parent`.
async fn started_under(hub: &mut Hubbed, parent: &str) -> Value {
    let mut params = new_session("beta/claude");
    params["_meta"]["sh.uniji/sessionNew"]["parent"] = json!(parent);
    let (made, _) = call(hub, 1, method::NEW_SESSION, params).await;
    assert_eq!(made["result"]["sessionId"], "beta-new", "{made}");
    sent(hub, "beta", method::NEW_SESSION)[0]["params"]["_meta"]["sh.uniji/sessionNew"].clone()
}

#[tokio::test]
async fn a_start_on_a_relayed_server_leaves_out_a_parent_another_server_runs() {
    for parent in ["own", "gamma-1", "nowhere"] {
        let mut hub = Hubbed::serving(&["own"], &[("beta", &["beta-1"]), ("gamma", &["gamma-1"])])
            .greeted()
            .await;
        listed(&mut hub).await;

        let asked = started_under(&mut hub, parent).await;

        assert_eq!(asked, json!({"agent": "claude"}), "under {parent}");
    }
}

#[tokio::test]
async fn a_start_on_a_relayed_server_keeps_a_parent_it_runs() {
    for lists_first in [true, false] {
        let mut hub = Hubbed::serving(&["own"], &[("beta", &["beta-1"])])
            .greeted()
            .await;
        if lists_first {
            listed(&mut hub).await;
        }

        let asked = started_under(&mut hub, "beta-1").await;

        assert_eq!(
            asked,
            json!({"agent": "claude", "parent": "beta-1"}),
            "listed first: {lists_first}"
        );
    }
}
