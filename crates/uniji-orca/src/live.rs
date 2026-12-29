//! A send against a real Orca host, which the fake cannot prove: that the host recomputes the
//! same payload fingerprint. `UNIJI_ORCA_PAIRING` is an `orca pair --json` link, and
//! `UNIJI_ORCA_WORKSPACE` a workspace path the host lists; the session it makes is deleted after.
//!
//! `cargo test -p uniji-orca --lib live -- --ignored --nocapture`

use std::time::Duration;

use serde_json::json;
use uniji_protocol::prompt::{CancelSessionNotification, ContentBlock, PromptRequest};
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse, OpenSessionRequest};
use uniji_server::snapshot::SnapshotHold;

use crate::{Hub, Pairing};

#[tokio::test]
#[ignore = "needs a paired Orca host"]
async fn a_send_to_a_real_host_is_accepted() {
    let pairing = Pairing::parse(&std::env::var("UNIJI_ORCA_PAIRING").expect("a pairing link"))
        .expect("a pairing");
    let workspace = std::env::var("UNIJI_ORCA_WORKSPACE").expect("a workspace");
    let hub = Hub::connect(&pairing).await.expect("connects");

    let created = hub
        .new_session(
            NewSessionRequest {
                cwd: Some(workspace.into()),
                ..NewSessionRequest::default()
            }
            .with_adapter(Some("claude".to_string())),
        )
        .await
        .expect("agentSession.create accepted");
    let created: NewSessionResponse = serde_json::from_value(created).expect("a new session");
    let id = created.session_id.to_string();
    println!("created {id}");

    let outcome = async {
        hub.open_session(
            OpenSessionRequest {
                session_id: id.clone(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await?;
        let sent = hub
            .prompt(
                PromptRequest::new(
                    id.clone(),
                    vec![ContentBlock::from("Reply with the word OK.")],
                ),
                None,
                uniji_server::backend::Withdrawal::never(),
            )
            .await?;
        println!("send accepted: {sent}");
        let mut cancelled = Err(uniji_protocol::envelope::RpcError::no_turn_running(&id));
        for _ in 0..100 {
            cancelled = hub.cancel(CancelSessionNotification::new(id.clone())).await;
            if cancelled.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        println!("cancel: {cancelled:?}");
        let opened = hub
            .open_session(
                OpenSessionRequest {
                    session_id: id.clone(),
                    limit: None,
                },
                &SnapshotHold::none(),
            )
            .await?;
        println!("transcript: {}", opened["transcript"]);
        cancelled?;
        Ok::<_, uniji_protocol::envelope::RpcError>(())
    }
    .await;

    let deleted = hub
        .link
        .request("agentSession.delete", &json!({"sessionId": id}))
        .await;
    println!("delete: {deleted:?}");
    outcome.expect("send and cancel accepted, with no fingerprintMismatch");
}
