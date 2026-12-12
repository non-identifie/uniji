//! `restore_report <sessions-dir>`: restores the directory as a daemon start does, with no
//! daemon and no adapter, and prints as JSON what each session restored to, by session id,
//! and what the restore logged, by file name.
//! The directory is a copy: a restore seals a turn a restart cut off.

mod logged;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::PathBuf;

use anyhow::{Context, Result};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::testing::{failing_runner, harness_at};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::OpenSessionRequest;

#[tokio::main]
async fn main() -> Result<()> {
    let dir: PathBuf = std::env::args_os()
        .nth(1)
        .context("usage: restore_report <sessions-dir>")?
        .into();
    let tally = logged::Tally::default();
    tracing::subscriber::set_global_default(tally.clone())?;

    let mut restored = uniji_daemon::restore::restore(&dir).await;
    let adapters: BTreeSet<String> = restored
        .sessions
        .values()
        .map(|entry| entry.adapter.clone())
        .collect();
    let (state, _events) = harness_at(
        dir.clone(),
        adapters
            .into_iter()
            .map(|adapter| (adapter, failing_runner()))
            .collect(),
    );
    let mut ids: Vec<String> = restored.sessions.keys().cloned().collect();
    ids.extend(restored.seed_subagents(&state));
    let sequences = restored.sequences;
    state.sessions.lock().await.extend(restored.sessions);

    let mut sessions: BTreeMap<String, Value> = BTreeMap::new();
    for id in ids {
        let opened = handle_request(
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id: id.clone(),
                limit: None,
            }),
            &state,
        )
        .await;
        let digest = opened.ok().map(|opened| {
            let transcript = serde_json::to_vec(&opened["transcript"]).unwrap_or_default();
            Sha256::digest(transcript)
                .iter()
                .fold(String::new(), |mut hex, byte| {
                    let _ = write!(hex, "{byte:02x}");
                    hex
                })
        });
        let records = sequences.get(&id).copied().unwrap_or(0);
        sessions.insert(id, json!({ "records": records, "digest": digest }));
    }
    println!(
        "{}",
        json!({ "digests": true, "sessions": sessions, "logged": logged::by_file(&tally) })
    );
    Ok(())
}
