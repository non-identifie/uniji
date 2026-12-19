//! `restore_report <sessions-dir> [--transcripts <id>...]`: restores the directory as a daemon
//! start does, with no daemon and no adapter, and prints as JSON what each session restored to,
//! by session id, and what the restore logged, by file name. With `--transcripts`, it prints
//! instead the transcripts of the sessions named by the first 12 hex digits of their id's SHA-256.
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
    let mut args = std::env::args().skip(1);
    let dir: PathBuf = args
        .next()
        .context("usage: restore_report <sessions-dir> [--transcripts <id>...]")?
        .into();
    let wanted: Option<BTreeSet<String>> = match args.next().as_deref() {
        None => None,
        Some("--transcripts") => Some(args.collect()),
        Some(other) => anyhow::bail!("unexpected argument {other}"),
    };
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
    let mut transcripts: BTreeMap<String, Value> = BTreeMap::new();
    for id in ids {
        let hashed = hex(&Sha256::digest(&id))[..12].to_owned();
        if wanted
            .as_ref()
            .is_some_and(|wanted| !wanted.contains(&hashed))
        {
            continue;
        }
        let opened = handle_request(
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id: id.clone(),
                limit: None,
            }),
            &state,
        )
        .await;
        if wanted.is_some() {
            if let Ok(mut opened) = opened {
                transcripts.insert(hashed, opened["transcript"].take());
            }
            continue;
        }
        let digest = opened.ok().map(|opened| {
            let transcript = serde_json::to_vec(&opened["transcript"]).unwrap_or_default();
            hex(&Sha256::digest(transcript))
        });
        let records = sequences.get(&id).copied().unwrap_or(0);
        sessions.insert(id, json!({ "records": records, "digest": digest }));
    }
    if wanted.is_some() {
        println!("{}", json!({ "transcripts": transcripts }));
    } else {
        println!(
            "{}",
            json!({ "digests": true, "sessions": sessions, "logged": logged::by_file(&tally) })
        );
    }
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    })
}
