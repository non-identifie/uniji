//! The shapes of what a session changed and what it references.

use super::*;

pub(super) fn diff_specimens(snap: &mut Snapshot) {
    snap.shape(
        "SessionDiffRequest",
        &SessionDiffRequest {
            comparison: Some(DiffComparison::Base),
            path: Some("src/lib.rs".to_string()),
            check: Some("r1".to_string()),
            ..SessionDiffRequest::new(sid())
        },
    );
    let answer = diff_result();
    for file in answer.files.iter().flatten() {
        snap.shape(&format!("ChangedFile({})", file.path), file);
    }
    snap.shape("SessionDiffResponse", &answer);
    snap.shape("ExplainRequest", &ExplainRequest::new(sid(), "t1"));
    for (name, value) in [
        ("Base", DiffComparison::Base),
        ("LastTurn", DiffComparison::LastTurn),
    ] {
        snap.literal(&format!("DiffComparison::{name}"), &value);
    }
    for (name, value) in [
        ("Base", ComparedKind::Base),
        ("Uncommitted", ComparedKind::Uncommitted),
        ("LastTurn", ComparedKind::LastTurn),
    ] {
        snap.literal(&format!("ComparedKind::{name}"), &value);
    }
    for (name, value) in [
        ("Added", ChangedFileStatus::Added),
        ("Modified", ChangedFileStatus::Modified),
        ("Deleted", ChangedFileStatus::Deleted),
        ("Renamed", ChangedFileStatus::Renamed),
    ] {
        snap.literal(&format!("ChangedFileStatus::{name}"), &value);
    }
    for (name, value) in [
        ("OnRequest", HeldBack::OnRequest),
        ("Unavailable", HeldBack::Unavailable),
    ] {
        snap.literal(&format!("HeldBack::{name}"), &value);
    }
}

pub(super) fn diff_result() -> SessionDiffResponse {
    serde_json::from_value(json!({
        "offers": ["base", "last_turn"],
        "compared": {
            "kind": "base",
            "name": "main",
            "commit": "0a1b2c3d4e5f60718293a4b5c6d7e8f901234567",
        },
        "root": "/work/app",
        "revision": "r2",
        "outdated": true,
        "files": [
            {"path": "Cargo.lock", "status": "modified", "additions": 4000, "deletions": 12,
             "generated": true, "heldBack": "on_request"},
            {"path": "big.sql", "status": "added", "additions": 900_000, "deletions": 0,
             "heldBack": "unavailable"},
            {"path": "logo.png", "status": "deleted", "binary": true, "size": 2048},
            {"path": "src/lib.rs", "previousPath": "src/main.rs", "status": "renamed",
             "additions": 1, "deletions": 1, "patch": "@@ -1 +1 @@\n-a\n+b\n"},
        ],
        "truncated": true,
    }))
    .expect("the specimen decodes")
}

pub(super) fn references_specimens(snap: &mut Snapshot) {
    snap.shape(
        "SessionReferencesRequest",
        &SessionReferencesRequest {
            check: Some("r1".to_string()),
            ..SessionReferencesRequest::new(sid())
        },
    );
    let answer = references_result();
    for reference in answer.references.iter().flatten() {
        snap.shape(&format!("Reference({:?})", reference.kind), reference);
    }
    snap.shape("SessionReferencesResponse", &answer);
    for (name, value) in [
        ("AttachedFile", ReferenceKind::AttachedFile),
        ("ExternalLink", ReferenceKind::ExternalLink),
        ("Session", ReferenceKind::Session),
        ("File", ReferenceKind::File),
    ] {
        snap.literal(&format!("ReferenceKind::{name}"), &value);
    }
}

pub(super) fn references_result() -> SessionReferencesResponse {
    serde_json::from_value(json!({
        "revision": "r2",
        "outdated": true,
        "references": [
            {"kind": "external_link", "label": "acme/app#7", "glyph": "github",
             "uri": "https://github.com/acme/app/pull/7", "entryId": 4,
             "at": 1_765_000_004_000_u64},
            {"kind": "attached_file", "label": "chart.png",
             "uri": "uniji://media/0a1b2c", "path": "/work/app/out/chart.png",
             "mimeType": "image/png", "size": 2048, "entryId": 3,
             "at": 1_765_000_003_000_u64},
            {"kind": "file", "label": "lib.rs", "uri": "uniji://file/work/app/src/lib.rs",
             "path": "/work/app/src/lib.rs", "line": 12, "entryId": 2,
             "at": 1_765_000_002_000_u64},
            {"kind": "session", "label": "Release notes", "sessionId": "s2", "entryId": 1,
             "at": 1_765_000_001_000_u64},
            {"kind": "poll", "label": "Lunch", "_meta": {"vendor": {"id": "p1"}}},
        ],
        "truncated": true,
    }))
    .expect("the specimen decodes")
}
