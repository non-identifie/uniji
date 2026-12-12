//! What the integration cases share: rows a frame can draw without a daemon,
//! and waiting on a client until its shell reads what a case expects.

use std::time::Duration;

use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::Cell;
use ratatui::layout::Size;
use serde_json::{Value, json};

use uniji_client::merge::{ListState, MergedSession, SessionKey};
use uniji_config::DeclaredAdapter;
use uniji_protocol::initialize::AdvertisedAgent;
use uniji_tui::sessions::Reading;
use uniji_tui::{Capabilities, Client, LOCAL, Shell};

/// What a client asks for when the daemon was started on `specs`.
pub(crate) fn declared(specs: &[AdvertisedAgent]) -> Vec<DeclaredAdapter> {
    specs
        .iter()
        .map(|spec| DeclaredAdapter::new(spec.name.clone(), spec.command.clone()))
        .collect()
}

pub(crate) const NOW: u64 = 1_800_000_000_000;
pub(crate) const MINUTE: u64 = 60_000;

/// `ms` as the row's `updatedAt` spells it.
pub(crate) fn rfc3339(ms: u64) -> String {
    let at = jiff::Timestamp::from_millisecond(i64::try_from(ms).expect("fits")).expect("in range");
    format!("{at:.3}")
}

/// A row of the local daemon titled `title`, idle and created long ago unless
/// `meta` says otherwise; an `updatedAt` in `meta`, in milliseconds, goes to the row.
pub(crate) fn session(title: &str, meta: &Value) -> MergedSession {
    let mut held = json!({
        "agent": "claude",
        "createdAt": NOW - 90 * 24 * 60 * MINUTE,
        "state": "idle",
        "capabilities": {},
        "promptCapabilities": {},
        "lastError": null,
        "checkout": {"isGit": true, "repo": "uniji"},
    });
    let mut updated_at = None;
    for (key, value) in meta.as_object().expect("an object") {
        if key == "updatedAt" {
            updated_at = value.as_u64().map(rfc3339);
        } else {
            held[key] = value.clone();
        }
    }
    let id = title.to_lowercase().replace(' ', "-");
    let info = serde_json::from_value(json!({
        "sessionId": id,
        "title": title,
        "cwd": "/work/uniji",
        "updatedAt": updated_at,
        "_meta": {"sh.uniji/session": held},
    }))
    .expect("a row decodes");
    MergedSession {
        key: SessionKey {
            backend: LOCAL.into(),
            id,
        },
        info,
        last_known: false,
    }
}

pub(crate) fn loaded(rows: Vec<MergedSession>) -> Reading {
    Reading {
        list: ListState::Loaded(rows),
        now: NOW,
        ..Reading::default()
    }
}

/// The rows `shell` draws in a window of `size`, with no colour.
pub(crate) fn frame(shell: &Shell, size: Size) -> Vec<String> {
    let backend = TestBackend::new(size.width, size.height);
    let mut terminal = Terminal::new(backend).expect("a terminal");
    terminal
        .draw(|frame| shell.draw(frame, Capabilities::FLOOR))
        .expect("draws");
    let buffer = terminal.backend().buffer();
    buffer
        .content()
        .chunks(usize::from(buffer.area.width))
        .map(|cells| cells.iter().map(Cell::symbol).collect())
        .collect()
}

pub(crate) async fn settle(client: &mut Client, reached: impl Fn(&Shell) -> bool) {
    let settled = tokio::time::timeout(Duration::from_secs(10), async {
        while !reached(client.shell()) {
            client.changed().await;
        }
    })
    .await;
    assert!(
        settled.is_ok(),
        "the shell did not settle; it reads {:?}",
        client.shell().reading()
    );
}
