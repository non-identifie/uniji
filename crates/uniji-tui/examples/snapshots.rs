//! Draws every session of a backend as text, for review: each session's
//! transcript at every level, in windows of 40, 80, 120 and 160 columns, and
//! the views a person opens over a session, at the floor and at 80 by 24: the
//! first session with background work, else the last. Last, the list with sample
//! items on four idle rows, since a fixture server publishes none.
//!
//! ```sh
//! cargo run -p uniji-tui --example snapshots -- ws://127.0.0.1:8430 target/tui-snapshots [case…]
//! ```
//!
//! The backend is reached over a WebSocket link with no token, as a fixture
//! server asks for none. A `case` keeps the sessions whose id starts with it.
//! Each file is `<session id>.<columns>.txt`, and the views'
//! `views.<session id>.<columns>x<rows>.txt`, and the items list's
//! `items.<columns>x<rows>.txt`.

use std::fmt::Write as _;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::Cell;
use ratatui::layout::Size;
use serde_json::{Value, json};

use uniji_client::merge::{ListState, Opened, SessionKey};
use uniji_client::{WebSocketLink, handshake};
use uniji_protocol::initialize::Implementation;
use uniji_tui::keymap::Action;
use uniji_tui::rows::Level;
use uniji_tui::sessions::{self, Reading, Section};
use uniji_tui::{Capabilities, Client, FLOOR, Shell};

const WIDTHS: [u16; 4] = [40, 80, 120, 160];
const VIEW_WINDOWS: [Size; 2] = [
    FLOOR,
    Size {
        width: 80,
        height: 24,
    },
];
/// Each view and the action that opens and closes it. Usage is left out: the
/// catalog carries no accounts, so it would draw nothing.
const VIEWS: [(&str, Option<Action>); 5] = [
    ("transcript", None),
    ("list", Some(Action::Sessions)),
    ("palette", Some(Action::Palette)),
    ("background work", Some(Action::Background)),
    ("new session", Some(Action::NewSession)),
];
const BACKEND: &str = "fixtures";
const PATIENCE: Duration = Duration::from_secs(30);

#[tokio::main]
async fn main() -> Result<()> {
    let mut arguments = std::env::args().skip(1);
    let (Some(address), Some(out)) = (arguments.next(), arguments.next()) else {
        bail!("usage: snapshots <ws://address> <directory> [case…]");
    };
    let cases: Vec<String> = arguments.collect();
    let out = Path::new(&out);
    std::fs::create_dir_all(out).with_context(|| format!("creating {}", out.display()))?;

    let link = WebSocketLink::connect(&address, None).await?;
    let announced = Implementation::new("uniji-tui-snapshots", env!("CARGO_PKG_VERSION"));
    let connection = handshake(link, &announced).await?;
    let mut client = Client::over(vec![(BACKEND.into(), connection)]);
    settle(&mut client, "the session list", |shell| {
        !shell.reading().rows().is_empty()
    })
    .await?;

    let sessions: Vec<SessionKey> = client
        .shell()
        .reading()
        .rows()
        .iter()
        .map(|row| row.key.clone())
        .filter(|session| cases.is_empty() || cases.iter().any(|case| session.id.starts_with(case)))
        .collect();
    if sessions.is_empty() {
        bail!("no session of {address} matches {cases:?}");
    }
    if let Some(unsafe_id) = sessions.iter().find(|session| !names_a_file(&session.id)) {
        bail!("session id {:?} is not a plain file name", unsafe_id.id);
    }
    for session in &sessions {
        open(&mut client, session).await?;
        for width in WIDTHS {
            let file = out.join(format!("{}.{width}.txt", session.id));
            std::fs::write(&file, drawn(client.shell_mut(), width))
                .with_context(|| format!("writing {}", file.display()))?;
        }
        println!("{}", session.id);
    }
    if let Some(under) = views_session(&mut client, &sessions).await? {
        for window in VIEW_WINDOWS {
            let file = out.join(format!(
                "views.{}.{}x{}.txt",
                under.id, window.width, window.height
            ));
            std::fs::write(&file, views(client.shell_mut(), window))
                .with_context(|| format!("writing {}", file.display()))?;
        }
    }
    let shell = client.shell_mut();
    shell.read(with_items(shell.reading()));
    if shell.front() != uniji_tui::Pane::List {
        shell.run(Action::Sessions);
    }
    for window in VIEW_WINDOWS {
        let file = out.join(format!("items.{}x{}.txt", window.width, window.height));
        shell.resize(window);
        std::fs::write(&file, frame(shell, window))
            .with_context(|| format!("writing {}", file.display()))?;
    }
    Ok(())
}

/// A session id names the files written in the output directory.
fn names_a_file(id: &str) -> bool {
    let mut parts = Path::new(id).components();
    matches!(
        (parts.next(), parts.next()),
        (Some(std::path::Component::Normal(only)), None) if only == id
    )
}

async fn settle(
    client: &mut Client,
    awaited: &str,
    reached: impl Fn(&Shell) -> bool,
) -> Result<()> {
    let settled = tokio::time::timeout(PATIENCE, async {
        while !reached(client.shell()) {
            client.changed().await;
        }
    })
    .await;
    if settled.is_err() {
        bail!("{awaited} did not arrive within {}s", PATIENCE.as_secs());
    }
    Ok(())
}

/// Opens `session` as a person does: the list's selection is moved to its row,
/// and Enter is pressed.
async fn open(client: &mut Client, session: &SessionKey) -> Result<()> {
    let press = |shell: &mut Shell, code| shell.press(KeyEvent::new(code, KeyModifiers::NONE));
    let shell = client.shell_mut();
    if shell.front() != uniji_tui::Pane::List {
        shell.run(Action::Sessions);
    }
    let rows = shell.reading().rows().len();
    for _ in 0..rows {
        press(shell, KeyCode::Up);
    }
    for _ in 0..rows {
        if shell.selected().map(|row| &row.key) == Some(session) {
            break;
        }
        press(shell, KeyCode::Down);
    }
    if shell.selected().map(|row| &row.key) != Some(session) {
        bail!("{} is not a row of the list", session.id);
    }
    press(shell, KeyCode::Enter);
    settle(
        client,
        &format!("the transcript of {}", session.id),
        |shell| {
            matches!(
                shell.transcript(),
                Some(Opened::Loaded(_) | Opened::Failed(_))
            )
        },
    )
    .await
}

/// The first session the background work view opens over, so every view
/// draws; else the last session drawn. The session is left open.
async fn views_session<'a>(
    client: &mut Client,
    sessions: &'a [SessionKey],
) -> Result<Option<&'a SessionKey>> {
    for session in sessions {
        open(client, session).await?;
        let shell = client.shell_mut();
        shell.resize(FLOOR);
        let before = frame(shell, FLOOR);
        shell.run(Action::Background);
        let opened = frame(shell, FLOOR) != before;
        shell.run(Action::Background);
        if opened {
            return Ok(Some(session));
        }
    }
    Ok(sessions.last())
}

/// The window at each level, tall enough to hold the whole transcript.
fn drawn(shell: &mut Shell, width: u16) -> String {
    let mut text = String::new();
    for level in Level::ALL {
        while shell.level() != level {
            shell.run(Action::Level);
        }
        let window = whole(shell, width);
        shell.resize(window);
        let _ = writeln!(text, "== {} · {width} columns ==", level.name());
        text.push_str(&frame(shell, window));
        text.push('\n');
    }
    text
}

/// The window `width` cells wide that holds the whole transcript. The rows
/// around the transcript can grow with the window, a docked card's among them,
/// so the height is read again at each height tried.
fn whole(shell: &Shell, width: u16) -> Size {
    let mut window = Size {
        width,
        height: FLOOR.height,
    };
    loop {
        let pane = shell.transcript_window(window).unwrap_or(window);
        let lines = u16::try_from(shell.transcript_text(pane.width).len()).unwrap_or(u16::MAX);
        let needed = lines.saturating_add(window.height - pane.height);
        if needed <= window.height {
            return window;
        }
        window.height = needed;
    }
}

/// The open session's window, then each view opened over it and closed again.
fn views(shell: &mut Shell, window: Size) -> String {
    let mut text = String::new();
    shell.resize(window);
    let session = frame(shell, window);
    for (name, action) in VIEWS {
        if let Some(action) = action {
            shell.run(action);
        }
        let _ = writeln!(text, "== {name} · {} by {} ==", window.width, window.height);
        let drawn = frame(shell, window);
        if action.is_some() && drawn == session {
            text.push_str("(it does not open over this session)\n");
        } else {
            text.push_str(&drawn);
        }
        text.push('\n');
        match action {
            Some(Action::NewSession) => {
                shell.press(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
            }
            Some(action) => shell.run(action),
            None => {}
        }
    }
    text
}

/// `reading` cut to its first four idle rows, holding in turn: one item, two
/// open ones, one out of date and one marked in a word no client knows.
fn with_items(reading: &Reading) -> Reading {
    let item = |mark: &str, word: &str, urgency: &str, read_at: u64| {
        json!({
            "kind": "change_request",
            "name": "Proposal",
            "state": {"word": word, "mark": mark, "urgency": urgency, "changed_at": read_at},
            "read_at": read_at,
            "holds_for": 600_000,
        })
    };
    let now = reading.now;
    let samples: [Vec<Value>; 4] = [
        vec![item("running", "building", "active", now)],
        vec![
            item("failed", "failing", "blocked", now),
            item("ready", "ready", "ready", now),
        ],
        vec![item("failed", "failing", "blocked", 0)],
        vec![item("siren", "paging", "paging", now)],
    ];
    let idle = sessions::file(reading.rows(), "", false)
        .into_iter()
        .filter(|filed| filed.section == Section::Idle)
        .flat_map(|filed| filed.rows);
    let rows = idle
        .zip(samples)
        .map(|(row, items)| {
            let mut row = row.clone();
            row.info
                .set_extension("sh.uniji/items", &json!({ "items": items }));
            row
        })
        .collect();
    Reading {
        list: ListState::Loaded(rows),
        ..reading.clone()
    }
}

fn frame(shell: &Shell, window: Size) -> String {
    let mut terminal = match Terminal::new(TestBackend::new(window.width, window.height)) {
        Ok(terminal) => terminal,
        Err(never) => match never {},
    };
    if let Err(never) = terminal.draw(|frame| shell.draw(frame, Capabilities::FLOOR)) {
        match never {}
    }
    let mut text = String::new();
    for row in terminal
        .backend()
        .buffer()
        .content()
        .chunks(usize::from(window.width))
    {
        let row: String = row.iter().map(Cell::symbol).collect();
        text.push_str(row.trim_end());
        text.push('\n');
    }
    text
}
