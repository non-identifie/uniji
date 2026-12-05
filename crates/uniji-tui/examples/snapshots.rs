//! Draws every session of a backend as text, for review: each session's
//! transcript at every level, in windows of 80, 120 and 160 columns.
//!
//! ```sh
//! cargo run -p uniji-tui --example snapshots -- ws://127.0.0.1:8430 target/tui-snapshots [case…]
//! ```
//!
//! The backend is reached over a WebSocket link with no token, as a fixture
//! server asks for none. A `case` keeps the sessions whose id starts with it.
//! Each file is `<session id>.<columns>.txt`.

use std::fmt::Write as _;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::Cell;
use ratatui::layout::Size;

use uniji_client::merge::{Opened, SessionKey};
use uniji_client::{WebSocketLink, handshake};
use uniji_protocol::initialize::Implementation;
use uniji_tui::keymap::Action;
use uniji_tui::transcript::Level;
use uniji_tui::{Capabilities, Client, FLOOR, Shell};

const WIDTHS: [u16; 3] = [80, 120, 160];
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
    for session in &sessions {
        open(&mut client, session).await?;
        for width in WIDTHS {
            let file = out.join(format!("{}.{width}.txt", session.id));
            std::fs::write(&file, drawn(client.shell_mut(), width))
                .with_context(|| format!("writing {}", file.display()))?;
        }
        println!("{}", session.id);
    }
    Ok(())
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

/// The window at each level, tall enough to hold the whole transcript.
fn drawn(shell: &mut Shell, width: u16) -> String {
    let mut text = String::new();
    for level in Level::ALL {
        while shell.level() != level {
            shell.run(Action::Level);
        }
        let floor = Size {
            width,
            height: FLOOR.height,
        };
        let pane = shell.transcript_window(floor).unwrap_or(floor);
        let around = FLOOR.height - pane.height;
        let lines = u16::try_from(shell.transcript_text(pane.width).len()).unwrap_or(u16::MAX);
        let window = Size {
            width,
            height: lines.saturating_add(around).max(FLOOR.height),
        };
        shell.resize(window);

        let mut terminal = match Terminal::new(TestBackend::new(window.width, window.height)) {
            Ok(terminal) => terminal,
            Err(never) => match never {},
        };
        let frame = terminal.draw(|frame| shell.draw(frame, Capabilities::FLOOR));
        if let Err(never) = frame {
            match never {}
        }
        let buffer = terminal.backend().buffer();
        let _ = writeln!(text, "== {} · {width} columns ==", level.name());
        for row in buffer.content().chunks(usize::from(width)) {
            let row: String = row.iter().map(Cell::symbol).collect();
            text.push_str(row.trim_end());
            text.push('\n');
        }
        text.push('\n');
    }
    text
}
