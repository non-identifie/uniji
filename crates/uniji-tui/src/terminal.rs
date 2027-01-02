//! The terminal, taken for the client and given back however the client ends.

use std::io::{self, IsTerminal as _, Write};
use std::os::fd::AsFd;
use std::sync::Once;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use crossterm::cursor::Show;
use crossterm::event::{
    DisableBracketedPaste, DisableFocusChange, DisableMouseCapture, EnableBracketedPaste,
    EnableFocusChange, EnableMouseCapture, KeyEvent, KeyboardEnhancementFlags,
    PopKeyboardEnhancementFlags, PushKeyboardEnhancementFlags,
};
use crossterm::terminal::{
    BeginSynchronizedUpdate, Clear, ClearType, EndSynchronizedUpdate, EnterAlternateScreen,
    LeaveAlternateScreen, SetTitle, disable_raw_mode, enable_raw_mode,
};
use crossterm::{execute, queue};
use ratatui::backend::CrosstermBackend;
use rustix::event::{PollFd, PollFlags, Timespec, poll};

use uniji_config::Glyphs;

use crate::capabilities::{self, Capabilities};
use crate::shell::Shell;
use crate::told::{Focus, Ring};

/// How long a terminal has to answer the probes. Every terminal answers the
/// last one, so only a terminal that answers nothing waits this out.
const PROBE_WAIT: Duration = Duration::from_secs(1);

static ENTERED: AtomicBool = AtomicBool::new(false);
static KEYBOARD_FLAGS_PUSHED: AtomicBool = AtomicBool::new(false);

/// The alternate screen in raw mode. Dropping it gives the terminal back.
pub(crate) struct Terminal {
    screen: ratatui::Terminal<CrosstermBackend<io::Stdout>>,
    capabilities: Capabilities,
    typed_ahead: Vec<KeyEvent>,
    focus: Focus,
    mouse: bool,
    /// What the window was last titled since the client took it.
    title: Option<String>,
}

/// Saves the window's title on the terminal's stack, and puts it back: a
/// terminal without the stack ignores both.
const PUSH_TITLE: &[u8] = b"\x1b[22;0t";
const POP_TITLE: &[u8] = b"\x1b[23;0t";

/// Refuses to start where there is no terminal to take.
pub(crate) fn require() -> anyhow::Result<()> {
    if io::stdin().is_terminal() && io::stdout().is_terminal() {
        return Ok(());
    }
    anyhow::bail!(
        "the terminal client needs a terminal: standard input and output must both be one. \
         `uniji run` sends a prompt without one"
    )
}

impl Terminal {
    /// Mouse capture stays off until asked for, so the terminal selects what
    /// is on screen.
    pub(crate) fn enter(glyphs: Glyphs) -> io::Result<Self> {
        enable_raw_mode()?;
        ENTERED.store(true, Ordering::SeqCst);
        restore_on_panic();
        Self::take_screen(glyphs).inspect_err(|_| restore())
    }

    fn take_screen(glyphs: Glyphs) -> io::Result<Self> {
        let mut out = io::stdout();
        execute!(out, EnterAlternateScreen)?;
        let (capabilities, typed_ahead, focus) = probe(&mut out, &io::stdin())?;
        // A terminal that prints the hyperlink probe leaves its text behind.
        execute!(out, Clear(ClearType::All))?;
        let capabilities = capabilities.picking(glyphs);
        set_modes(&mut out, capabilities, false)?;
        Ok(Self {
            screen: ratatui::Terminal::new(CrosstermBackend::new(out))?,
            capabilities,
            typed_ahead,
            focus,
            mouse: false,
            title: None,
        })
    }

    /// The keys typed while the probes waited, once: the event stream never
    /// sees them, since the wait read them off the terminal.
    pub(crate) fn typed_ahead(&mut self) -> Vec<KeyEvent> {
        std::mem::take(&mut self.typed_ahead)
    }

    /// Whether the terminal had focus when the probes were answered: unreported
    /// where it sent no focus report with its answers.
    pub(crate) fn focus(&self) -> Focus {
        self.focus
    }

    pub(crate) fn hyperlinks(&self) -> bool {
        self.capabilities.hyperlinks
    }

    /// Rings the bell, and raises the ring's notification over OSC 9.
    pub(crate) fn ring(&mut self, ring: &Ring) -> io::Result<()> {
        let out = self.screen.backend_mut();
        out.write_all(rung(ring).as_bytes())?;
        out.flush()
    }

    /// Titles the window `title`, unless it already is.
    pub(crate) fn title(&mut self, title: &str) -> io::Result<()> {
        if self.title.as_deref() == Some(title) {
            return Ok(());
        }
        execute!(self.screen.backend_mut(), SetTitle(title))?;
        self.title = Some(title.to_string());
        Ok(())
    }

    /// Writes `text` to the clipboard over OSC 52. `false` where the probes
    /// showed the terminal does not take it, and nothing is written.
    pub(crate) fn copy(&mut self, text: &str) -> io::Result<bool> {
        if !self.capabilities.clipboard {
            return Ok(false);
        }
        let out = self.screen.backend_mut();
        out.write_all(osc52(text).as_bytes())?;
        out.flush()?;
        Ok(true)
    }

    /// Lets the mouse reach the client, or gives it back to the terminal.
    pub(crate) fn capture_mouse(&mut self, capture: bool) -> io::Result<()> {
        if capture == self.mouse {
            return Ok(());
        }
        if capture {
            execute!(self.screen.backend_mut(), EnableMouseCapture)?;
        } else {
            execute!(self.screen.backend_mut(), DisableMouseCapture)?;
        }
        self.mouse = capture;
        Ok(())
    }

    pub(crate) fn size(&self) -> io::Result<ratatui::layout::Size> {
        self.screen.size()
    }

    pub(crate) fn draw(&mut self, shell: &Shell) -> io::Result<()> {
        let capabilities = self.capabilities;
        if capabilities.synchronized_output {
            queue!(self.screen.backend_mut(), BeginSynchronizedUpdate)?;
        }
        self.screen.draw(|frame| shell.draw(frame, capabilities))?;
        if capabilities.synchronized_output {
            execute!(self.screen.backend_mut(), EndSynchronizedUpdate)?;
        }
        Ok(())
    }
}

impl Terminal {
    /// Gives the terminal to `run` as the client leaves it on exit, then takes
    /// it back. The screen starts over, so the next frame is drawn whole
    /// without asking the terminal where its cursor is.
    pub(crate) fn lend<T>(&mut self, run: impl FnOnce() -> T) -> io::Result<T> {
        restore();
        let ran = run();
        enable_raw_mode()?;
        ENTERED.store(true, Ordering::SeqCst);
        let mut out = io::stdout();
        execute!(out, EnterAlternateScreen)?;
        set_modes(&mut out, self.capabilities, self.mouse)?;
        self.screen = ratatui::Terminal::new(CrosstermBackend::new(out))?;
        self.title = None;
        Ok(ran)
    }
}

/// Pasted text arrives bracketed, so a line end in it is text and no Enter.
fn set_modes(out: &mut impl Write, capabilities: Capabilities, mouse: bool) -> io::Result<()> {
    out.write_all(PUSH_TITLE)?;
    execute!(out, EnableBracketedPaste, EnableFocusChange)?;
    if mouse {
        execute!(out, EnableMouseCapture)?;
    }
    if capabilities.kitty_keyboard {
        execute!(
            out,
            PushKeyboardEnhancementFlags(KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES)
        )?;
        KEYBOARD_FLAGS_PUSHED.store(true, Ordering::SeqCst);
    }
    Ok(())
}

impl Drop for Terminal {
    fn drop(&mut self) {
        restore();
    }
}

/// Runs before the panic's message is written, which would otherwise land on
/// the alternate screen and leave with it.
fn restore_on_panic() {
    static HOOKED: Once = Once::new();
    HOOKED.call_once(|| {
        let report = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |panic| {
            restore();
            report(panic);
        }));
    });
}

/// Once per entry, so the panic hook and the drop that follows it do not pop
/// keyboard flags the client never pushed.
fn restore() {
    if !ENTERED.swap(false, Ordering::SeqCst) {
        return;
    }
    let pushed = KEYBOARD_FLAGS_PUSHED.swap(false, Ordering::SeqCst);
    // Leaving has nowhere to report a failed write: the terminal is what failed.
    let _ = leave(&mut io::stdout(), pushed);
    let _ = disable_raw_mode();
}

/// The keyboard flags are the alternate screen's own stack, so they are popped
/// before it is left.
fn leave(out: &mut impl Write, keyboard_flags_pushed: bool) -> io::Result<()> {
    if keyboard_flags_pushed {
        queue!(out, PopKeyboardEnhancementFlags)?;
    }
    queue!(
        out,
        DisableMouseCapture,
        DisableBracketedPaste,
        DisableFocusChange,
        LeaveAlternateScreen,
        Show
    )?;
    out.write_all(POP_TITLE)?;
    out.flush()
}

/// The bell, then the notification: the text is cleaned before it gets here,
/// so it holds no terminator.
fn rung(ring: &Ring) -> String {
    match &ring.notification {
        Some(text) => format!("\x07\x1b]9;{text}\x07"),
        None => "\x07".to_string(),
    }
}

/// `text` as the sequence that sets the clipboard.
fn osc52(text: &str) -> String {
    format!("\x1b]52;c;{}\x07", BASE64.encode(text))
}

fn probe(
    out: &mut impl Write,
    input: &impl AsFd,
) -> io::Result<(Capabilities, Vec<KeyEvent>, Focus)> {
    out.write_all(capabilities::QUERIES)?;
    out.flush()?;
    let replies = read_replies(input, Instant::now() + PROBE_WAIT)?;
    let no_color = std::env::var_os("NO_COLOR").is_some_and(|value| !value.is_empty());
    Ok((
        Capabilities::from_replies(&replies, no_color),
        capabilities::typed_ahead(&replies),
        capabilities::focus(&replies),
    ))
}

fn read_replies(input: &impl AsFd, deadline: Instant) -> io::Result<Vec<u8>> {
    let mut replies = Vec::new();
    let mut chunk = [0_u8; 256];
    while !capabilities::complete(&replies) {
        let Some(left) = deadline.checked_duration_since(Instant::now()) else {
            break;
        };
        let wait = Timespec::try_from(left).map_err(io::Error::other)?;
        match poll(&mut [PollFd::new(input, PollFlags::IN)], Some(&wait)) {
            Ok(0) => break,
            Ok(_) => {}
            Err(rustix::io::Errno::INTR) => continue,
            Err(error) => return Err(error.into()),
        }
        let read = rustix::io::read(input, &mut chunk[..])?;
        if read == 0 {
            break;
        }
        replies.extend_from_slice(&chunk[..read]);
    }
    Ok(replies)
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::os::fd::OwnedFd;
    use std::process::{Command, Stdio};
    use std::sync::{Arc, Mutex};

    use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
    use rustix::termios::{LocalModes, tcgetattr};

    use super::*;

    const ENTER: &[u8] = b"\x1b[?1049h";
    const LEAVE: &[u8] = b"\x1b[?1049l";
    const PANIC: &str = "the shell panicked on purpose";

    fn position(haystack: &[u8], needle: &[u8]) -> Option<usize> {
        haystack
            .windows(needle.len())
            .position(|window| window == needle)
    }

    #[test]
    fn leaving_pops_the_keyboard_flags_before_the_screen() {
        let mut written = Vec::new();
        leave(&mut written, true).expect("writes");
        let popped = position(&written, b"\x1b[<1u").expect("pops the keyboard flags");
        let left = position(&written, LEAVE).expect("leaves the alternate screen");
        let shown = position(&written, b"\x1b[?25h").expect("shows the cursor");
        assert!(popped < left && left < shown, "{written:?}");

        let mut written = Vec::new();
        leave(&mut written, false).expect("writes");
        assert_eq!(position(&written, b"\x1b[<1u"), None);
    }

    #[test]
    fn leaving_stops_focus_reports_and_puts_the_title_back() {
        let mut written = Vec::new();
        leave(&mut written, false).expect("writes");
        assert!(position(&written, b"\x1b[?1004l").is_some(), "{written:?}");
        let left = position(&written, LEAVE).expect("leaves the alternate screen");
        let popped = position(&written, POP_TITLE).expect("puts the title back");
        assert!(left < popped, "{written:?}");

        let mut written = Vec::new();
        set_modes(&mut written, Capabilities::FLOOR, false).expect("writes");
        assert!(position(&written, PUSH_TITLE).is_some(), "{written:?}");
        assert!(position(&written, b"\x1b[?1004h").is_some(), "{written:?}");
    }

    #[test]
    fn a_ring_is_the_bell_then_the_notification() {
        let session = uniji_client::merge::SessionKey {
            backend: "local".into(),
            id: "a".to_string(),
        };
        let told = Ring {
            session: session.clone(),
            notification: Some("Uniji: a needs you".to_string()),
        };
        assert_eq!(rung(&told), "\x07\x1b]9;Uniji: a needs you\x07");
        let bell = Ring {
            session,
            notification: None,
        };
        assert_eq!(rung(&bell), "\x07");
    }

    #[test]
    fn a_copy_is_the_clipboard_sequence_of_its_text_in_base64() {
        assert_eq!(osc52("hi\n"), "\x1b]52;c;aGkK\x07");
    }

    #[test]
    fn replies_are_read_until_the_last_answer() {
        let (mut terminal, client) = std::os::unix::net::UnixStream::pair().expect("a pair");
        terminal.write_all(b"\x1b[?1u\x1b[?62;4c").expect("answers");
        let replies =
            read_replies(&client, Instant::now() + Duration::from_secs(30)).expect("reads");
        assert_eq!(replies, b"\x1b[?1u\x1b[?62;4c");
    }

    #[test]
    fn a_terminal_that_answers_nothing_is_waited_out() {
        let (_terminal, client) = std::os::unix::net::UnixStream::pair().expect("a pair");
        let replies =
            read_replies(&client, Instant::now() + Duration::from_millis(50)).expect("reads");
        assert_eq!(replies, b"");
    }

    #[test]
    #[ignore = "the child of a_panic_restores_the_screen, which hands it a pseudo-terminal"]
    fn panics_on_the_alternate_screen() {
        let _terminal = Terminal::enter(Glyphs::Auto).expect("enters");
        panic!("{PANIC}");
    }

    #[test]
    fn a_panic_restores_the_screen() {
        let main: OwnedFd = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).expect("opens a pty");
        grantpt(&main).expect("grants");
        unlockpt(&main).expect("unlocks");
        let name = ptsname(&main, Vec::new()).expect("names");
        let terminal = File::options()
            .read(true)
            .write(true)
            .open(name.to_str().expect("utf-8"))
            .expect("opens the terminal side");
        let cooked = |terminal: &File| {
            tcgetattr(terminal)
                .expect("reads the terminal")
                .local_modes
                .contains(LocalModes::ECHO | LocalModes::ICANON)
        };
        assert!(cooked(&terminal));

        let screen = Arc::new(Mutex::new(Vec::new()));
        let drawn = screen.clone();
        let mut reader = File::from(main.try_clone().expect("dup"));
        let mut answers = File::from(main.try_clone().expect("dup"));
        std::thread::spawn(move || {
            let mut chunk = [0_u8; 1024];
            let mut answered = false;
            while let Ok(read) = io::Read::read(&mut reader, &mut chunk) {
                if read == 0 {
                    break;
                }
                let mut drawn = drawn.lock().expect("the screen");
                drawn.extend_from_slice(&chunk[..read]);
                if !answered && position(&drawn, b"\x1b[c").is_some() {
                    answered = true;
                    answers.write_all(b"\x1b[?62c").expect("answers the probe");
                }
            }
        });

        let status = Command::new(std::env::current_exe().expect("this binary"))
            .args([
                "--exact",
                "terminal::tests::panics_on_the_alternate_screen",
                "--ignored",
                "--nocapture",
            ])
            .stdin(Stdio::from(terminal.try_clone().expect("dup")))
            .stdout(Stdio::from(terminal.try_clone().expect("dup")))
            .stderr(Stdio::from(terminal.try_clone().expect("dup")))
            .status()
            .expect("runs the child");
        assert!(!status.success(), "the child panics");

        let deadline = Instant::now() + Duration::from_secs(10);
        let screen = loop {
            let seen = screen.lock().expect("the screen").clone();
            if position(&seen, PANIC.as_bytes()).is_some() || Instant::now() > deadline {
                break seen;
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        let shown = String::from_utf8_lossy(&screen).escape_debug().to_string();
        let entered = position(&screen, ENTER).unwrap_or_else(|| panic!("never entered: {shown}"));
        let left = position(&screen, LEAVE).unwrap_or_else(|| panic!("never left: {shown}"));
        let said = position(&screen, PANIC.as_bytes())
            .unwrap_or_else(|| panic!("the panic was not reported: {shown}"));
        assert!(entered < left && left < said, "{shown}");
        assert!(cooked(&terminal), "the terminal is still raw");
    }
}
