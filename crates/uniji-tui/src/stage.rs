//! A fork or a rewind staged on the prompt the transcript's cursor is on: the
//! prompt's text waits in the composer, and Enter asks the backend.

use uniji_client::merge::{MergedSession, Opened, SessionKey};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::session::{ForkHistory, RewindCapability, RewindDuringTurn, RewindMode};

use crate::composer::{Draft, Said};
use crate::keymap::{self, Action};
use crate::shell::{Request, Shell};
use crate::transcript::Kind;

/// What a fork carries of its source, the most faithful kind its session grants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Carries {
    Copy,
    Summary,
    /// The chat rides on the fork's first prompt, so the fork is made on Enter.
    Text,
    /// A kind this client does not know, which its backend picks.
    Unnamed,
}

impl Carries {
    fn of(history: &[ForkHistory]) -> Self {
        let grants = |kind: &ForkHistory| history.contains(kind);
        if grants(&ForkHistory::Verbatim) {
            Self::Copy
        } else if grants(&ForkHistory::Summary) {
            Self::Summary
        } else if history.iter().all(|kind| *kind == ForkHistory::Context) {
            Self::Text
        } else {
            Self::Unnamed
        }
    }

    fn how(self) -> &'static str {
        match self {
            Self::Copy => "with a copy of the chat up to this prompt",
            Self::Summary => "with a summary of the chat up to this prompt",
            Self::Text => "with the chat up to this prompt as text",
            Self::Unnamed => "up to this prompt",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Act {
    Rewind {
        mode: RewindMode,
        files_optional: bool,
    },
    Fork(Carries),
}

/// A fork or a rewind a session's composer holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Stage {
    act: Act,
    message_id: String,
    prompts_before: usize,
    /// The draft Escape puts back.
    held: Draft,
    awaits_answer: bool,
    /// The prompt Enter took: sent once the rewind is done, or with the fork.
    then: String,
}

/// The typed prompt the transcript's cursor is on.
struct Target {
    message_id: String,
    text: String,
    prompts_before: usize,
}

struct RewindModes {
    with_files: bool,
    without_files: bool,
}

impl RewindModes {
    fn of(rewind: &RewindCapability) -> Self {
        Self {
            with_files: rewind.modes.contains(&RewindMode::Both),
            without_files: rewind.modes.contains(&RewindMode::Conversation),
        }
    }

    fn any(&self) -> bool {
        self.with_files || self.without_files
    }
}

fn with_or_without_files(mode: &RewindMode) -> RewindMode {
    match mode {
        RewindMode::Both => RewindMode::Conversation,
        _ => RewindMode::Both,
    }
}

/// A `duringTurn` this client does not know is read as refusing.
fn turn_refuses(row: &MergedSession, rewind: &RewindCapability) -> bool {
    row.info.status().has_turn() && rewind.during_turn != RewindDuringTurn::Stop
}

fn said(words: String, failed: bool) -> Said {
    Said { words, failed }
}

impl Shell {
    fn reached(&self) -> Option<&MergedSession> {
        self.open().filter(|row| !row.last_known)
    }

    /// A prompt another agent sent, a delivery and a prompt not yet recorded
    /// are none.
    fn target(&self) -> Option<Target> {
        let row = self.row_under_cursor()?;
        if !matches!(row.kind, Kind::Prompt { from: None, .. }) {
            return None;
        }
        let Some(Opened::Loaded(read)) = &self.transcript else {
            return None;
        };
        let entries = read.entries();
        let at = entries.iter().position(|entry| entry.id == row.entry)?;
        let EntryBody::UserMessage(message) = &entries[at].body else {
            return None;
        };
        Some(Target {
            message_id: message.message_id.to_string(),
            text: entries[at].body.text().unwrap_or_default(),
            prompts_before: entries[..at]
                .iter()
                .filter(|entry| matches!(entry.body, EntryBody::UserMessage(_)))
                .count(),
        })
    }

    /// `None` for any action but *Rewind* and *Fork*.
    pub(crate) fn offers_on_the_prompt(&self, action: Action) -> Option<bool> {
        if !matches!(action, Action::Rewind | Action::Fork) {
            return None;
        }
        let advertised = self.reached().is_some_and(|row| {
            let turn = &row.info.uniji.capabilities;
            let served = match action {
                Action::Rewind => turn.rewind.as_ref().is_some_and(|rewind| {
                    RewindModes::of(rewind).any() && !turn_refuses(row, rewind)
                }),
                _ => turn.fork.is_some(),
            };
            let asked_already = self
                .staged
                .get(&row.key)
                .is_some_and(|stage| stage.awaits_answer);
            served && !asked_already
        });
        Some(advertised && self.target().is_some())
    }

    /// On the prompt already staged, switches between taking the files back
    /// and keeping them.
    pub(crate) fn stage_rewind(&mut self) {
        let (Some(row), Some(target)) = (self.reached(), self.target()) else {
            return;
        };
        let Some(modes) = row
            .info
            .uniji
            .capabilities
            .rewind
            .as_ref()
            .map(RewindModes::of)
        else {
            return;
        };
        let session = row.key.clone();
        let files_optional = modes.with_files && modes.without_files;
        if let Some(stage) = self.staged.get_mut(&session)
            && stage.message_id == target.message_id
            && let Act::Rewind { mode, .. } = &mut stage.act
        {
            if files_optional {
                *mode = with_or_without_files(mode);
            }
            return;
        }
        let mode = if modes.with_files {
            RewindMode::Both
        } else {
            RewindMode::Conversation
        };
        let act = Act::Rewind {
            mode,
            files_optional,
        };
        self.stage(session, act, target);
    }

    /// A fork whose history rides on its first prompt waits for Enter; any
    /// other is asked for at once.
    pub(crate) fn stage_fork(&mut self) {
        let (Some(row), Some(target)) = (self.reached(), self.target()) else {
            return;
        };
        let Some(fork) = &row.info.uniji.capabilities.fork else {
            return;
        };
        let session = row.key.clone();
        let carries = Carries::of(&fork.history);
        let staged_already = self.staged.get(&session).is_some_and(|stage| {
            stage.message_id == target.message_id && matches!(stage.act, Act::Fork(_))
        });
        if staged_already {
            return;
        }
        self.stage(session, Act::Fork(carries), target);
        if carries != Carries::Text {
            self.send_staged();
        }
    }

    fn stage(&mut self, session: SessionKey, act: Act, target: Target) {
        let draft = self.drafts.entry(session.clone()).or_default();
        let held = if let Some(stage) = self.staged.remove(&session) {
            stage.held
        } else {
            let mut held = draft.clone();
            held.said = None;
            held
        };
        draft.set(target.text);
        self.completion = None;
        self.menu = None;
        self.staged.insert(
            session,
            Stage {
                act,
                message_id: target.message_id,
                prompts_before: target.prompts_before,
                held,
                awaits_answer: false,
                then: String::new(),
            },
        );
    }

    pub(crate) fn escape_unstages(&self) -> bool {
        self.open()
            .and_then(|row| self.staged.get(&row.key))
            .is_some_and(|stage| !stage.awaits_answer)
    }

    pub(crate) fn unstage(&mut self) {
        let Some(session) = self.open().map(|row| row.key.clone()) else {
            return;
        };
        if let Some(stage) = self.staged.remove(&session) {
            self.drafts.insert(session, stage.held);
        }
        self.tidy();
    }

    /// `false` leaves Enter to the draft: the open session has nothing staged.
    pub(crate) fn send_staged(&mut self) -> bool {
        let Some(row) = self.open() else {
            return false;
        };
        let session = row.key.clone();
        let Some(stage) = self.staged.get(&session) else {
            return false;
        };
        if stage.awaits_answer {
            return true;
        }
        let rewind = row.info.uniji.capabilities.rewind.as_ref();
        let kept = if row.last_known {
            Some(format!(
                "{} is not reached: send once it is",
                session.backend
            ))
        } else if !matches!(stage.act, Act::Rewind { .. }) {
            None
        } else if rewind.is_some_and(|rewind| turn_refuses(row, rewind)) {
            Some("A turn runs: rewind once it has ended".to_string())
        } else if self.sending() {
            Some("The prompt before is still being sent".to_string())
        } else if self.queued().is_some() {
            Some("A prompt is queued: take it back before the rewind".to_string())
        } else {
            None
        };
        let draft = self.drafts.entry(session.clone()).or_default();
        if let Some(words) = kept {
            draft.said = Some(said(words, false));
            return true;
        }
        let message = stage.message_id.clone();
        let (then, request) = match &stage.act {
            Act::Rewind { mode, .. } => (
                draft.take().trim().to_string(),
                Request::Rewind {
                    session: session.clone(),
                    message,
                    mode: mode.clone(),
                },
            ),
            Act::Fork(Carries::Text) if draft.is_blank() => return true,
            Act::Fork(Carries::Text) => {
                let prompt = draft.take().trim().to_string();
                (
                    prompt.clone(),
                    Request::Fork {
                        session: session.clone(),
                        message,
                        prompt: Some(prompt),
                    },
                )
            }
            Act::Fork(_) => (
                String::new(),
                Request::Fork {
                    session: session.clone(),
                    message,
                    prompt: None,
                },
            ),
        };
        if let Some(stage) = self.staged.get_mut(&session) {
            stage.awaits_answer = true;
            stage.then = then;
        }
        self.request(request);
        true
    }

    fn answered(&mut self, session: &SessionKey, rewind: bool) -> Option<&mut Stage> {
        self.staged.get_mut(session).filter(|stage| {
            stage.awaits_answer && matches!(stage.act, Act::Rewind { .. }) == rewind
        })
    }

    /// The stage stays, with the prompt Enter took back ahead of what was
    /// typed since.
    fn refused(&mut self, session: &SessionKey, rewind: bool, why: String) {
        let Some(stage) = self.answered(session, rewind) else {
            return;
        };
        stage.awaits_answer = false;
        let then = std::mem::take(&mut stage.then);
        let draft = self.drafts.entry(session.clone()).or_default();
        if !then.is_empty() {
            draft.give_back(&then);
        }
        draft.said = Some(said(why, true));
    }

    fn give_back_held(&mut self, session: &SessionKey, held: &Draft) {
        if !held.is_blank() {
            self.drafts
                .entry(session.clone())
                .or_default()
                .give_back(held.text());
        }
    }

    /// Takes the answer to [`Request::Rewind`]. Once the session is back
    /// before the prompt, what Enter took is sent as a prompt of its own, and
    /// the draft held before comes back. A refusal leaves the rewind staged
    /// on its text, under why.
    pub fn rewound(&mut self, session: &SessionKey, answer: Result<(), String>) {
        if let Err(reason) = answer {
            return self.refused(session, true, format!("Not rewound: {reason}"));
        }
        if self.answered(session, true).is_none() {
            return;
        }
        let Some(stage) = self.staged.remove(session) else {
            return;
        };
        self.give_back_held(session, &stage.held);
        if self.has_open(session) {
            self.cursor = None;
            self.held_at = None;
        }
        if stage.then.is_empty() {
            self.drafts.entry(session.clone()).or_default().said =
                Some(said("Rewound to before this prompt".to_string(), false));
        } else {
            self.prompt(session.clone(), stage.then, stage.prompts_before);
        }
        self.tidy();
    }

    /// Takes the answer to [`Request::Fork`]: the new session's id. It opens
    /// where its source is still the session shown, holding the prompt's text
    /// in its composer unless that went as its first prompt, and the source
    /// has the draft held before again. A refusal leaves the fork staged on
    /// its text, under why.
    pub fn forked(&mut self, session: &SessionKey, answer: Result<String, String>) {
        let id = match answer {
            Ok(id) => id,
            Err(reason) => return self.refused(session, false, format!("Not forked: {reason}")),
        };
        if self.answered(session, false).is_none() {
            return;
        }
        let Some(stage) = self.staged.remove(session) else {
            return;
        };
        let fork = SessionKey {
            backend: session.backend.clone(),
            id,
        };
        if let Act::Fork(carries) = stage.act
            && carries != Carries::Text
        {
            let text = self.drafts.entry(session.clone()).or_default().take();
            let draft = self.drafts.entry(fork.clone()).or_default();
            draft.give_back(&text);
            draft.said = Some(said(format!("Forked {}", carries.how()), false));
        }
        self.give_back_held(session, &stage.held);
        self.fork_to_show = Some((session.clone(), fork));
        self.show_fork_once_listed();
        self.tidy();
    }

    /// The answer to a fork can reach the client ahead of the fork's row, and
    /// a session with no row cannot be shown.
    pub(crate) fn show_fork_once_listed(&mut self) {
        let Some((source, fork)) = self.fork_to_show.clone() else {
            return;
        };
        if !self.has_open(&source) {
            self.fork_to_show = None;
        } else if self.reading.rows().iter().any(|row| row.key == fork) {
            self.fork_to_show = None;
            self.show(fork);
        }
    }

    pub(crate) fn staged_says(&self, session: &SessionKey) -> Option<Said> {
        let stage = self.staged.get(session)?;
        let words = match (&stage.act, stage.awaits_answer) {
            (Act::Rewind { .. }, true) => "Rewinding to before this prompt…".to_string(),
            (Act::Fork(carries), true) => format!("Forking {}…", carries.how()),
            (
                Act::Rewind {
                    files_optional: false,
                    ..
                },
                false,
            ) => "Enter rewinds to before this prompt · Esc cancels".to_string(),
            (Act::Rewind { mode, .. }, false) => {
                let (files, again) = match mode {
                    RewindMode::Both => ("files too", "keeps them"),
                    _ => ("files kept", "rewinds them"),
                };
                let chord = keymap::named(Action::Rewind);
                format!("Enter rewinds, {files} · {chord} {again} · Esc cancels")
            }
            (Act::Fork(carries), false) => {
                format!("Enter forks {} · Esc cancels", carries.how())
            }
        };
        Some(said(words, false))
    }
}

#[cfg(test)]
mod tests {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use serde_json::{Value, json};
    use uniji_client::merge::ListState;
    use uniji_client::transcript::Transcript;

    use super::*;
    use crate::sessions::Reading;

    fn row(id: &str, status: &str, capabilities: &Value, last_known: bool) -> MergedSession {
        let info = serde_json::from_value(json!({
            "sessionId": id,
            "title": id,
            "_meta": {"sh.uniji/session": {
                "agent": "claude",
                "createdAt": 0,
                "state": status,
                "lastError": null,
                "capabilities": capabilities,
                "promptCapabilities": {},
            }},
        }))
        .expect("a row decodes");
        MergedSession {
            key: SessionKey {
                backend: "local".into(),
                id: id.to_string(),
            },
            info,
            last_known,
        }
    }

    fn listing(status: &str, capabilities: &Value, last_known: bool) -> Reading {
        Reading {
            list: ListState::Loaded(vec![row("s", status, capabilities, last_known)]),
            ..Reading::default()
        }
    }

    fn on_its_prompt(status: &str, capabilities: &Value) -> Shell {
        let body = json!({
            "sessionUpdate": "user_message", "messageId": "m1",
            "content": [{"type": "text", "text": "Write the parser"}],
        });
        on_its_entry(listing(status, capabilities, false), &body)
    }

    /// The first listed session open, its cursor on the one entry its transcript holds.
    fn on_its_entry(listed: Reading, body: &Value) -> Shell {
        let mut shell = Shell::new();
        shell.read(listed);
        shell.press(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        let open = shell.open().expect("a session is open").key.clone();
        let read = Transcript::opened(&json!({
            "seq": 1, "state": "idle", "pendingPermissions": [], "pendingElicitations": [],
            "transcript": [{"id": 1, "turn": 0, "recordedAt": 0, "updatedAt": 0, "body": body}],
        }))
        .expect("a transcript");
        shell.read_open(Some((open, Opened::Loaded(read.into()))));
        shell.run(Action::BlockAbove);
        shell
    }

    fn rewinds(modes: &[&str], during_turn: &str) -> Value {
        json!({"rewind": {"modes": modes, "duringTurn": during_turn}})
    }

    fn enter(shell: &mut Shell) {
        shell.press(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
    }

    #[test]
    fn a_rewind_is_offered_in_the_modes_this_client_takes_back() {
        let shell = on_its_prompt("idle", &rewinds(&["files", "partial"], "stop"));
        assert!(!shell.offers(Action::Rewind));

        let mut shell = on_its_prompt("idle", &rewinds(&["conversation", "files"], "stop"));
        shell.run(Action::Rewind);
        shell.run(Action::Rewind);
        assert_eq!(
            shell.said().as_deref(),
            Some("Enter rewinds to before this prompt · Esc cancels"),
            "the files are not this session's to take back with it"
        );
        enter(&mut shell);
        let session = shell.open().expect("a session is open").key.clone();
        assert_eq!(
            shell.take_requests(),
            [Request::Rewind {
                session,
                message: "m1".to_string(),
                mode: RewindMode::Conversation,
            }]
        );
    }

    #[test]
    fn a_blank_draft_rewinds_and_sends_nothing() {
        let mut shell = on_its_prompt("idle", &rewinds(&["both"], "stop"));
        let session = shell.open().expect("a session is open").key.clone();
        shell.run(Action::Rewind);
        for _ in 0.."Write the parser".len() {
            shell.press(KeyEvent::new(KeyCode::Backspace, KeyModifiers::NONE));
        }
        enter(&mut shell);
        assert!(matches!(
            shell.take_requests().as_slice(),
            [Request::Rewind {
                mode: RewindMode::Both,
                ..
            }]
        ));
        enter(&mut shell);
        assert_eq!(
            shell.take_requests(),
            [],
            "one rewind is asked for at a time"
        );

        shell.rewound(&session, Ok(()));
        assert_eq!(shell.take_requests(), [], "no prompt follows");
        assert_eq!(
            shell.said().as_deref(),
            Some("Rewound to before this prompt")
        );
    }

    #[test]
    fn a_turn_that_refuses_a_rewind_is_offered_none_while_it_runs() {
        let refusing = rewinds(&["conversation"], "refuse");
        assert!(!on_its_prompt("running", &refusing).offers(Action::Rewind));
        let stopping = rewinds(&["conversation"], "stop");
        assert!(on_its_prompt("running", &stopping).offers(Action::Rewind));

        let mut shell = on_its_prompt("idle", &refusing);
        shell.run(Action::Rewind);
        shell.read(listing("running", &refusing, false));
        enter(&mut shell);
        assert_eq!(shell.take_requests(), []);
        assert_eq!(
            shell.said().as_deref(),
            Some("A turn runs: rewind once it has ended")
        );
        assert_eq!(
            shell
                .draft()
                .map(|draft| draft.text().to_string())
                .as_deref(),
            Some("Write the parser")
        );
    }

    #[test]
    fn a_rewind_waits_behind_a_queued_prompt() {
        let stopping = rewinds(&["conversation"], "stop");
        let mut shell = on_its_prompt("running", &stopping);
        for typed in "then".chars() {
            shell.press(KeyEvent::new(KeyCode::Char(typed), KeyModifiers::NONE));
        }
        enter(&mut shell);
        assert_eq!(shell.queued(), Some("then"));

        shell.run(Action::Rewind);
        enter(&mut shell);
        assert_eq!(shell.take_requests(), []);
        assert_eq!(
            shell.said().as_deref(),
            Some("A prompt is queued: take it back before the rewind")
        );
        assert_eq!(shell.queued(), Some("then"));
    }

    #[test]
    fn only_a_typed_prompt_on_a_reached_session_is_acted_on() {
        let both = json!({
            "fork": {"history": ["verbatim"]},
            "rewind": {"modes": ["both"], "duringTurn": "stop"},
        });
        let from_an_agent = json!({
            "sessionUpdate": "session_message", "messageId": "m1", "senderSessionId": "a1",
            "content": [{"type": "text", "text": "Write the parser"}],
        });
        let shell = on_its_entry(listing("idle", &both, false), &from_an_agent);
        assert!(!shell.offers(Action::Fork));
        assert!(!shell.offers(Action::Rewind));

        let mut shell = on_its_prompt("idle", &both);
        assert!(shell.offers(Action::Fork));
        assert!(shell.offers(Action::Rewind));
        shell.run(Action::Rewind);
        shell.read(listing("idle", &both, true));
        assert!(!shell.offers(Action::Fork), "its link is down");
        assert!(!shell.offers(Action::Rewind), "its link is down");
        enter(&mut shell);
        assert_eq!(shell.take_requests(), []);
        assert_eq!(
            shell.said().as_deref(),
            Some("local is not reached: send once it is")
        );
    }

    #[test]
    fn a_message_from_another_session_is_captioned_by_its_listed_title_and_not_acted_on() {
        let both = json!({
            "fork": {"history": ["verbatim"]},
            "rewind": {"modes": ["both"], "duringTurn": "stop"},
        });
        let mut lead = row("lead", "idle", &both, false);
        lead.info.title = "Fix login".to_string();
        let listed = Reading {
            list: ListState::Loaded(vec![row("s", "idle", &both, false), lead]),
            ..Reading::default()
        };
        let shell = on_its_entry(
            listed,
            &json!({
                "sessionUpdate": "session_message", "messageId": "m1",
                "senderSessionId": "lead",
                "content": [{"type": "text", "text": "Review the fix"}],
            }),
        );
        let prompts: Vec<Kind> = shell
            .rows(crate::transcript::Level::Minimal)
            .into_iter()
            .map(|row| row.kind)
            .filter(|kind| matches!(kind, Kind::Prompt { .. }))
            .collect();
        assert_eq!(
            prompts,
            [Kind::Prompt {
                text: "Review the fix".to_string(),
                from: Some("Fix login".to_string()),
            }]
        );
        assert!(!shell.offers(Action::Fork));
        assert!(!shell.offers(Action::Rewind));
    }

    #[test]
    fn a_fork_listed_ahead_of_its_answer_keeps_what_was_typed_in_it() {
        let forks = json!({"fork": {"history": ["verbatim"]}});
        let mut shell = on_its_prompt("idle", &forks);
        let source = shell.open().expect("a session is open").key.clone();
        shell.run(Action::Fork);
        assert!(matches!(
            shell.take_requests().as_slice(),
            [Request::Fork { prompt: None, .. }]
        ));

        let rows = vec![
            row("s", "idle", &forks, false),
            row("made", "idle", &forks, false),
        ];
        shell.read(Reading {
            list: ListState::Loaded(rows),
            ..Reading::default()
        });
        shell.run(Action::Sessions);
        for step in [KeyCode::Down, KeyCode::Up, KeyCode::Up] {
            if shell.selected().is_some_and(|row| row.key.id == "made") {
                break;
            }
            shell.press(KeyEvent::new(step, KeyModifiers::NONE));
        }
        enter(&mut shell);
        let fork = shell.open().expect("the fork is open").key.clone();
        assert_eq!(fork.id, "made");
        for typed in "typed".chars() {
            shell.press(KeyEvent::new(KeyCode::Char(typed), KeyModifiers::NONE));
        }

        shell.forked(&source, Ok("made".to_string()));
        assert_eq!(shell.open().map(|row| &row.key), Some(&fork));
        assert_eq!(
            shell
                .draft()
                .map(|draft| draft.text().to_string())
                .as_deref(),
            Some("Write the parser\n\ntyped"),
            "the prompt's text goes ahead of what was typed there"
        );
        assert_eq!(
            shell.said().as_deref(),
            Some("Forked with a copy of the chat up to this prompt")
        );
    }

    #[test]
    fn a_fork_carries_the_most_faithful_kind_granted() {
        use ForkHistory::{Context, Other, Summary, Verbatim};
        assert_eq!(Carries::of(&[Summary, Verbatim]), Carries::Copy);
        assert_eq!(Carries::of(&[Context, Summary]), Carries::Summary);
        assert_eq!(Carries::of(&[Context]), Carries::Text);
        assert_eq!(
            Carries::of(&[Other("synthesis".to_string()), Context]),
            Carries::Unnamed,
            "a fork with no prompt never carries the chat as text"
        );
    }
}
