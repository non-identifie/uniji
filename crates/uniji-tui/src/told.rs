//! Being told without push: the window's title, and what a session that starts
//! to need its reader raises.

use std::collections::{HashMap, HashSet};

use uniji_client::merge::{BackendId, MergedSession, SessionKey};
use uniji_config::Notifications;
use uniji_protocol::session::{SessionMark, SessionState};

use crate::sessions::{self, Section};
use crate::shell::Shell;
use crate::text;

/// Whether the terminal has focus, as it last reported it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Focus {
    /// The terminal has reported nothing, so the client cannot tell whether the
    /// reader is looking, and tells them as though they were not.
    #[default]
    Unreported,
    /// The terminal reported it has focus.
    Focused,
    /// The terminal reported it lost focus.
    Unfocused,
}

/// What the terminal raises for a session that started to need its reader:
/// the bell, and the terminal's notification where it carries one.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Ring {
    /// The session that needs its reader.
    pub session: SessionKey,
    /// The notification's text, raised over OSC 9 beside the bell.
    pub notification: Option<String>,
}

/// What each session was asking when the list was last read, and which
/// backends' lists have been read: a backend's first reading is the baseline,
/// so what already waited when it answered rings nothing.
#[derive(Debug, Default)]
pub(crate) struct Told {
    seen: HashMap<SessionKey, Seen>,
    baselined: HashSet<BackendId>,
}

#[derive(Debug)]
struct Seen {
    needs_you: bool,
    parked: bool,
    told_reason: Option<String>,
    last_prompt_at: Option<u64>,
}

impl Seen {
    fn of(row: &MergedSession, was: Option<&Self>) -> Self {
        let meta = &row.info.uniji;
        let needs_you =
            !sessions::archived(&row.info) && sessions::asks(&row.info) == Section::NeedsYou;
        let parked = meta.mark == SessionMark::Parked;
        let told_reason = match &meta.needs_user {
            Some(reason) if needs_you || parked => Some(reason.clone()),
            _ => was.and_then(|was| was.reason_still_told(row)),
        };
        Self {
            needs_you,
            parked,
            told_reason,
            last_prompt_at: meta.last_prompt_at,
        }
    }

    /// A wake clears the reason and the agent says it again, which is no new
    /// request until a prompt was sent in between.
    fn reason_still_told(&self, row: &MergedSession) -> Option<String> {
        (self.last_prompt_at == row.info.uniji.last_prompt_at)
            .then(|| self.told_reason.clone())
            .flatten()
    }
}

impl Told {
    /// Reads `rows`, and returns those that started to need their reader since
    /// the last reading, on a backend whose list was read before. `answered`
    /// are the backends whose list has loaded, empty or not.
    pub(crate) fn read<'a>(
        &mut self,
        rows: &'a [MergedSession],
        answered: &[BackendId],
    ) -> Vec<&'a MergedSession> {
        let mut seen = HashMap::new();
        let mut started = Vec::new();
        for row in rows {
            let was = self.seen.get(&row.key);
            let now = Seen::of(row, was);
            if self.baselined.contains(&row.key.backend) && now.needs_you && asks_anew(row, was) {
                started.push(row);
            }
            seen.insert(row.key.clone(), now);
        }
        self.seen = seen;
        self.baselined.extend(answered.iter().cloned());
        started
    }
}

/// Whether `row`, which needs its reader, asks what it had not when it was
/// read as `was`: a request that blocks it, or a reason not already told. A
/// session that waited already asks anew only with a new reason, and unparking
/// one that awaited a person all along asks nothing.
fn asks_anew(row: &MergedSession, was: Option<&Seen>) -> bool {
    let meta = &row.info.uniji;
    let blocked = *row.info.status() == SessionState::RequiresAction;
    let told = was.and_then(|was| was.reason_still_told(row));
    match was {
        Some(was) if was.needs_you => meta.needs_user.is_some() && meta.needs_user != told,
        Some(was) if was.parked => blocked,
        _ => blocked || meta.needs_user != told,
    }
}

/// What `started` raises under `notifications`: nothing while the terminal
/// reports focus.
pub(crate) fn rings(
    started: &[&MergedSession],
    focus: Focus,
    notifications: Notifications,
) -> Vec<Ring> {
    if focus == Focus::Focused || notifications == Notifications::Off {
        return Vec::new();
    }
    started
        .iter()
        .map(|row| Ring {
            session: row.key.clone(),
            notification: (notifications == Notifications::All).then(|| notification(row)),
        })
        .collect()
}

fn notification(row: &MergedSession) -> String {
    let title = text::one_line(&row.info.title);
    match title.trim() {
        "" => "Uniji: a session needs you".to_string(),
        title => format!("Uniji: {title} needs you"),
    }
}

impl Shell {
    /// The window's title: the open session's title, how many sessions need
    /// their reader, and the product's name.
    pub fn window_title(&self) -> String {
        let open = self
            .open()
            .map(|row| text::one_line(&row.info.title).trim().to_string())
            .filter(|title| !title.is_empty());
        open.into_iter()
            .chain(sessions::waiting_words(self.reading().waiting()))
            .chain(["Uniji".to_string()])
            .collect::<Vec<_>>()
            .join(" · ")
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    fn row(id: &str, meta: &Value) -> MergedSession {
        let mut held = json!({
            "agent": "a", "createdAt": 0, "state": "idle",
            "capabilities": {}, "promptCapabilities": {},
        });
        for (key, value) in meta.as_object().expect("an object") {
            held[key] = value.clone();
        }
        MergedSession {
            key: SessionKey {
                backend: "local".into(),
                id: id.to_string(),
            },
            info: serde_json::from_value(
                json!({"sessionId": id, "title": id, "_meta": {"sh.uniji/session": held}}),
            )
            .expect("a row decodes"),
            last_known: false,
        }
    }

    fn started(told: &mut Told, rows: &[MergedSession]) -> Vec<String> {
        told.read(rows, &["local".into()])
            .into_iter()
            .map(|row| row.key.id.clone())
            .collect()
    }

    #[test]
    fn what_waited_at_the_first_reading_rings_nothing() {
        let mut told = Told::default();
        let blocked = row("a", &json!({"state": "requires_action"}));
        assert_eq!(
            started(&mut told, std::slice::from_ref(&blocked)),
            Vec::<String>::new()
        );
        assert_eq!(started(&mut told, &[blocked]), Vec::<String>::new());
    }

    #[test]
    fn a_session_rings_once_per_request() {
        let mut told = Told::default();
        let idle = row("a", &json!({}));
        let blocked = row("a", &json!({"state": "requires_action"}));
        started(&mut told, std::slice::from_ref(&idle));
        assert_eq!(started(&mut told, std::slice::from_ref(&blocked)), ["a"]);
        assert_eq!(
            started(&mut told, std::slice::from_ref(&blocked)),
            Vec::<String>::new()
        );
        started(&mut told, &[idle]);
        assert_eq!(started(&mut told, &[blocked]), ["a"]);
    }

    #[test]
    fn an_empty_first_list_is_a_baseline() {
        let mut told = Told::default();
        let blocked = row("a", &json!({"state": "requires_action"}));
        assert_eq!(started(&mut told, &[]), Vec::<String>::new());
        assert_eq!(started(&mut told, std::slice::from_ref(&blocked)), ["a"]);
        assert_eq!(started(&mut told, &[]), Vec::<String>::new());
        assert_eq!(started(&mut told, &[blocked]), ["a"]);

        let mut unanswered = Told::default();
        let blocked = row("b", &json!({"state": "requires_action"}));
        assert_eq!(unanswered.read(&[], &[]), Vec::<&MergedSession>::new());
        assert_eq!(
            unanswered.read(std::slice::from_ref(&blocked), &["local".into()]),
            Vec::<&MergedSession>::new()
        );
    }

    #[test]
    fn a_new_reason_while_waiting_is_a_new_request() {
        let mut told = Told::default();
        let awaiting = |reason: &str| row("a", &json!({"needsUser": reason, "lastPromptAt": 5}));
        started(&mut told, &[row("a", &json!({"lastPromptAt": 5}))]);
        assert_eq!(started(&mut told, &[awaiting("review it")]), ["a"]);
        assert_eq!(
            started(&mut told, &[awaiting("review it")]),
            Vec::<String>::new()
        );
        assert_eq!(started(&mut told, &[awaiting("merge it")]), ["a"]);
        let blocked_too = row(
            "a",
            &json!({"needsUser": "merge it", "lastPromptAt": 5, "state": "requires_action"}),
        );
        assert_eq!(started(&mut told, &[blocked_too]), Vec::<String>::new());
    }

    #[test]
    fn unparking_or_a_retold_reason_asks_nothing_new() {
        let mut told = Told::default();
        let awaiting = json!({"needsUser": "review it", "lastPromptAt": 5});
        let parked = row(
            "a",
            &json!({"needsUser": "review it", "lastPromptAt": 5, "mark": "parked"}),
        );
        started(&mut told, &[parked]);
        assert_eq!(
            started(&mut told, &[row("a", &awaiting)]),
            Vec::<String>::new()
        );

        started(
            &mut told,
            &[row("a", &json!({"state": "running", "lastPromptAt": 5}))],
        );
        assert_eq!(
            started(&mut told, &[row("a", &awaiting)]),
            Vec::<String>::new()
        );

        started(
            &mut told,
            &[row("a", &json!({"state": "running", "lastPromptAt": 9}))],
        );
        let asked_after_a_prompt = json!({"needsUser": "review it", "lastPromptAt": 9});
        assert_eq!(
            started(&mut told, &[row("a", &asked_after_a_prompt)]),
            ["a"]
        );
    }

    #[test]
    fn focus_and_the_setting_decide_what_rings() {
        let blocked = row("a", &json!({"state": "requires_action"}));
        let rows = [&blocked];
        let told = Some("Uniji: a needs you".to_string());
        for focus in [Focus::Unfocused, Focus::Unreported] {
            assert_eq!(
                rings(&rows, focus, Notifications::All),
                [Ring {
                    session: blocked.key.clone(),
                    notification: told.clone()
                }]
            );
            assert_eq!(
                rings(&rows, focus, Notifications::Bell),
                [Ring {
                    session: blocked.key.clone(),
                    notification: None
                }]
            );
            assert_eq!(rings(&rows, focus, Notifications::Off), []);
        }
        assert_eq!(rings(&rows, Focus::Focused, Notifications::All), []);
    }

    #[test]
    fn the_notification_draws_the_title_and_drives_nothing() {
        let mut titled = row("a", &json!({}));
        titled.info.title = "Fix\u{1b}]0;owned\u{7} it".to_string();
        assert_eq!(notification(&titled), "Uniji: Fix it needs you");
        titled.info.title = " ".to_string();
        assert_eq!(notification(&titled), "Uniji: a session needs you");
    }
}
