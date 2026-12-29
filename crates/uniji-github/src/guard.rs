//! What the plugin says of an archive: the pull requests the session still has open.

use uniji_config::{ArchiveOrigin, PreArchiveInput, StoreError};

use crate::files::Files;
use crate::item;

/// Why the archive should be held, or `None`. It reads the plugin's files alone, since a person
/// waits for the answer.
pub(crate) fn objection(
    files: &Files,
    ask: &PreArchiveInput,
) -> Result<Option<String>, StoreError> {
    if ask
        .note
        .as_deref()
        .is_some_and(|note| !note.trim().is_empty())
    {
        return Ok(None);
    }
    let owned = files.owners.all()?;
    let states = files.readings.all()?;
    let session = &ask.envelope.session_id;
    let mut said: Vec<String> = owned
        .iter()
        .filter(|(_, owner)| *owner == session)
        .filter_map(|(pull_request, _)| {
            let kept = states.get(pull_request)?;
            if kept.standing.is_ended() {
                return None;
            }
            let mut line = format!("{} is still open.", item::label(pull_request));
            for (name, value) in [
                ("Checks", kept.checks.as_ref()),
                ("Review", Some(&kept.review)),
            ] {
                if let Some(value) = value {
                    line = format!("{line} {name}: {}.", item::line(value));
                }
            }
            Some(line)
        })
        .collect();
    if said.is_empty() {
        return Ok(None);
    }
    said.push("Nothing will wake this session once it is archived.".to_string());
    if ask.origin != ArchiveOrigin::Client {
        said.push(
            "To archive it anyway, call archive_session again with a note saying why.".to_string(),
        );
    }
    Ok(Some(said.join("\n")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pull_request::PullRequest;
    use crate::reading::{Checks, Glance, Merge, Reading, State};

    const SESSION: &str = "claude:1";

    fn pull(number: u64) -> PullRequest {
        format!("https://github.com/o/r/pull/{number}")
            .parse()
            .expect("a pull request")
    }

    /// The files of a session that owns each of `owned`, read in that state unless it is `None`.
    fn owning(owned: &[(u64, Option<State>)]) -> (tempfile::TempDir, Files) {
        let dir = tempfile::tempdir().expect("a directory");
        let files = Files::at(dir.path());
        for (number, state) in owned {
            files.owners.claim(SESSION, pull(*number)).expect("claims");
            let Some(state) = *state else { continue };
            let reading = Reading {
                reader: "ann".to_string(),
                state,
                merge: Merge::Mergeable,
                base: "main".to_string(),
                head: "h".to_string(),
                from_fork: false,
                failing: Vec::new(),
                comments: Vec::new(),
            };
            let glance = Glance {
                checks: Checks {
                    failed: vec!["ci / test".to_string()],
                    passed: 2,
                    ..Checks::default()
                },
                ..Glance::default()
            };
            files
                .readings
                .record(&pull(*number), &reading, &glance, 1)
                .expect("records");
        }
        (dir, files)
    }

    fn ask(origin: ArchiveOrigin, note: Option<&str>) -> PreArchiveInput {
        serde_json::from_value(serde_json::json!({
            "agent": "claude", "session_id": SESSION, "origin": origin, "note": note,
            "running": false, "background_tasks": 0,
        }))
        .expect("an archive")
    }

    fn said(owned: &[(u64, Option<State>)], ask: &PreArchiveInput) -> Option<String> {
        let (_dir, files) = owning(owned);
        objection(&files, ask).expect("reads")
    }

    const OPEN: &str =
        "r #7 is still open. Checks: 1 failed, 2 passed: ci / test. Review: None yet.";
    const UNWOKEN: &str = "Nothing will wake this session once it is archived.";

    #[test]
    fn an_open_pull_request_is_told_with_its_checks_and_review() {
        let told = said(&[(7, Some(State::Open))], &ask(ArchiveOrigin::Client, None));
        assert_eq!(told, Some(format!("{OPEN}\n{UNWOKEN}")));
    }

    #[test]
    fn a_merged_a_closed_and_an_unread_pull_request_say_nothing() {
        for state in [Some(State::Merged), Some(State::Closed), None] {
            let told = said(&[(7, state)], &ask(ArchiveOrigin::Client, None));
            assert_eq!(told, None, "{state:?}");
        }
        assert_eq!(said(&[], &ask(ArchiveOrigin::Client, None)), None);
    }

    #[test]
    fn each_open_pull_request_is_named_and_no_other() {
        let owned = [
            (7, Some(State::Open)),
            (8, Some(State::Open)),
            (9, Some(State::Merged)),
            (10, None),
        ];
        let told = said(&owned, &ask(ArchiveOrigin::Client, None));
        let second = OPEN.replace("#7", "#8");
        assert_eq!(told, Some(format!("{OPEN}\n{second}\n{UNWOKEN}")));
    }

    #[test]
    fn another_sessions_pull_request_is_not_this_ones() {
        let (_dir, files) = owning(&[(7, Some(State::Open))]);
        files.owners.claim("claude:2", pull(7)).expect("claims");
        let told = objection(&files, &ask(ArchiveOrigin::Client, None)).expect("reads");
        assert_eq!(told, None);
    }

    #[test]
    fn an_agent_is_told_of_the_note_and_passes_with_one() {
        let owned = [(7, Some(State::Open))];
        for origin in [ArchiveOrigin::Tool, ArchiveOrigin::Agent] {
            let told = said(&owned, &ask(origin, None)).expect("held");
            assert!(told.ends_with("with a note saying why."), "{told}");
            assert_eq!(said(&owned, &ask(origin, Some("left to review"))), None);
            for blank in ["", " \n"] {
                assert_eq!(said(&owned, &ask(origin, Some(blank))), Some(told.clone()));
            }
        }
    }
}
