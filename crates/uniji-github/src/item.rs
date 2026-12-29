//! A pull request as the clients are given it.

use std::collections::BTreeMap;

use uniji_plugins::items::{
    MAX_ID_CHARS, MAX_ITEMS, MAX_LINE_CHARS, MAX_SESSION_ITEMS, MAX_URL_CHARS,
};
use uniji_plugins::wire::{
    ControlType, Item, ItemControl, ItemFact, ItemKind, ItemMark, ItemState, ItemUrgency,
    PublishedItem,
};

use crate::digest::one_line;
use crate::owners::Held;
use crate::pull_request::PullRequest;
use crate::states::{Kept, Standing, States};
use crate::switches::{Kind, On, Settings};

/// The ids of the controls.
pub(crate) const FAILURES: &str = "failures";
pub(crate) const COMMENTS: &str = "comments";
pub(crate) const SEND: &str = "send";

const HOLDS_FOR_MS: u64 = 10 * 60 * 1000;
/// Ten years: a merge is never undone, so it is not read again.
const MERGED_HOLDS_FOR_MS: u64 = 10 * 365 * 24 * 60 * 60 * 1000;

/// The item's id. The end of a URL too long to be one still names the repository and the number.
pub(crate) fn id(pull_request: &PullRequest) -> String {
    let url = pull_request.to_string();
    let over = url.chars().count().saturating_sub(MAX_ID_CHARS);
    url.chars().skip(over).collect()
}

/// Every pull request of `owned` that was read, the most urgent of each session first, then the
/// one that changed last. What the daemon would refuse the whole publication for is left out.
pub(crate) fn published(owned: &Held, states: &States, settings: &Settings) -> Vec<PublishedItem> {
    let mut by_session: BTreeMap<&str, Vec<(&PullRequest, &Kept)>> = BTreeMap::new();
    for (pull_request, session) in owned {
        if let Some(kept) = states.get(pull_request)
            && pull_request.to_string().chars().count() <= MAX_URL_CHARS
        {
            let beside = by_session.entry(session).or_default();
            if beside
                .iter()
                .all(|(other, _)| id(other) != id(pull_request))
            {
                beside.push((pull_request, kept));
            }
        }
    }
    let items = by_session.into_iter().flat_map(|(session, mut theirs)| {
        theirs.sort_by_key(|(_, kept)| (rank(kept.standing), std::cmp::Reverse(kept.changed_at)));
        theirs.truncate(MAX_SESSION_ITEMS);
        theirs
            .into_iter()
            .map(move |(pull_request, kept)| PublishedItem {
                session_id: session.to_string(),
                item: item(pull_request, kept, settings.on(pull_request)),
            })
    });
    items.take(MAX_ITEMS).collect()
}

fn rank(standing: Standing) -> u8 {
    match drawn(standing).2 {
        ItemUrgency::Blocked => 0,
        ItemUrgency::Active => 1,
        ItemUrgency::Ready => 2,
        _ => 3,
    }
}

/// The state's word, mark and urgency.
fn drawn(standing: Standing) -> (&'static str, ItemMark, ItemUrgency) {
    use {ItemMark as Mark, ItemUrgency as Urgency};
    match standing {
        Standing::Conflict => ("conflict", Mark::Conflict, Urgency::Blocked),
        Standing::ChecksFailing => ("checks failing", Mark::Failed, Urgency::Blocked),
        Standing::ChangesRequested => ("changes requested", Mark::Changes, Urgency::Blocked),
        Standing::ChecksRunning => ("checks running", Mark::Running, Urgency::Active),
        Standing::Draft => ("draft", Mark::Draft, Urgency::Active),
        Standing::Ready => ("ready to merge", Mark::Ready, Urgency::Ready),
        Standing::Open => ("open", Mark::Unmarked, Urgency::Active),
        Standing::Merged => ("merged", Mark::Merged, Urgency::Done),
        Standing::Closed => ("closed", Mark::Closed, Urgency::Done),
    }
}

fn item(pull_request: &PullRequest, kept: &Kept, on: On) -> Item {
    let (word, mark, urgency) = drawn(kept.standing);
    let mut facts = vec![("Title", Some(&kept.title))];
    if !kept.standing.is_ended() {
        facts.push(("Checks", kept.checks.as_ref()));
        facts.push(("Review", Some(&kept.review)));
    }
    Item {
        id: id(pull_request),
        kind: ItemKind::ChangeRequest,
        name: "Pull request".to_string(),
        label: label(pull_request),
        url: pull_request.to_string(),
        state: ItemState {
            word: word.to_string(),
            mark,
            urgency,
            changed_at: kept.changed_at,
        },
        facts: facts
            .into_iter()
            .filter_map(|(label, value)| {
                let value = line(value?);
                (!value.is_empty()).then(|| ItemFact {
                    label: label.to_string(),
                    value,
                })
            })
            .collect(),
        read_at: kept.read_at,
        holds_for: if kept.standing == Standing::Merged {
            MERGED_HOLDS_FOR_MS
        } else {
            HOLDS_FOR_MS
        },
        controls: if kept.standing.is_ended() {
            Vec::new()
        } else {
            controls(kept, on)
        },
    }
}

/// `text` on one line and within a fact's limit.
pub(crate) fn line(text: &str) -> String {
    cut(&one_line(text), MAX_LINE_CHARS)
}

/// Such as *uniji #3201*. A name too long loses its end, never the number.
pub(crate) fn label(pull_request: &PullRequest) -> String {
    let number = format!(" #{}", pull_request.number());
    let room = MAX_LINE_CHARS - number.chars().count();
    cut(pull_request.repo(), room) + &number
}

fn controls(kept: &Kept, on: On) -> Vec<ItemControl> {
    let switch = |id: &str, label: &str, on: bool| ItemControl {
        id: id.to_string(),
        control_type: ControlType::Switch,
        label: label.to_string(),
        group: Some("Wake this session for".to_string()),
        value: Some(on.into()),
    };
    let mut controls = vec![
        switch(
            FAILURES,
            "Failing checks and conflicts",
            on.checks.is_some(),
        ),
        switch(COMMENTS, "Comments", on.comments.is_some()),
    ];
    if kept.is_failing {
        controls.push(ItemControl {
            id: SEND.to_string(),
            control_type: ControlType::Button,
            label: "Send the failure to the session".to_string(),
            group: None,
            value: None,
        });
    }
    controls
}

/// The kind the switch with this id turns.
pub(crate) fn kind(control: &str) -> Option<Kind> {
    match control {
        FAILURES => Some(Kind::Checks),
        COMMENTS => Some(Kind::Comments),
        _ => None,
    }
}

fn cut(text: &str, most: usize) -> String {
    if text.chars().count() <= most {
        return text.to_string();
    }
    let kept: String = text.chars().take(most - 1).collect();
    format!("{}…", kept.trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_state_has_the_designs_mark_and_urgency() {
        for (standing, word, mark, urgency) in [
            (Standing::Conflict, "conflict", "conflict", "blocked"),
            (
                Standing::ChecksFailing,
                "checks failing",
                "failed",
                "blocked",
            ),
            (
                Standing::ChangesRequested,
                "changes requested",
                "changes",
                "blocked",
            ),
            (
                Standing::ChecksRunning,
                "checks running",
                "running",
                "active",
            ),
            (Standing::Draft, "draft", "draft", "active"),
            (Standing::Ready, "ready to merge", "ready", "ready"),
            (Standing::Open, "open", "none", "active"),
            (Standing::Merged, "merged", "merged", "done"),
            (Standing::Closed, "closed", "closed", "done"),
        ] {
            let drawn = drawn(standing);
            assert_eq!(drawn.0, word);
            assert_eq!(serde_json::json!(drawn.1), mark, "{word}");
            assert_eq!(serde_json::json!(drawn.2), urgency, "{word}");
        }
    }

    #[test]
    fn a_url_too_long_for_an_id_keeps_its_end() {
        let url = format!("https://github.com/o/{}/pull/12", "r".repeat(200));
        let long: PullRequest = url.parse().expect("reads");
        assert_eq!(id(&long).chars().count(), MAX_ID_CHARS);
        assert!(id(&long).ends_with("/pull/12"));
        assert_eq!(label(&long).chars().count(), MAX_LINE_CHARS);
        assert!(label(&long).ends_with("… #12"));
    }
}
