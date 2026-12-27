//! The links an open turn's entries gain when it ends, whatever transcript holds them.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use uniji_protocol::entry::{EntryBody, EntryId, TranscriptEntry, TurnIndex, v2};
use uniji_protocol::file_link::{
    FileLink, location_uri, message_links, set_location_uri, set_message_links,
};
use uniji_protocol::prompt::file_uri;

use super::once::Once;
use super::{FileLookup, candidates, links_into};

/// What an entry of the open turn gains, and what of it was read to find that.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Linked {
    /// The entry the links belong to.
    pub entry: EntryId,
    turn: TurnIndex,
    gained: Gained,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Gained {
    Links {
        text: String,
        /// Which of the turn's agent messages holding `text` this is, counting from 0.
        nth: usize,
        links: Vec<FileLink>,
    },
    Locations {
        call: v2::ToolCallId,
        read: Vec<v2::ToolCallLocation>,
        linked: Vec<v2::ToolCallLocation>,
    },
}

impl Linked {
    /// `held` with what was gained, while it is still in the turn and holds what was read, so an
    /// entry rewritten meanwhile for another reason keeps its links. A link's span counts bytes of
    /// the text it was found in.
    #[must_use]
    pub fn applies_to(&self, held: &TranscriptEntry) -> Option<EntryBody> {
        self.applied(held, None)
    }

    /// [`Self::applies_to`] for an entry the caller knows to be the same one, rebuilt under
    /// another turn number.
    #[must_use]
    pub fn applies_again(&self, held: &TranscriptEntry) -> Option<EntryBody> {
        let mut moved = held.clone();
        moved.turn = self.turn;
        self.applied(&moved, None)
    }

    /// [`Self::applies_to`] for an entry known by its place rather than its id: `nth` is which of
    /// its turn's agent messages holding its text it is.
    fn applied(&self, held: &TranscriptEntry, nth: Option<usize>) -> Option<EntryBody> {
        if held.turn != self.turn {
            return None;
        }
        match (&self.gained, &held.body) {
            (
                Gained::Links {
                    text,
                    nth: at,
                    links,
                },
                body @ EntryBody::AgentMessage(_),
            ) => {
                let unchanged = nth.is_none_or(|nth| nth == *at)
                    && body.text().as_deref() == Some(text.as_str())
                    && message_links(body).is_empty();
                unchanged.then(|| {
                    let mut body = body.clone();
                    set_message_links(&mut body, links);
                    body
                })
            }
            (
                Gained::Locations {
                    call: id,
                    read,
                    linked,
                },
                EntryBody::ToolCallUpdate(call),
            ) => (call.tool_call_id == *id && call.locations.value() == Some(read))
                .then(|| EntryBody::ToolCallUpdate(call.clone().locations(linked.clone()))),
            _ => None,
        }
    }

    /// The turn whose entry gained these links.
    #[must_use]
    pub fn turn(&self) -> TurnIndex {
        self.turn
    }

    fn gained_any(&self) -> bool {
        match &self.gained {
            Gained::Links { links, .. } => !links.is_empty(),
            Gained::Locations { read, linked, .. } => read != linked,
        }
    }
}

/// The open turn's agent messages with their links, and its tool calls with the address of each
/// location naming a text file, `lookup` asked once for each file. Resolving stops at `until`, keeping what resolved by then, so a
/// caller that spent part of its deadline setting up a lookup passes what is left of it.
pub async fn link_turn<L: FileLookup + Send>(
    entries: &[TranscriptEntry],
    lookup: &mut L,
    until: Instant,
) -> Vec<Linked> {
    let mut linked = Vec::new();
    let mut lookup = Once::new(lookup);
    let resolving = link_into(open_turn(entries), &mut lookup, &mut linked);
    if tokio::time::timeout_at(until, resolving).await.is_err() {
        tracing::warn!("file links not resolved in time");
    }
    linked.retain(Linked::gained_any);
    linked
}

/// What links kept from earlier turns give the entries of a transcript folded again, whose ids
/// need not be the ones the links were found under. The latest kept for an entry wins.
#[must_use]
pub fn relinked(entries: &[TranscriptEntry], kept: &[Linked]) -> Vec<(EntryId, EntryBody)> {
    let mut seen = Seen::default();
    entries
        .iter()
        .filter_map(|entry| {
            let nth = seen.nth(entry);
            let body = kept
                .iter()
                .rev()
                .find_map(|linked| linked.applied(entry, nth))?;
            Some((entry.id, body))
        })
        .collect()
}

/// How many agent messages of each turn have held each text so far.
#[derive(Default)]
struct Seen(HashMap<(TurnIndex, String), usize>);

impl Seen {
    /// Which of its turn's agent messages holding its text `entry` is, `None` for anything else.
    fn nth(&mut self, entry: &TranscriptEntry) -> Option<usize> {
        if !matches!(entry.body, EntryBody::AgentMessage(_)) {
            return None;
        }
        let count = self.0.entry((entry.turn, entry.body.text()?)).or_default();
        *count += 1;
        Some(*count - 1)
    }
}

/// Whether [`link_turn`] has anything to ask a lookup, so a backend can skip what a lookup costs
/// to set up.
#[must_use]
pub fn turn_names_files(entries: &[TranscriptEntry]) -> bool {
    open_turn(entries).iter().any(|entry| match &entry.body {
        EntryBody::AgentMessage(_) => {
            message_links(&entry.body).is_empty()
                && entry
                    .body
                    .text()
                    .is_some_and(|text| !candidates(&text).is_empty())
        }
        EntryBody::ToolCallUpdate(call) => call
            .locations
            .value()
            .is_some_and(|locations| locations.iter().any(|at| location_uri(at).is_none())),
        _ => false,
    })
}

/// The entries after the last turn that ended.
#[must_use]
pub fn open_turn(entries: &[TranscriptEntry]) -> &[TranscriptEntry] {
    let first = entries
        .iter()
        .rposition(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
        .map_or(0, |ended| ended + 1);
    &entries[first..]
}

/// Each entry's [`Linked`] is pushed before it is resolved and filled in place, so a deadline
/// that cuts resolving short keeps what resolved before it.
async fn link_into<L: FileLookup + Send>(
    entries: &[TranscriptEntry],
    lookup: &mut L,
    out: &mut Vec<Linked>,
) {
    let mut seen = Seen::default();
    for entry in entries {
        let nth = seen.nth(entry);
        match &entry.body {
            EntryBody::AgentMessage(_) => link_message(entry, nth, lookup, out).await,
            EntryBody::ToolCallUpdate(call) => link_call(entry, call, lookup, out).await,
            _ => {}
        }
    }
}

async fn link_message<L: FileLookup + Send>(
    entry: &TranscriptEntry,
    nth: Option<usize>,
    lookup: &mut L,
    out: &mut Vec<Linked>,
) {
    if !message_links(&entry.body).is_empty() {
        return;
    }
    let (Some(text), Some(nth)) = (entry.body.text(), nth) else {
        return;
    };
    let found = candidates(&text);
    out.push(Linked {
        entry: entry.id,
        turn: entry.turn,
        gained: Gained::Links {
            text,
            nth,
            links: Vec::new(),
        },
    });
    if let Some(Linked {
        gained: Gained::Links { links, .. },
        ..
    }) = out.last_mut()
    {
        links_into(found, lookup, links).await;
    }
}

/// A location links only a text file, since a `uniji://media/` address resolves only through a
/// message's link.
async fn link_call<L: FileLookup + Send>(
    entry: &TranscriptEntry,
    call: &v2::ToolCallUpdate,
    lookup: &mut L,
    out: &mut Vec<Linked>,
) {
    let Some(read) = call.locations.value() else {
        return;
    };
    out.push(Linked {
        entry: entry.id,
        turn: entry.turn,
        gained: Gained::Locations {
            call: call.tool_call_id.clone(),
            read: read.clone(),
            linked: read.clone(),
        },
    });
    let Some(Linked {
        gained: Gained::Locations { linked, .. },
        ..
    }) = out.last_mut()
    else {
        return;
    };
    for location in linked {
        if location_uri(location).is_some() {
            continue;
        }
        let Some(path) = location.path.0.to_str() else {
            continue;
        };
        if let Some(found) = lookup.file(path).await
            && found.is_text()
        {
            set_location_uri(location, &file_uri(&found.path));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::time::Duration;

    use uniji_protocol::entry::TurnEndBody;
    use uniji_protocol::prompt::media_uri;

    use super::super::{Found, host_media_id};
    use super::*;

    struct Fake {
        files: HashMap<&'static str, (&'static str, &'static str)>,
        stalls_on: Option<&'static str>,
    }

    impl FileLookup for Fake {
        async fn file(&mut self, path: &str) -> Option<Found> {
            if self.stalls_on == Some(path) {
                std::future::pending::<()>().await;
            }
            self.files
                .get(path)
                .map(|(at, mime_type)| Found::at(*at, *mime_type))
        }
    }

    fn fake(files: &[(&'static str, &'static str, &'static str)]) -> Fake {
        Fake {
            files: files
                .iter()
                .map(|(path, at, mime_type)| (*path, (*at, *mime_type)))
                .collect(),
            stalls_on: None,
        }
    }

    async fn linked_in(entries: &[TranscriptEntry], mut lookup: Fake) -> Vec<Linked> {
        let deadline = Instant::now() + Duration::from_secs(1);
        link_turn(entries, &mut lookup, deadline).await
    }

    fn entry(id: EntryId, body: EntryBody) -> TranscriptEntry {
        entry_in(0, id, body)
    }

    fn entry_in(turn: TurnIndex, id: EntryId, body: EntryBody) -> TranscriptEntry {
        TranscriptEntry {
            id,
            turn,
            recorded_at: 0,
            updated_at: 0,
            body,
        }
    }

    fn message(text: &str) -> EntryBody {
        EntryBody::AgentMessage(v2::AgentMessage::new("m").content(vec![text.into()]))
    }

    fn turn_end() -> EntryBody {
        EntryBody::TurnEnd(TurnEndBody {
            stop_reason: "end_turn".into(),
        })
    }

    fn call_at(path: &str) -> EntryBody {
        call_as("c1", path)
    }

    fn call_as(id: &str, path: &str) -> EntryBody {
        EntryBody::ToolCallUpdate(
            v2::ToolCallUpdate::new(id.to_string())
                .locations(vec![v2::ToolCallLocation::new(PathBuf::from(path))]),
        )
    }

    #[tokio::test]
    async fn only_the_open_turns_messages_are_linked() {
        let entries = [
            entry(1, message("`a.md`")),
            entry(2, turn_end()),
            entry(3, message("`a.md` and `shot.png`")),
        ];
        let lookup = fake(&[
            ("a.md", "/w/a.md", "text/markdown"),
            ("shot.png", "/w/shot.png", "image/png"),
        ]);

        let linked = linked_in(&entries, lookup).await;

        assert_eq!(linked.len(), 1);
        assert_eq!(linked[0].entry, 3);
        let body = linked[0].applies_to(&entries[2]).expect("applies");
        let uris: Vec<_> = message_links(&body)
            .into_iter()
            .map(|link| (link.uri, link.mime_type))
            .collect();
        assert_eq!(
            uris,
            [
                (file_uri(&PathBuf::from("/w/a.md")), None),
                (
                    media_uri(&host_media_id(&PathBuf::from("/w/shot.png"))),
                    Some("image/png".to_string())
                ),
            ]
        );
    }

    #[tokio::test]
    async fn a_location_links_only_a_text_file() {
        let entries = [entry(1, call_at("/w/a.rs")), entry(2, call_at("/w/b.png"))];
        let lookup = fake(&[
            ("/w/a.rs", "/w/a.rs", "text/plain"),
            ("/w/b.png", "/w/b.png", "image/png"),
        ]);

        let linked = linked_in(&entries, lookup).await;

        assert_eq!(linked.len(), 1);
        let body = linked[0].applies_to(&entries[0]).expect("applies");
        let EntryBody::ToolCallUpdate(call) = &body else {
            panic!("a call");
        };
        let locations = call.locations.value().expect("locations");
        assert_eq!(
            location_uri(&locations[0]),
            Some(file_uri(&PathBuf::from("/w/a.rs")).as_str())
        );
    }

    #[test]
    fn a_turn_names_files_only_through_a_candidate_or_an_unaddressed_location() {
        let plain = [entry(1, message("no paths here")), entry(2, turn_end())];
        assert!(!turn_names_files(&plain));
        assert!(turn_names_files(&[entry(1, message("`a.md`"))]));
        assert!(turn_names_files(&[entry(1, call_at("/w/a.rs"))]));
        assert!(!turn_names_files(&[
            entry(1, message("`a.md`")),
            entry(2, turn_end())
        ]));
    }

    #[tokio::test]
    async fn a_body_whose_text_changed_since_it_was_read_takes_no_links() {
        let entries = [entry(1, message("`a.md`"))];
        let lookup = fake(&[("a.md", "/w/a.md", "text/markdown")]);

        let linked = linked_in(&entries, lookup).await;

        assert!(linked[0].applies_to(&entry(1, message("`a.md`"))).is_some());
        assert_eq!(
            linked[0].applies_to(&entry(1, message("`a.md` more"))),
            None
        );
    }

    #[tokio::test]
    async fn a_body_rewritten_around_the_same_text_keeps_its_links() {
        let entries = [entry(1, message("`a.md`"))];
        let lookup = fake(&[("a.md", "/w/a.md", "text/markdown")]);
        let linked = linked_in(&entries, lookup).await;
        let rewritten = EntryBody::AgentMessage(v2::AgentMessage::new("m").content(vec![
            "`a.md`".into(),
            v2::ContentBlock::ResourceLink(
                v2::ResourceLink::new("shot.png", "file:///w/shot.png").size(10),
            ),
        ]));

        let body = linked[0]
            .applies_to(&entry(1, rewritten))
            .expect("still applies");

        assert_eq!(message_links(&body).len(), 1);
        assert_eq!(
            linked[0].applies_to(&entry(1, body)),
            None,
            "links are set once"
        );
    }

    #[tokio::test]
    async fn links_apply_again_to_the_same_entry_under_another_turn_number() {
        let entries = [entry(1, message("`a.md`"))];
        let lookup = fake(&[("a.md", "/w/a.md", "text/markdown")]);
        let linked = linked_in(&entries, lookup).await;
        let mut renumbered = entry(1, message("`a.md`"));
        renumbered.turn += 1;

        assert_eq!(linked[0].applies_to(&renumbered), None);
        let body = linked[0].applies_again(&renumbered).expect("applies");
        assert_eq!(message_links(&body).len(), 1);
    }

    #[tokio::test]
    async fn kept_links_reach_a_refolded_entry_still_holding_the_text_they_were_found_in() {
        let entries = [entry(1, message("`a.md`")), entry(2, call_at("/w/a.rs"))];
        let lookup = fake(&[
            ("a.md", "/w/a.md", "text/markdown"),
            ("/w/a.rs", "/w/a.rs", "text/plain"),
        ]);
        let linked = linked_in(&entries, lookup).await;
        let kept: Vec<Linked> =
            serde_json::from_value(serde_json::to_value(&linked).expect("serializes"))
                .expect("reads back");
        let refolded = [
            entry(7, message("unrelated")),
            entry(8, message("`a.md`")),
            entry(9, call_at("/w/a.rs")),
        ];

        let relinked = relinked(&refolded, &kept);

        assert_eq!(
            relinked.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            [8, 9]
        );
        assert_eq!(message_links(&relinked[0].1).len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_lookup_that_stalls_past_the_deadline_links_nothing() {
        let entries = [entry(1, message("`a.md`"))];
        let mut lookup = fake(&[("a.md", "/w/a.md", "text/markdown")]);
        lookup.stalls_on = Some("a.md");

        let linked = link_turn(
            &entries,
            &mut lookup,
            Instant::now() + Duration::from_secs(1),
        )
        .await;

        assert_eq!(linked, []);
    }

    #[tokio::test]
    async fn kept_links_reach_no_entry_of_another_turn_or_call_holding_the_same_text() {
        let entries = [entry(1, message("`a.md`")), entry(2, call_at("/w/a.rs"))];
        let lookup = fake(&[
            ("a.md", "/w/a.md", "text/markdown"),
            ("/w/a.rs", "/w/a.rs", "text/plain"),
        ]);
        let kept = linked_in(&entries, lookup).await;
        let refolded = [
            entry_in(1, 7, message("`a.md`")),
            entry_in(1, 8, call_at("/w/a.rs")),
            entry(9, call_as("c2", "/w/a.rs")),
        ];

        assert_eq!(relinked(&refolded, &kept), []);
    }

    #[tokio::test(start_paused = true)]
    async fn a_deadline_keeps_the_links_resolved_before_it() {
        let entries = [entry(1, message("`a.md` then `b.md`"))];
        let mut lookup = fake(&[
            ("a.md", "/w/a.md", "text/markdown"),
            ("b.md", "/w/b.md", "text/markdown"),
        ]);
        lookup.stalls_on = Some("b.md");

        let linked = link_turn(
            &entries,
            &mut lookup,
            Instant::now() + Duration::from_secs(1),
        )
        .await;

        let body = linked[0].applies_to(&entries[0]).expect("applies");
        let uris: Vec<_> = message_links(&body)
            .into_iter()
            .map(|link| link.uri)
            .collect();
        assert_eq!(uris, [file_uri(&PathBuf::from("/w/a.md"))]);
    }

    #[tokio::test(start_paused = true)]
    async fn kept_links_reach_only_the_message_they_were_found_in_among_identical_ones() {
        let entries = [
            entry(1, message("`a.md` then `b.md`")),
            entry(2, message("`a.md` then `b.md`")),
        ];
        let mut lookup = fake(&[
            ("a.md", "/w/a.md", "text/markdown"),
            ("b.md", "/w/b.md", "text/markdown"),
        ]);
        lookup.stalls_on = Some("b.md");
        let kept = link_turn(
            &entries,
            &mut lookup,
            Instant::now() + Duration::from_secs(1),
        )
        .await;
        let refolded = [
            entry(7, message("`a.md` then `b.md`")),
            entry(8, message("`a.md` then `b.md`")),
        ];

        let relinked = relinked(&refolded, &kept);

        assert_eq!(relinked.iter().map(|(id, _)| *id).collect::<Vec<_>>(), [7]);
    }

    #[tokio::test]
    async fn the_latest_kept_links_for_an_entry_win() {
        let entries = [entry(1, message("`a.md`"))];
        let earlier = linked_in(&entries, fake(&[("a.md", "/w/old/a.md", "text/markdown")])).await;
        let later = linked_in(&entries, fake(&[("a.md", "/w/new/a.md", "text/markdown")])).await;
        let kept = [earlier, later].concat();

        let relinked = relinked(&entries, &kept);

        let uris: Vec<_> = message_links(&relinked[0].1)
            .into_iter()
            .map(|link| link.uri)
            .collect();
        assert_eq!(uris, [file_uri(&PathBuf::from("/w/new/a.md"))]);
    }
}
