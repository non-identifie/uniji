//! The step a translator takes when a turn ends: its files found, its links written before the
//! end is recorded, and put back whenever the transcript is rebuilt.

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::time::Instant;
use uniji_protocol::entry::{EntryBody, EntryId, TranscriptEntry, TurnIndex};

use super::turn::{Linked, link_turn, open_turn, relinked, turn_names_files};
use super::{DEADLINE, FileLookup};
use crate::sink::TranscriptSink;
use crate::transcript::{Sink, Transcript};

/// Where the links an ending turn gained are written, and remembered for a rebuild.
pub trait Gains {
    /// Writes `linked`, never empty, to the entries still as they were read, and keeps it.
    fn gain(&self, linked: Vec<Linked>) -> impl Future<Output = ()> + Send;
}

/// Links the turn `entries` ends on, before its end is recorded. Setting up `lookup` and asking it
/// share one [`DEADLINE`]; a lookup of `None` links nothing, and says why itself.
pub async fn link_ending<L: FileLookup + Send>(
    entries: &[TranscriptEntry],
    lookup: impl Future<Output = Option<L>> + Send,
    gains: &(impl Gains + Sync),
) {
    if !turn_names_files(entries) {
        return;
    }
    let until = Instant::now() + DEADLINE;
    let mut lookup = match tokio::time::timeout_at(until, lookup).await {
        Ok(Some(lookup)) => lookup,
        Ok(None) => return,
        Err(_) => {
            tracing::warn!("nothing to look files up with in time");
            return;
        }
    };
    let linked = link_turn(entries, &mut lookup, until).await;
    if !linked.is_empty() {
        gains.gain(linked).await;
    }
}

/// What a backend names an entry by, whatever turn a rebuild numbers it in.
pub trait Named {
    /// The name `entry` has, `None` where only its turn and text tell it apart.
    fn name_of(&self, _entry: EntryId) -> Option<String> {
        None
    }
}

impl Named for () {}

/// The links one session's turns gained, oldest first, held apart from the transcript a rebuild
/// empties. A clone shares them.
#[derive(Debug, Clone, Default)]
pub struct KeptLinks(Arc<Mutex<Vec<Kept>>>);

#[derive(Debug, Clone)]
struct Kept {
    name: Option<String>,
    linked: Linked,
}

impl KeptLinks {
    /// Links the open turn of `sink`'s transcript and keeps what it gained: [`link_ending`].
    pub async fn link<X: Named + Send, L: FileLookup + Send>(
        &self,
        sink: &Sink<'_, X>,
        lookup: impl Future<Output = Option<L>> + Send,
    ) {
        let entries = {
            let held = sink.transcript.lock().await;
            if !held.turn_open() {
                return;
            }
            open_turn(held.entries()).to_vec()
        };
        if let Some(open) = entries.last() {
            self.forget_from(open.turn);
        }
        link_ending(&entries, lookup, &Keeping { kept: self, sink }).await;
    }

    /// Gives a transcript folded again the links its entries had.
    pub async fn restore<X: Named + Send>(&self, sink: &Sink<'_, X>) {
        let kept = self.held().clone();
        if kept.is_empty() {
            return;
        }
        let regained = regained(&*sink.transcript.lock().await, kept);
        for (entry, body) in regained {
            sink.update(entry, body).await;
        }
    }

    /// A turn about to be linked is the newest, so what is kept from its number on is of turns a
    /// rewind cut.
    fn forget_from(&self, turn: TurnIndex) {
        self.held()
            .retain(|kept| kept.name.is_some() || kept.linked.turn() < turn);
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Vec<Kept>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

struct Keeping<'a, X> {
    kept: &'a KeptLinks,
    sink: &'a Sink<'a, X>,
}

impl<X: Named + Send> Gains for Keeping<'_, X> {
    async fn gain(&self, linked: Vec<Linked>) {
        {
            let transcript = self.sink.transcript.lock().await;
            self.kept.held().extend(linked.iter().map(|linked| Kept {
                name: transcript.own.name_of(linked.entry),
                linked: linked.clone(),
            }));
        }
        write_links(self.sink, &linked).await;
    }
}

/// Sets on each entry of `sink` still as it was read the links it gained.
pub async fn write_links(sink: &impl TranscriptSink, linked: &[Linked]) {
    for linked in linked {
        let body = sink
            .find_held(|entry| {
                (entry.id == linked.entry)
                    .then(|| linked.applies_to(entry))
                    .flatten()
            })
            .await;
        if let Some(body) = body {
            sink.update(linked.entry, body).await;
        }
    }
}

fn regained<X: Named>(transcript: &Transcript<X>, kept: Vec<Kept>) -> Vec<(EntryId, EntryBody)> {
    let entries = transcript.entries();
    let (named, placed): (Vec<Kept>, Vec<Kept>) =
        kept.into_iter().partition(|kept| kept.name.is_some());
    let placed: Vec<Linked> = placed.into_iter().map(|kept| kept.linked).collect();
    let mut regained = relinked(entries, &placed);
    if !named.is_empty() {
        regained.extend(entries.iter().filter_map(|entry| {
            let name = transcript.own.name_of(entry.id)?;
            let body = named
                .iter()
                .rev()
                .filter(|kept| kept.name.as_ref() == Some(&name))
                .find_map(|kept| kept.linked.applies_again(entry))?;
            Some((entry.id, body))
        }));
    }
    regained
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tokio::sync::{Mutex as AsyncMutex, broadcast};
    use uniji_protocol::entry::{TurnEndBody, v2};
    use uniji_protocol::file_link::message_links;

    use super::super::Found;
    use super::*;
    use crate::backend::Emitted;
    use crate::transcript::Origin;

    const NONE: [EntryId; 0] = [];

    struct Holding(&'static str);

    impl FileLookup for Holding {
        fn file(&mut self, path: &str) -> impl Future<Output = Option<Found>> + Send {
            let found = (path == self.0).then(|| Found::at(format!("/w/{path}"), "text/plain"));
            std::future::ready(found)
        }
    }

    #[derive(Default)]
    struct Names(HashMap<EntryId, &'static str>);

    impl Named for Names {
        fn name_of(&self, entry: EntryId) -> Option<String> {
            self.0.get(&entry).map(ToString::to_string)
        }
    }

    struct Session<X> {
        transcript: AsyncMutex<Transcript<X>>,
        events: broadcast::Sender<Emitted>,
        kept: KeptLinks,
    }

    impl<X: Named + Default + Send> Session<X> {
        fn new() -> Self {
            Self {
                transcript: AsyncMutex::default(),
                events: broadcast::channel(16).0,
                kept: KeptLinks::default(),
            }
        }

        fn sink(&self) -> Sink<'_, X> {
            Sink {
                session_id: "s",
                transcript: &self.transcript,
                events: &self.events,
                origin: Origin::default(),
            }
        }

        async fn say(&self, text: &str) -> EntryId {
            let message = v2::AgentMessage::new("m").content(vec![text.into()]);
            self.sink()
                .record(|_| EntryBody::AgentMessage(message))
                .await
        }

        async fn end(&self) {
            let end = TurnEndBody {
                stop_reason: "end_turn".into(),
            };
            self.sink().record(|_| EntryBody::TurnEnd(end)).await;
        }

        async fn link(&self, lookup: Holding) {
            self.kept
                .link(&self.sink(), std::future::ready(Some(lookup)))
                .await;
        }

        async fn linked(&self) -> Vec<EntryId> {
            let transcript = self.transcript.lock().await;
            let entries = transcript.entries().iter();
            entries
                .filter(|entry| !message_links(&entry.body).is_empty())
                .map(|entry| entry.id)
                .collect()
        }
    }

    #[tokio::test]
    async fn a_rebuilt_transcript_takes_its_links_back() {
        let session = Session::<()>::new();
        let said = session.say("`a.md`").await;
        session.link(Holding("a.md")).await;
        session.end().await;
        assert_eq!(session.linked().await, [said]);

        session.transcript.lock().await.forget_history();
        let said = session.say("`a.md`").await;
        assert_eq!(session.linked().await, NONE);
        session.kept.restore(&session.sink()).await;

        assert_eq!(session.linked().await, [said]);
    }

    #[tokio::test]
    async fn a_turn_said_again_after_a_cut_takes_none_of_the_cut_turns_links() {
        let session = Session::<()>::new();
        session.say("`a.md`").await;
        session.link(Holding("a.md")).await;
        session.transcript.lock().await.truncate(0);
        session.say("`a.md`").await;
        session.link(Holding("another.md")).await;

        session.kept.restore(&session.sink()).await;

        assert_eq!(session.linked().await, NONE);
    }

    #[tokio::test]
    async fn a_named_entry_takes_its_links_back_in_whatever_turn_it_is_rebuilt() {
        let session = Session::<Names>::new();
        session.say("earlier").await;
        session.end().await;
        let said = session.say("`a.md`").await;
        session.transcript.lock().await.own.0.insert(said, "item");
        session.link(Holding("a.md")).await;

        session.transcript.lock().await.forget_history();
        let other = session.say("`a.md`").await;
        let said = session.say("`a.md`").await;
        session.transcript.lock().await.own.0 = [(other, "other"), (said, "item")].into();
        session.kept.restore(&session.sink()).await;

        assert_eq!(session.linked().await, [said]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_lookup_not_set_up_in_time_ends_the_turn_without_links() {
        let session = Session::<()>::new();
        session.say("`a.md`").await;
        let started = Instant::now();

        session
            .kept
            .link(&session.sink(), std::future::pending::<Option<Holding>>())
            .await;

        assert_eq!(started.elapsed(), DEADLINE);
        assert_eq!(session.linked().await, NONE);
    }
}
