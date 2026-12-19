//! The hub's own `seq` on the topics several servers publish to, `sessions` and `accounts`.
//!
//! Each server counts its topic on its own, so the hub re-mints every sequenced event it
//! forwards on one counter per topic, and a merged snapshot names that counter. While a
//! snapshot of a topic is being gathered, the topic's sequenced events wait, so none overtakes
//! the answer that would claim to reflect it. An event a snapshot already reflects may still
//! follow it: a row travels whole, and events of one topic keep their order, so applying it
//! again changes nothing that a later event does not set right.

use std::collections::{BTreeMap, HashMap};

use serde_json::json;

use uniji_protocol::envelope::Envelope;
use uniji_protocol::meta::key;
use uniji_protocol::notification::SESSION_CHANGED;

/// How many events may wait on a topic's snapshot before the connection is closed, so the
/// client reconnects and reads again rather than the hub holding without bound. A server may
/// announce every session it has as it connects, so this is well past what one person keeps.
const HELD_AT_MOST: usize = 16_384;

/// The events waiting on a snapshot, in order. A session's row travels whole, so a newer one
/// takes the place of the row already waiting.
#[derive(Debug, Default)]
struct Held {
    events: BTreeMap<u64, (usize, Envelope)>,
    /// Where each session's waiting row is in `events`.
    rows: HashMap<(usize, String), u64>,
    arrivals: u64,
}

impl Held {
    fn push(&mut self, server: usize, envelope: Envelope) -> Result<(), Overflow> {
        let row = row_of(&envelope).map(|session| (server, session));
        let replaced = row.as_ref().and_then(|row| self.rows.get(row));
        if let Some(older) = replaced {
            self.events.remove(older);
        } else if self.events.len() >= HELD_AT_MOST {
            return Err(Overflow);
        }
        self.arrivals += 1;
        if let Some(row) = row {
            self.rows.insert(row, self.arrivals);
        }
        self.events.insert(self.arrivals, (server, envelope));
        Ok(())
    }
}

/// The session whose whole row `envelope` carries.
fn row_of(envelope: &Envelope) -> Option<String> {
    let Envelope::Notification {
        method,
        params: Some(params),
    } = envelope
    else {
        return None;
    };
    (method == SESSION_CHANGED)
        .then(|| {
            params
                .pointer("/session/sessionId")?
                .as_str()
                .map(str::to_string)
        })
        .flatten()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Topic {
    Sessions,
    Accounts,
}

impl Topic {
    pub(super) fn named(topic: &str) -> Option<Self> {
        match topic {
            "sessions" => Some(Self::Sessions),
            "accounts" => Some(Self::Accounts),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Sessions => "sessions",
            Self::Accounts => "accounts",
        }
    }
}

/// More events waited on a snapshot than [`HELD_AT_MOST`].
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Overflow;

#[derive(Debug, Default)]
pub(super) struct Sequencer {
    counters: HashMap<Topic, u64>,
    gathering: HashMap<Topic, usize>,
    held: HashMap<Topic, Held>,
}

impl Sequencer {
    /// What to send the client of `server`'s notification now: itself, re-minted when it is
    /// sequenced on a merged topic, or nothing while it waits on a snapshot.
    pub(super) fn arrived(
        &mut self,
        server: usize,
        envelope: Envelope,
    ) -> Result<Option<Envelope>, Overflow> {
        let Some(topic) = sequenced(&envelope) else {
            return Ok(Some(envelope));
        };
        if self.gathering.get(&topic).is_some_and(|open| *open > 0) {
            self.held.entry(topic).or_default().push(server, envelope)?;
            return Ok(None);
        }
        Ok(Some(self.restamped(topic, envelope)))
    }

    fn restamped(&mut self, topic: Topic, mut envelope: Envelope) -> Envelope {
        let counter = self.counters.entry(topic).or_default();
        *counter += 1;
        if let Envelope::Notification {
            params: Some(params),
            ..
        } = &mut envelope
        {
            params["_meta"][key::SEQ] = json!({"seq": *counter, "topic": topic.name()});
        }
        envelope
    }

    /// A snapshot of `topic` is being gathered: its sequenced events wait until [`Self::release`].
    pub(super) fn hold(&mut self, topic: Topic) {
        *self.gathering.entry(topic).or_default() += 1;
    }

    /// The `seq` a merged snapshot of `topic` names: every event sent before it is in it.
    pub(super) fn snapshot(&self, topic: Topic) -> u64 {
        self.counters.get(&topic).copied().unwrap_or_default()
    }

    /// Ends a gathering [`Self::hold`] began; once none is open, what waited goes out, each
    /// with the server it came from.
    pub(super) fn release(&mut self, topic: Topic) -> Vec<(usize, Envelope)> {
        let open = self.gathering.entry(topic).or_default();
        *open = open.saturating_sub(1);
        if *open > 0 {
            return Vec::new();
        }
        self.held
            .remove(&topic)
            .unwrap_or_default()
            .events
            .into_values()
            .map(|(server, envelope)| (server, self.restamped(topic, envelope)))
            .collect()
    }
}

fn sequenced(envelope: &Envelope) -> Option<Topic> {
    let Envelope::Notification {
        params: Some(params),
        ..
    } = envelope
    else {
        return None;
    };
    let stamp = params.get("_meta")?.get(key::SEQ)?;
    stamp.get("seq")?.as_u64()?;
    Topic::named(stamp.get("topic")?.as_str()?)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    fn changed(seq: u64) -> Envelope {
        Envelope::notification(
            "_sh.uniji/session/changed",
            json!({"session": {"sessionId": "s"},
                "_meta": {"sh.uniji/seq": {"seq": seq, "topic": "sessions"}}}),
        )
    }

    fn seq_of(envelope: &Envelope) -> u64 {
        let Envelope::Notification {
            params: Some(params),
            ..
        } = envelope
        else {
            panic!("{envelope:?}");
        };
        params["_meta"]["sh.uniji/seq"]["seq"].as_u64().unwrap()
    }

    #[test]
    fn two_servers_events_take_one_ascending_count() {
        let mut sequencer = Sequencer::default();
        let seqs: Vec<u64> = [(0, 100), (1, 5), (0, 101)]
            .into_iter()
            .map(|(server, seq)| seq_of(&sequencer.arrived(server, changed(seq)).unwrap().unwrap()))
            .collect();
        assert_eq!(seqs, [1, 2, 3]);
    }

    #[test]
    fn an_event_waits_for_the_snapshot_being_gathered_and_follows_it() {
        let mut sequencer = Sequencer::default();
        sequencer.arrived(0, changed(1)).unwrap();
        sequencer.hold(Topic::Sessions);
        assert_eq!(sequencer.arrived(1, changed(4)), Ok(None));
        assert_eq!(sequencer.arrived(0, changed(9)), Ok(None));

        let named = sequencer.snapshot(Topic::Sessions);
        let released = sequencer.release(Topic::Sessions);

        assert_eq!(named, 1);
        assert_eq!(
            released
                .iter()
                .map(|(server, event)| (*server, seq_of(event)))
                .collect::<Vec<_>>(),
            [(1, 2), (0, 3)]
        );
    }

    #[test]
    fn overlapping_snapshots_release_what_waited_after_the_last() {
        let mut sequencer = Sequencer::default();
        sequencer.hold(Topic::Sessions);
        sequencer.hold(Topic::Sessions);
        sequencer.arrived(1, changed(4)).unwrap();

        assert_eq!(sequencer.release(Topic::Sessions), []);
        assert_eq!(sequencer.snapshot(Topic::Sessions), 0);
        assert_eq!(sequencer.release(Topic::Sessions).len(), 1);
    }

    fn row(session: &str, title: &str) -> Envelope {
        Envelope::notification(
            SESSION_CHANGED,
            json!({"session": {"sessionId": session, "title": title},
                "_meta": {"sh.uniji/seq": {"seq": 1, "topic": "sessions"}}}),
        )
    }

    #[test]
    fn only_a_sessions_latest_row_waits_in_the_place_it_came() {
        let mut sequencer = Sequencer::default();
        sequencer.hold(Topic::Sessions);
        for (server, session, title) in [
            (1, "a", "old"),
            (1, "b", "b"),
            (2, "a", "other"),
            (1, "a", "new"),
        ] {
            assert_eq!(sequencer.arrived(server, row(session, title)), Ok(None));
        }
        let released: Vec<_> = sequencer
            .release(Topic::Sessions)
            .iter()
            .map(|(server, envelope)| {
                let Envelope::Notification { params, .. } = envelope else {
                    panic!("{envelope:?}");
                };
                let title = &params.as_ref().unwrap()["session"]["title"];
                (*server, title.as_str().unwrap().to_string())
            })
            .collect();
        assert_eq!(
            released,
            [(1, "b".into()), (2, "other".into()), (1, "new".into())]
        );
    }

    #[test]
    fn a_server_announcing_thousands_of_sessions_twice_over_does_not_overflow() {
        let mut sequencer = Sequencer::default();
        sequencer.hold(Topic::Sessions);
        for _ in 0..4 {
            for session in 0..5000 {
                let arrived = sequencer.arrived(1, row(&session.to_string(), "t"));
                assert_eq!(arrived, Ok(None));
            }
        }
        assert_eq!(sequencer.release(Topic::Sessions).len(), 5000);
    }

    #[test]
    fn a_busy_sessions_replaced_rows_take_no_room() {
        let mut held = Held::default();
        for _ in 0..1000 {
            held.push(1, row("busy", "t")).unwrap();
        }
        assert_eq!(held.events.len(), 1);
    }

    #[test]
    fn a_row_refused_for_want_of_room_is_not_remembered() {
        let mut held = Held::default();
        for session in 0..HELD_AT_MOST {
            held.push(1, row(&session.to_string(), "t")).unwrap();
        }
        assert_eq!(held.push(1, row("late", "t")), Err(Overflow));
        assert_eq!(held.push(1, row("late", "t")), Err(Overflow));
        assert_eq!(held.push(1, row("0", "newer")), Ok(()));
        assert_eq!(held.events.len(), HELD_AT_MOST);
    }

    #[test]
    fn too_many_waiting_events_overflow() {
        let mut sequencer = Sequencer::default();
        sequencer.hold(Topic::Accounts);
        let event = || {
            Envelope::notification(
                "_sh.uniji/account/removed",
                json!({"accountId": "a", "_meta": {"sh.uniji/seq": {"seq": 1, "topic": "accounts"}}}),
            )
        };
        for _ in 0..HELD_AT_MOST {
            assert_eq!(sequencer.arrived(0, event()), Ok(None));
        }
        assert_eq!(sequencer.arrived(0, event()), Err(Overflow));
    }

    #[test]
    fn an_unsequenced_or_session_event_passes_as_it_came() {
        let mut sequencer = Sequencer::default();
        sequencer.hold(Topic::Sessions);
        let live = Envelope::notification("_sh.uniji/session/changed", json!({"session": {}}));
        let own = Envelope::notification(
            "session/update",
            json!({"_meta": {"sh.uniji/seq": {"seq": 42, "topic": "session:s1"}}}),
        );
        assert_eq!(sequencer.arrived(1, live.clone()), Ok(Some(live)));
        assert_eq!(sequencer.arrived(1, own.clone()), Ok(Some(own)));
    }
}
