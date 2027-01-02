//! The external links a translator writes on its messages, by the built-in [`Linkifiers`] alone.
//!
//! The protocol specification's *External links* page states the rules.

use std::ops::Range;

use uniji_protocol::entry::{EntryBody, EntryId, TranscriptEntry};
use uniji_protocol::external_link::{message_external_links, set_message_external_links};
use uniji_protocol::file_link::message_links;
use uniji_protocol::session_mention::message_mentions;

use crate::file_links::open_turn;
use crate::linkifiers::Linkifiers;
use crate::sink::TranscriptSink;
use crate::transcript::Sink;

/// A prompt as it is recorded, with its external links. One another session sent carries none.
#[must_use]
pub fn marked(body: EntryBody) -> EntryBody {
    marks(&body).unwrap_or(body)
}

/// Marks the replies of `sink`'s open turn. It runs last before the turn's end is recorded, so
/// that what a file link holds is left to it.
pub async fn mark_open_turn<X: Send>(sink: &Sink<'_, X>) {
    let marks = open_turn_marks(sink.transcript.lock().await.entries());
    for (entry, body) in marks {
        sink.update(entry, body).await;
    }
}

/// The replies of the turn `entries` ends on that gain external links, with them. None once that
/// turn has ended.
#[must_use]
pub fn open_turn_marks(entries: &[TranscriptEntry]) -> Vec<(EntryId, EntryBody)> {
    open_turn(entries)
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::AgentMessage(_)))
        .filter_map(|entry| Some((entry.id, marks(&entry.body)?)))
        .collect()
}

/// `None` when `body` gains nothing: it has its links already, or its text names nothing a rule knows.
fn marks(body: &EntryBody) -> Option<EntryBody> {
    if !matches!(body, EntryBody::UserMessage(_) | EntryBody::AgentMessage(_))
        || !message_external_links(body).is_empty()
    {
        return None;
    }
    let links = Linkifiers::built_in().links(&body.text()?, &claimed(body));
    if links.is_empty() {
        return None;
    }
    let mut marked = body.clone();
    set_message_external_links(&mut marked, &links);
    Some(marked)
}

fn claimed(body: &EntryBody) -> Vec<Range<usize>> {
    let links = message_links(body)
        .into_iter()
        .map(|link| (link.start, link.end));
    let mentions = message_mentions(body)
        .into_iter()
        .map(|mention| (mention.start, mention.end));
    links
        .chain(mentions)
        .map(|(start, end)| start as usize..end as usize)
        .collect()
}

#[cfg(test)]
mod tests {
    use tokio::sync::{Mutex, broadcast};
    use uniji_protocol::entry::v2;
    use uniji_protocol::file_link::{FileLink, set_message_links};

    use super::*;
    use crate::transcript::{END_TURN, Transcript, end_turn};

    const RUN: &str = "https://github.com/acme/app/actions/runs/42";
    const ISSUE: &str = "https://github.com/acme/app/issues/7";

    fn labels(body: &EntryBody) -> Vec<String> {
        message_external_links(body)
            .into_iter()
            .map(|link| link.label)
            .collect()
    }

    fn reply(text: &str) -> EntryBody {
        EntryBody::AgentMessage(v2::AgentMessage::new("m").content(vec![text.into()]))
    }

    fn prompt(text: &str, sender: Option<&str>) -> EntryBody {
        let message = v2::UserMessage::new("m").content(vec![text.into()]);
        EntryBody::prompt(message, sender.map(Into::into))
    }

    #[test]
    fn a_prompt_is_marked_unless_another_session_sent_it() {
        assert_eq!(labels(&marked(prompt(ISSUE, None))), ["app#7"]);
        let sent = prompt(ISSUE, Some("s2"));
        assert_eq!(marked(sent.clone()), sent);
    }

    #[test]
    fn a_span_a_file_link_holds_gains_no_external_link() {
        let mut body = reply(&format!("{ISSUE} and {RUN}"));
        let held = FileLink {
            start: 0,
            end: u32::try_from(ISSUE.len()).expect("fits"),
            uri: "uniji://file/w/a.md".into(),
            mime_type: None,
            line: None,
            heading: None,
        };
        set_message_links(&mut body, std::slice::from_ref(&held));

        let body = marked(body);

        assert_eq!(labels(&body), ["app · run"]);
        assert_eq!(message_links(&body), [held]);
    }

    #[tokio::test]
    async fn only_the_open_turns_replies_are_marked() {
        let transcript = Mutex::new(Transcript::<()>::default());
        let (events, _) = broadcast::channel(16);
        let sink = Sink::now("s", &transcript, &events);
        sink.record(|_| reply(RUN)).await;
        end_turn(&sink, END_TURN.into(), false).await;
        sink.record(|_| reply("no address")).await;
        sink.record(|_| reply(RUN)).await;
        let thought = v2::AgentThought::new("t").content(vec![RUN.into()]);
        sink.record(|_| EntryBody::AgentThought(thought)).await;

        mark_open_turn(&sink).await;

        let held = transcript.lock().await;
        let read: Vec<_> = held
            .entries()
            .iter()
            .map(|entry| labels(&entry.body))
            .collect();
        let none = Vec::<String>::new();
        let run = vec!["app · run".to_string()];
        assert_eq!(read, [none.clone(), none.clone(), none.clone(), run, none]);
        assert_eq!(open_turn_marks(held.entries()), []);
    }
}
