//! Slicing a transcript into the pages `session/open` and `_sh.uniji/session/page` answer.

use uniji_protocol::entry::EntryId;
use uniji_protocol::entry::TranscriptEntry;
use uniji_protocol::envelope::RpcError;

/// A run of entries and the marker to read the run before it.
#[derive(Debug, Clone, PartialEq)]
pub struct Page {
    /// The run, oldest first.
    pub entries: Vec<TranscriptEntry>,
    /// `None` once `entries` reaches the transcript's head.
    pub earlier: Option<EntryId>,
}

/// The newest `limit` entries, or the whole transcript when `limit` is `None`.
#[must_use]
pub fn newest(transcript: &[TranscriptEntry], limit: Option<u32>) -> Page {
    match limit {
        Some(limit) => tail(transcript, limit),
        None => Page {
            entries: transcript.to_vec(),
            earlier: None,
        },
    }
}

/// The newest `limit` entries whose id is below `before`.
///
/// Keyed on the id rather than a position, so a marker still reads the right
/// page after the entry it names was cut by a rewind.
#[must_use]
pub fn before(transcript: &[TranscriptEntry], before: EntryId, limit: u32) -> Page {
    let end = transcript.partition_point(|entry| entry.id < before);
    tail(&transcript[..end], limit)
}

/// A `limit` of 0 asks for a page that can hold nothing.
///
/// # Errors
///
/// `INVALID_PARAMS` on a `limit` of 0.
pub fn refuse_empty(limit: Option<u32>) -> Result<(), RpcError> {
    match limit {
        Some(0) => Err(RpcError::invalid_params("limit must be at least 1")),
        _ => Ok(()),
    }
}

fn tail(transcript: &[TranscriptEntry], limit: u32) -> Page {
    let start = transcript
        .len()
        .saturating_sub(usize::try_from(limit).unwrap_or(usize::MAX));
    let entries = transcript[start..].to_vec();
    let earlier = (start > 0)
        .then(|| entries.first().map(|entry| entry.id))
        .flatten();
    Page { entries, earlier }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniji_protocol::entry::{EntryBody, v2};

    fn transcript(ids: std::ops::RangeInclusive<EntryId>) -> Vec<TranscriptEntry> {
        ids.map(|id| TranscriptEntry {
            id,
            turn: 0,
            recorded_at: 0,
            updated_at: 0,
            body: EntryBody::AgentMessage(
                v2::AgentMessage::new(format!("m{id}"))
                    .content(vec![v2::ContentBlock::from(format!("entry {id}"))]),
            ),
        })
        .collect()
    }

    fn ids(page: &Page) -> Vec<EntryId> {
        page.entries.iter().map(|entry| entry.id).collect()
    }

    #[test]
    fn without_a_limit_the_whole_transcript_has_nothing_earlier() {
        let page = newest(&transcript(1..=5), None);

        assert_eq!(ids(&page), vec![1, 2, 3, 4, 5]);
        assert_eq!(page.earlier, None);
    }

    #[test]
    fn a_limit_answers_the_newest_entries_and_marks_the_first() {
        let page = newest(&transcript(1..=5), Some(2));

        assert_eq!(ids(&page), vec![4, 5]);
        assert_eq!(page.earlier, Some(4));
    }

    #[test]
    fn a_limit_covering_the_transcript_has_nothing_earlier() {
        assert_eq!(newest(&transcript(1..=5), Some(5)).earlier, None);
        assert_eq!(newest(&transcript(1..=5), Some(9)).earlier, None);
    }

    #[test]
    fn pages_walk_back_to_the_head() {
        let held = transcript(1..=5);
        let mut page = newest(&held, Some(2));
        let mut read = ids(&page);
        while let Some(marker) = page.earlier {
            page = before(&held, marker, 2);
            read.splice(0..0, ids(&page));
        }

        assert_eq!(read, vec![1, 2, 3, 4, 5]);
    }

    #[test]
    fn a_marker_whose_entry_was_cut_still_reads_the_entries_below_it() {
        let mut held = transcript(1..=6);
        held.retain(|entry| entry.id != 4);

        let page = before(&held, 4, 2);

        assert_eq!(ids(&page), vec![2, 3]);
        assert_eq!(page.earlier, Some(2));
    }

    #[test]
    fn a_marker_at_the_head_reads_nothing() {
        let page = before(&transcript(1..=3), 1, 5);

        assert_eq!(ids(&page), Vec::<EntryId>::new());
        assert_eq!(page.earlier, None);
    }
}
