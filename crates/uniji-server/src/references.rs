//! What `_sh.uniji/session/references` answers by the same rule whichever backend holds the
//! transcript: which things its messages name, and one entry for each. The protocol
//! specification's *Session references* page states the rules.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::ops::Range;
use std::path::{Path, PathBuf};

use sha2::{Digest as _, Sha256};
use uniji_protocol::entry::{EntryBody, EntryId, MediaMeta, TranscriptEntry, v2};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::external_link::message_external_links;
use uniji_protocol::file_link::{FileLink, message_links};
use uniji_protocol::meta::{self, key};
use uniji_protocol::prompt::{file_path, media_id};
use uniji_protocol::session::{
    Reference, ReferenceKind, SessionReferencesRequest, SessionReferencesResponse,
};
use uniji_protocol::session_mention::message_mentions;

use crate::file_links::host_media_path;
use crate::linkifiers::Linkifiers;

/// The most entries one answer lists, unless what a person was handed or a plugin brought passes
/// it alone.
pub const MAX_REFERENCES: usize = 500;

/// A session's references, before a client's request is answered from them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Listed {
    /// One per thing, the last named first.
    pub references: Vec<Reference>,
    /// The oldest mentions were left out.
    pub truncated: bool,
}

/// Whether the list reads an entry of this kind: a prompt or an agent's message.
#[must_use]
pub fn is_read(body: &EntryBody) -> bool {
    matches!(body, EntryBody::UserMessage(_) | EntryBody::AgentMessage(_))
}

/// What `messages`, in the transcript's order, name or hold, and what `contributed` adds.
/// `growing` is the message an agent is still writing, whose last address may be cut short.
///
/// A `session` reference is labelled with its id: only the caller knows titles.
#[must_use]
pub fn list(
    messages: &[TranscriptEntry],
    growing: Option<EntryId>,
    contributed: Vec<Reference>,
) -> Listed {
    let mut named = Mentioned::default();
    for message in messages {
        named.read(message, growing == Some(message.id));
    }
    let contributed: Vec<Reference> = contributed
        .into_iter()
        .map(|entry| named.absorbed_by(entry))
        .collect();
    listed(contributed, named.into_references())
}

/// Answers `params` from `listed`: the list, or whether an earlier answer is out of date.
///
/// # Errors
///
/// When the list cannot be written as JSON.
pub fn answer(
    params: &SessionReferencesRequest,
    listed: Listed,
) -> Result<SessionReferencesResponse, RpcError> {
    let read = serde_json::to_vec(&(&listed.references, listed.truncated))
        .map_err(|error| RpcError::internal_error(format!("reading the references: {error}")))?;
    let mut answer = SessionReferencesResponse::default();
    answer.revision = data_encoding::HEXLOWER.encode(&Sha256::digest(read));
    if let Some(held) = &params.check {
        answer.outdated = Some(*held != answer.revision);
    } else {
        answer.references = Some(listed.references);
        answer.truncated = listed.truncated;
    }
    Ok(answer)
}

fn listed(contributed: Vec<Reference>, mentioned: Vec<Reference>) -> Listed {
    let (kept, mut mentions): (Vec<_>, Vec<_>) = mentioned
        .into_iter()
        .partition(|entry| entry.kind == ReferenceKind::AttachedFile);
    let room = MAX_REFERENCES.saturating_sub(contributed.len() + kept.len());
    let truncated = mentions.len() > room;
    mentions.truncate(room);
    let mut references: Vec<Reference> = contributed
        .into_iter()
        .chain(kept)
        .chain(mentions)
        .collect();
    references.sort_by_key(|entry| Reverse(last_named(entry)));
    Listed {
        references,
        truncated,
    }
}

fn last_named(entry: &Reference) -> (Option<u64>, Option<EntryId>) {
    (entry.at, entry.entry_id)
}

/// What makes two mentions one thing.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Thing {
    Address(String),
    File(PathBuf),
    Media(String),
    Session(String),
}

impl Thing {
    fn file(uri: &str, copied_from: Option<PathBuf>) -> (Self, Option<PathBuf>) {
        let path = copied_from
            .or_else(|| file_path(uri))
            .or_else(|| media_id(uri).and_then(host_media_path));
        let thing = path
            .clone()
            .map_or_else(|| Self::Media(uri.to_string()), Self::File);
        (thing, path)
    }

    fn address(url: &str) -> Option<Self> {
        let (scheme, rest) = url.split_once("://")?;
        let rest = rest.split('#').next().unwrap_or(rest);
        let (authority, path) = rest.split_at(rest.find(['/', '?']).unwrap_or(rest.len()));
        let root = if path.starts_with('/') { "" } else { "/" };
        Some(Self::Address(format!(
            "{}://{}{root}{path}",
            scheme.to_ascii_lowercase(),
            authority.to_ascii_lowercase()
        )))
    }
}

/// The host of `url` and its port, without the credentials an address may carry. `None` when what
/// stands for the port is no number: a password that holds a `/` or a `#` reads as one.
fn host(url: &str) -> Option<String> {
    let (_, rest) = url.split_once("://")?;
    let authority = rest.split(['/', '?', '#']).next()?;
    let host = authority.rsplit('@').next()?;
    let after_name = host.rsplit_once(']').map_or(host, |(_, after)| after);
    let port = after_name.rsplit_once(':').map_or("", |(_, port)| port);
    let reads = !host.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit());
    reads.then(|| host.to_ascii_lowercase())
}

struct Mention {
    /// Its message's place in the transcript, and its own in the message.
    place: (usize, usize),
    reference: Reference,
    /// A contributed entry stands for it.
    absorbed: bool,
}

#[derive(Default)]
struct Mentioned {
    read: usize,
    things: HashMap<Thing, Mention>,
}

impl Mentioned {
    fn read(&mut self, message: &TranscriptEntry, growing: bool) {
        self.read += 1;
        if !is_read(&message.body) {
            return;
        }
        let mut claimed = Vec::new();
        for link in message_links(&message.body) {
            claimed.extend(span(link.start, link.end));
            self.file(message, link);
        }
        for mention in message_mentions(&message.body) {
            claimed.extend(span(mention.start, mention.end));
            let mut reference = Reference::new(ReferenceKind::Session, mention.session_id.clone());
            reference.session_id = Some(mention.session_id.clone());
            let thing = Thing::Session(mention.session_id);
            self.name(message, mention.start as usize, thing, reference);
        }
        for link in message_external_links(&message.body) {
            claimed.extend(span(link.start, link.end));
            let known = Some((link.label, link.glyph));
            self.address(message, link.start as usize, link.url, known);
        }
        if !growing {
            self.unmarked(message, &claimed);
        }
        self.attached(message);
    }

    fn unmarked(&mut self, message: &TranscriptEntry, claimed: &[Range<usize>]) {
        let Some(text) = message.body.text() else {
            return;
        };
        for address in Linkifiers::built_in().addresses(&text, claimed) {
            let known = address.link.map(|link| (link.label, link.glyph));
            self.address(message, address.start, address.url, known);
        }
    }

    fn address(
        &mut self,
        message: &TranscriptEntry,
        start: usize,
        url: String,
        known: Option<(String, String)>,
    ) {
        let (label, glyph) = match known {
            Some((label, glyph)) => (Some(label), Some(glyph)),
            None => (host(&url), None),
        };
        let (Some(label), Some(thing)) = (label, Thing::address(&url)) else {
            return;
        };
        let mut reference = Reference::new(ReferenceKind::ExternalLink, label);
        reference.glyph = glyph;
        reference.uri = Some(url);
        self.name(message, start, thing, reference);
    }

    fn file(&mut self, message: &TranscriptEntry, link: FileLink) {
        let (thing, path) = Thing::file(&link.uri, None);
        let Some(label) = path.as_deref().and_then(file_name) else {
            return;
        };
        let mut reference = Reference::new(ReferenceKind::File, label);
        reference.uri = Some(link.uri);
        reference.path = path;
        reference.line = link.line;
        reference.mime_type = link.mime_type;
        self.name(message, link.start as usize, thing, reference);
    }

    fn attached(&mut self, message: &TranscriptEntry) {
        let EntryBody::AgentMessage(v2::AgentMessage { content, .. }) = &message.body else {
            return;
        };
        let after_text = message.body.text().map_or(0, |text| text.len());
        for (index, block) in content.value().into_iter().flatten().enumerate() {
            let v2::ContentBlock::ResourceLink(link) = block else {
                continue;
            };
            if media_id(&link.uri).is_none() {
                continue;
            }
            let copied_from =
                meta::get::<MediaMeta>(link.meta.as_ref(), key::MEDIA).and_then(|media| media.path);
            let (thing, path) = Thing::file(&link.uri, copied_from);
            let mut reference = Reference::new(ReferenceKind::AttachedFile, link.name.clone());
            reference.uri = Some(link.uri.clone());
            reference.path = path;
            reference.mime_type = link.mime_type.as_ref().map(ToString::to_string);
            reference.size = link.size;
            self.name(message, after_text + index, thing, reference);
        }
    }

    fn name(
        &mut self,
        message: &TranscriptEntry,
        start: usize,
        thing: Thing,
        mut reference: Reference,
    ) {
        let place = (self.read, start);
        reference.entry_id = Some(message.id);
        reference.at = (message.recorded_at > 0).then_some(message.recorded_at);
        let Some(held) = self.things.get_mut(&thing) else {
            let mention = Mention {
                place,
                reference,
                absorbed: false,
            };
            self.things.insert(thing, mention);
            return;
        };
        let (mut last, earlier) = if place >= held.place {
            (reference, held.reference.clone())
        } else {
            (held.reference.clone(), reference)
        };
        held.place = held.place.max(place);
        if last.kind == ReferenceKind::File && earlier.kind == ReferenceKind::AttachedFile {
            last = Reference {
                entry_id: last.entry_id,
                at: last.at,
                ..earlier
            };
        } else if last.glyph.is_none() && earlier.glyph.is_some() {
            last.label = earlier.label;
            last.glyph = earlier.glyph;
        }
        held.reference = last;
    }

    /// `entry` with the last mention of its address, which it then stands for.
    fn absorbed_by(&mut self, mut entry: Reference) -> Reference {
        let mention = entry
            .uri
            .as_deref()
            .and_then(Thing::address)
            .and_then(|thing| self.things.get_mut(&thing));
        if let Some(mention) = mention {
            mention.absorbed = true;
            if last_named(&mention.reference) > last_named(&entry) {
                entry.entry_id = mention.reference.entry_id;
                entry.at = mention.reference.at;
            }
        }
        entry
    }

    /// The last named first.
    fn into_references(self) -> Vec<Reference> {
        let mut mentions: Vec<Mention> = self
            .things
            .into_values()
            .filter(|mention| !mention.absorbed)
            .collect();
        mentions.sort_by_key(|mention| Reverse(mention.place));
        mentions
            .into_iter()
            .map(|mention| mention.reference)
            .collect()
    }
}

fn span(start: u32, end: u32) -> Option<Range<usize>> {
    Some(usize::try_from(start).ok()?..usize::try_from(end).ok()?)
}

fn file_name(path: &Path) -> Option<String> {
    Some(path.file_name()?.to_string_lossy().into_owned())
}

#[cfg(test)]
#[path = "references/tests.rs"]
mod tests;
