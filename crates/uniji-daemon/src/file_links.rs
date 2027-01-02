//! The links a turn's text carries to files, wikilinks and vaults, and its references to other
//! systems, marked before the turn ends.

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::OnceCell;
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::{
    entry::EntryId,
    external_link::{ExternalLink, message_external_links, set_message_external_links},
    file_link::{FileLink, location_uri, message_links, set_location_uri, set_message_links},
    prompt::file_uri,
    session_mention::{SessionMention, message_mentions, set_message_mentions},
};

use crate::session_file::{Transcript, amend_entry};
use crate::state::SharedState;
pub(crate) use uniji_server::file_links::DEADLINE;
use uniji_server::file_links::{
    FileLookup, Found, candidates, joined_path, links_among, markdown_file_links,
    sniff::media_type_of,
};

use crate::external_links::{self, Unmarked};
use crate::{session_mentions, vault};

/// Runs before the `_sh.uniji/turn_end` is recorded. The resolving and the external links after it
/// each have `deadline`, but not the amending: an amendment cancelled mid-persist would change the
/// body in memory and leave the log and the broadcast without it.
pub async fn link_turn(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
    deadline: Duration,
) {
    let mut open = Vec::new();
    let mut resolved = Vec::new();
    let resolving = async {
        open = open_entries(transcript).await;
        resolve_open_entries(state, session_id, &open, &mut resolved).await;
    };
    if tokio::time::timeout(deadline, resolving).await.is_err() {
        tracing::warn!(%session_id, ?deadline, "file links not resolved in time");
    }
    mark_external_links(state, &open, &mut resolved, deadline).await;
    for (entry_id, resolved) in resolved {
        amend_entry(state, session_id, transcript, entry_id, |held| {
            resolved.applied_to(held)
        })
        .await;
    }
}

/// Mentions first: they read no file, so a filesystem that stalls costs only the links.
async fn resolve_open_entries(
    state: &SharedState,
    session_id: &str,
    open: &[(EntryId, EntryBody)],
    out: &mut Vec<(EntryId, Resolved)>,
) {
    if open.is_empty() {
        return;
    }
    out.extend(
        session_mentions::named_in(state, session_id, open)
            .await
            .into_iter()
            .map(|(entry_id, named)| (entry_id, Resolved::from(named))),
    );
    let cwd = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|session| session.cwd.clone());
    let mut resolver = Resolver::new(state, cwd);
    for (entry_id, body) in open {
        let Some(entry) = resolver.resolve_entry(body).await else {
            continue;
        };
        match out.iter_mut().find(|(held, _)| held == entry_id) {
            Some((_, held)) => held.take_links(entry),
            None => out.push((*entry_id, entry)),
        }
    }
}

/// Last, over what the files and the mentions of each message left unclaimed.
async fn mark_external_links(
    state: &SharedState,
    open: &[(EntryId, EntryBody)],
    out: &mut Vec<(EntryId, Resolved)>,
    deadline: Duration,
) {
    let (ids, messages): (Vec<_>, Vec<_>) = open
        .iter()
        .filter(|(_, body)| matches!(body, EntryBody::AgentMessage(_)))
        .filter_map(|(entry_id, body)| {
            let held = out.iter().find(|(held, _)| held == entry_id);
            let claimed = held.map_or_else(Vec::new, |(_, held)| held.spans());
            let text = body.text()?;
            Some((*entry_id, Unmarked { text, claimed }))
        })
        .unzip();
    let texts: Vec<_> = messages
        .iter()
        .map(|message| message.text.clone())
        .collect();
    let found = external_links::found_in(state.hooks.agent_plugins(), messages, deadline).await;
    for ((entry_id, text), found) in ids.into_iter().zip(texts).zip(found) {
        if found.is_empty() {
            continue;
        }
        match out.iter_mut().find(|(held, _)| *held == entry_id) {
            Some((_, Resolved::Message { external, .. })) => *external = found,
            Some((_, Resolved::Call { .. })) => {}
            None => out.push((
                entry_id,
                Resolved::Message {
                    text,
                    links: Vec::new(),
                    mentions: Vec::new(),
                    external: found,
                },
            )),
        }
    }
}

enum Resolved {
    Message {
        text: String,
        links: Vec<FileLink>,
        mentions: Vec<SessionMention>,
        external: Vec<ExternalLink>,
    },
    Call {
        uris: HashMap<PathBuf, String>,
    },
}

impl From<session_mentions::Named> for Resolved {
    fn from(named: session_mentions::Named) -> Self {
        Self::Message {
            text: named.text,
            links: Vec::new(),
            mentions: named.mentions,
            external: Vec::new(),
        }
    }
}

impl Resolved {
    fn take_links(&mut self, other: Self) {
        if let (Self::Message { links, .. }, Self::Message { links: found, .. }) = (self, other) {
            *links = found;
        }
    }

    fn spans(&self) -> Vec<Range<usize>> {
        let Self::Message {
            links, mentions, ..
        } = self
        else {
            return Vec::new();
        };
        let links = links.iter().map(|link| (link.start, link.end));
        let mentions = mentions.iter().map(|named| (named.start, named.end));
        links
            .chain(mentions)
            .map(|(start, end)| start as usize..end as usize)
            .collect()
    }

    fn applied_to(&self, held: &EntryBody) -> Option<EntryBody> {
        match (self, held) {
            (
                Self::Message {
                    text,
                    links,
                    mentions,
                    external,
                },
                EntryBody::AgentMessage(_),
            ) => {
                let unchanged = held.text().as_deref() == Some(text.as_str());
                let marked = !message_links(held).is_empty()
                    || !message_mentions(held).is_empty()
                    || !message_external_links(held).is_empty();
                if !unchanged || marked {
                    return None;
                }
                let mut linked = held.clone();
                set_message_links(&mut linked, links);
                set_message_mentions(&mut linked, mentions);
                set_message_external_links(&mut linked, external);
                Some(linked)
            }
            (Self::Call { uris }, EntryBody::ToolCallUpdate(call)) => {
                let mut locations = call.locations.value()?.clone();
                let mut changed = false;
                for location in &mut locations {
                    if location_uri(location).is_none()
                        && let Some(uri) = uris.get(&location.path.0)
                    {
                        set_location_uri(location, uri);
                        changed = true;
                    }
                }
                changed.then(|| EntryBody::ToolCallUpdate(call.clone().locations(locations)))
            }
            _ => None,
        }
    }
}

async fn open_entries(transcript: &Transcript) -> Vec<(EntryId, EntryBody)> {
    let held = transcript.lock().await;
    let first = held
        .iter()
        .rposition(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
        .map_or(0, |ended| ended + 1);
    held[first..]
        .iter()
        .filter(|entry| {
            matches!(
                entry.body,
                EntryBody::AgentMessage(_) | EntryBody::ToolCallUpdate(_)
            )
        })
        .map(|entry| (entry.id, entry.body.clone()))
        .collect()
}

struct Resolver<'a> {
    state: &'a SharedState,
    cwd: Option<PathBuf>,
    known: HashMap<String, Option<Found>>,
    known_names: HashMap<String, Option<Found>>,
    vault: OnceCell<Option<PathBuf>>,
    rebuilt: HashSet<PathBuf>,
    registered: OnceCell<HashMap<String, PathBuf>>,
}

impl<'a> Resolver<'a> {
    fn new(state: &'a SharedState, cwd: Option<PathBuf>) -> Self {
        Self {
            state,
            cwd,
            known: HashMap::new(),
            known_names: HashMap::new(),
            vault: OnceCell::new(),
            rebuilt: HashSet::new(),
            registered: OnceCell::new(),
        }
    }

    async fn resolve_entry(&mut self, body: &EntryBody) -> Option<Resolved> {
        match body {
            EntryBody::AgentMessage(_) => {
                let text = body.text()?;
                let links = links_among(candidates(&text), self).await;
                (!links.is_empty()).then_some(Resolved::Message {
                    text,
                    links,
                    mentions: Vec::new(),
                    external: Vec::new(),
                })
            }
            EntryBody::ToolCallUpdate(call) => {
                let uris = self.uris_of(call).await;
                (!uris.is_empty()).then_some(Resolved::Call { uris })
            }
            _ => None,
        }
    }

    async fn uris_of(&mut self, call: &v2::ToolCallUpdate) -> HashMap<PathBuf, String> {
        let mut uris = HashMap::new();
        for location in call.locations.value().into_iter().flatten() {
            let requested = location.path.0.to_string_lossy().into_owned();
            if let Some(found) = self.file(&requested).await
                && found.is_text()
            {
                uris.insert(location.path.0.clone(), file_uri(&found.path));
            }
        }
        uris
    }

    async fn canonical_file(&self, path: &str) -> Option<Found> {
        let home = std::env::var_os("HOME").map(PathBuf::from);
        self.readable(&joined_path(path, self.cwd.as_deref(), home.as_deref())?)
            .await
    }

    async fn readable(&self, absolute: &Path) -> Option<Found> {
        let canonical = self.state.roots.file(absolute).await.ok()?;
        let mime_type = media_type_of(&canonical).await.ok()?;
        Some(Found::at(canonical, mime_type))
    }

    async fn wikilink_file(&mut self, target: &str) -> Option<Found> {
        let vault = self.vault().await?;
        let file = with_extension(target.trim_start_matches('/'));
        if file.contains('/') {
            let inside = self.readable(&vault.join(&file)).await?;
            return inside.path.starts_with(&vault).then_some(inside);
        }
        self.by_name(&vault, &file).await
    }

    async fn by_name(&mut self, vault: &Path, name: &str) -> Option<Found> {
        let from = tokio::fs::canonicalize(self.cwd.as_deref()?).await.ok()?;
        let (index, built) = self.state.vaults.index(vault).await;
        if built {
            self.rebuilt.insert(vault.to_path_buf());
        }
        if let Some(found) = self.nearest_readable(&from, index.named(name)).await {
            return Some(found);
        }
        if !self.rebuilt.insert(vault.to_path_buf()) {
            return None;
        }
        let fresh = self.state.vaults.rebuild(vault).await;
        self.nearest_readable(&from, fresh.named(name)).await
    }

    async fn nearest_readable(&self, from: &Path, matches: &[PathBuf]) -> Option<Found> {
        for candidate in vault::by_proximity(from, matches.to_vec()) {
            if let Some(found) = self.readable(&candidate).await {
                return Some(found);
            }
        }
        None
    }

    async fn vault(&self) -> Option<PathBuf> {
        self.vault
            .get_or_init(|| async {
                let cwd = self.cwd.as_deref()?;
                vault::vault_of(&self.state.roots, cwd).await
            })
            .await
            .clone()
    }
}

impl FileLookup for Resolver<'_> {
    async fn file(&mut self, path: &str) -> Option<Found> {
        if let Some(known) = self.known.get(path) {
            return known.clone();
        }
        let resolved = self.canonical_file(path).await;
        self.known.insert(path.to_string(), resolved.clone());
        resolved
    }

    async fn wikilink(&mut self, target: &str) -> Option<Found> {
        if let Some(known) = self.known_names.get(target) {
            return known.clone();
        }
        let resolved = self.wikilink_file(target).await;
        self.known_names
            .insert(target.to_string(), resolved.clone());
        resolved
    }

    async fn vault_file(&mut self, vault: &str, file: &str) -> Option<Found> {
        let registered = self
            .registered
            .get_or_init(|| self.state.vaults.registered(&self.state.roots))
            .await;
        let file = registered.get(vault)?.join(with_extension(file));
        self.file(file.to_str()?).await
    }
}

/// `.md` unless the name already ends in what reads as an extension.
fn with_extension(target: &str) -> String {
    let has_extension = target.rsplit_once('.').is_some_and(|(stem, extension)| {
        let mut chars = extension.chars();
        !stem.is_empty()
            && (1..=10).contains(&extension.len())
            && chars.next().is_some_and(|c| c.is_ascii_alphabetic())
            && chars.all(|c| c.is_ascii_alphanumeric())
    });
    if has_extension {
        target.to_string()
    } else {
        format!("{target}.md")
    }
}

/// The links of a Markdown file as `_sh.uniji/file/fetch` returns it, resolved from the
/// directory the file is in.
pub(crate) async fn links_in_markdown_file(
    state: &SharedState,
    path: &Path,
    text: &str,
    deadline: Duration,
) -> Vec<FileLink> {
    let mut resolver = Resolver::new(state, path.parent().map(Path::to_path_buf));
    markdown_file_links(text, &mut resolver, deadline).await
}

#[cfg(test)]
mod tests {
    mod deadline {
        use uniji_protocol::entry::EntryBody;
        use uniji_protocol::{file_link::message_links, session::NewSessionRequest};

        use super::super::*;
        use crate::restore::restore;
        use crate::session_file::record_entry;
        use crate::testing::requests::started_as;
        use crate::testing::{PromptLog, agent_text, harness_rooted_at, prompt_stub_runner};

        #[tokio::test]
        async fn a_deadline_does_not_cancel_a_link_being_persisted() {
            let dir = tempfile::tempdir().expect("temp dir");
            let base = std::fs::canonicalize(dir.path()).expect("canonical");
            std::fs::create_dir(base.join("sessions")).expect("sessions");
            std::fs::create_dir(base.join("root")).expect("root");
            std::fs::write(base.join("root/a.md"), b"# a\n").expect("file");
            let (state, _events) = harness_rooted_at(
                base.join("sessions"),
                vec![(
                    "stub".to_string(),
                    prompt_stub_runner("stub", None, PromptLog::new()),
                )],
                &[base.join("root")],
            );
            let session_id = started_as(
                &state,
                NewSessionRequest {
                    cwd: Some(base.join("root")),
                    ..NewSessionRequest::default()
                },
            )
            .await;
            let transcript = Arc::clone(
                &state
                    .sessions
                    .lock()
                    .await
                    .get(&session_id)
                    .expect("held")
                    .transcript,
            );
            let entry_id =
                record_entry(&state, &session_id, &transcript, agent_text("`a.md`")).await;

            let stall = state.stalls.transcript.arm(&session_id);
            let linking = tokio::spawn({
                let (state, session_id, transcript) = (
                    Arc::clone(&state),
                    session_id.clone(),
                    Arc::clone(&transcript),
                );
                async move {
                    link_turn(&state, &session_id, &transcript, Duration::from_secs(1)).await;
                }
            });
            stall.reached().await;
            tokio::time::sleep(Duration::from_millis(1500)).await;
            stall.release();
            linking.await.expect("linking finished");

            let restored = restore(&base.join("sessions")).await;
            let held = restored.sessions.get(&session_id).expect("restored");
            let body: EntryBody = held
                .transcript
                .lock()
                .await
                .iter()
                .find(|entry| entry.id == entry_id)
                .expect("entry")
                .body
                .clone();
            assert_eq!(message_links(&body).len(), 1);
        }
    }
}
