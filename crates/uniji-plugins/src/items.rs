//! What the connected plugins say each session works on, until their connections end.

// docs/plugin-protocol.md § Items

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard, PoisonError};

use serde_json::Value;
use uniji_daemon::extension::{ConnectionId, Peer};
use uniji_protocol::session::SessionId;

use crate::commands::check_plugin_name;
use crate::wire::{
    ControlInvokedRequest, ControlType, InvokeControlRequest, Item, ItemControl, ItemKind,
    ItemMark, ItemUrgency, PublishItemsRequest, SessionItem,
};

/// The most items one connection may publish.
pub const MAX_ITEMS: usize = 512;
/// The most items one connection may publish for one session.
pub const MAX_SESSION_ITEMS: usize = 16;
/// The most facts an item may carry.
pub const MAX_FACTS: usize = 6;
/// The most controls an item may carry.
pub const MAX_CONTROLS: usize = 8;
/// The longest item or control `id`, in characters.
pub const MAX_ID_CHARS: usize = 128;
/// The longest short text, in characters: a kind, a mark, an urgency, a control's type, an
/// item's `name`, a state's `word`, a fact's `label` and a control's `group`.
pub const MAX_WORD_CHARS: usize = 64;
/// The longest line, in characters: an item's or a control's `label`, and a fact's `value`.
pub const MAX_LINE_CHARS: usize = 200;
/// The longest `url`, in characters.
pub const MAX_URL_CHARS: usize = 2048;
/// The longest `value` of a control of an unknown type, in bytes of JSON.
pub const MAX_VALUE_BYTES: usize = 1024;

struct Publication {
    plugin: String,
    peer: Peer,
    items: BTreeMap<SessionId, Vec<Item>>,
}

/// Every connection's items, by session.
#[derive(Default)]
pub(crate) struct ItemRegistry(Mutex<BTreeMap<ConnectionId, Publication>>);

impl std::fmt::Debug for ItemRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ItemRegistry").finish_non_exhaustive()
    }
}

/// The sessions a publication names, and those whose items it moved.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Recorded {
    pub(crate) named: Vec<SessionId>,
    pub(crate) moved: Vec<SessionId>,
}

impl ItemRegistry {
    fn publications(&self) -> MutexGuard<'_, BTreeMap<ConnectionId, Publication>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Replaces everything `peer` published, or records nothing when any of it is refused.
    pub(crate) fn publish(
        &self,
        peer: &Peer,
        request: PublishItemsRequest,
    ) -> Result<Recorded, String> {
        let PublishItemsRequest { plugin, items } = request;
        check_plugin_name(&plugin).map_err(|error| error.to_string())?;
        if items.len() > MAX_ITEMS {
            return Err(format!(
                "a publication carries at most {MAX_ITEMS} items, not {}",
                items.len()
            ));
        }
        let mut by_session: BTreeMap<SessionId, Vec<Item>> = BTreeMap::new();
        for published in items {
            let item = published.item;
            check_item(&item).map_err(|problem| format!("item {:?}: {problem}", item.id))?;
            let beside = by_session.entry(published.session_id).or_default();
            if beside.iter().any(|other| other.id == item.id) {
                return Err(format!("item {:?} is published twice", item.id));
            }
            if beside.len() == MAX_SESSION_ITEMS {
                return Err(format!(
                    "a session has at most {MAX_SESSION_ITEMS} items of one plugin"
                ));
            }
            beside.push(item);
        }

        let mut publications = self.publications();
        let is_held = publications
            .iter()
            .any(|(holder, other)| *holder != peer.id() && other.plugin == plugin);
        if is_held {
            return Err(format!(
                "another connection publishes as plugin {plugin:?}, a name it holds until it ends"
            ));
        }
        let named = by_session.keys().cloned().collect();
        let publication = Publication {
            plugin,
            peer: peer.clone(),
            items: by_session,
        };
        let moved = moved(publications.get(&peer.id()), &publication);
        publications.insert(peer.id(), publication);
        Ok(Recorded { named, moved })
    }

    /// Drops what a connection that ended published, and names the sessions that had some of it.
    pub(crate) fn withdraw(&self, id: ConnectionId) -> Vec<SessionId> {
        let gone = self.publications().remove(&id);
        gone.map_or_else(Vec::new, |gone| gone.items.into_keys().collect())
    }

    /// A session's items, by plugin name and then in the order each plugin gave.
    pub(crate) fn of(&self, session_id: &SessionId) -> Vec<SessionItem> {
        let publications = self.publications();
        let mut items: Vec<SessionItem> = publications
            .values()
            .flat_map(|publication| {
                let items = publication.items.get(session_id).into_iter().flatten();
                items.map(|item| SessionItem {
                    plugin: publication.plugin.clone(),
                    item: item.clone(),
                })
            })
            .collect();
        items.sort_by(|a, b| a.plugin.cmp(&b.plugin));
        items
    }

    /// The plugin that offers the control now, and what to ask it. `None` when none does.
    pub(crate) fn asked(
        &self,
        request: InvokeControlRequest,
    ) -> Result<Option<(Peer, ControlInvokedRequest)>, String> {
        let publications = self.publications();
        let offered = publications
            .values()
            .find(|publication| publication.plugin == request.plugin)
            .and_then(|publication| {
                let items = publication.items.get(&request.session_id)?;
                let item = items.iter().find(|item| item.id == request.item)?;
                let mut controls = item.controls.iter();
                let control = controls.find(|control| control.id == request.control)?;
                Some((publication.peer.clone(), control))
            });
        let Some((peer, control)) = offered else {
            return Ok(None);
        };
        check_value(&control.control_type, request.value.as_ref())?;
        Ok(Some((
            peer,
            ControlInvokedRequest {
                session_id: request.session_id,
                item: request.item,
                control: request.control,
                value: request.value,
            },
        )))
    }
}

fn moved(before: Option<&Publication>, after: &Publication) -> Vec<SessionId> {
    let Some(before) = before else {
        return after.items.keys().cloned().collect();
    };
    let sessions: BTreeSet<&SessionId> = before.items.keys().chain(after.items.keys()).collect();
    sessions
        .into_iter()
        .filter(|session| {
            before.plugin != after.plugin || before.items.get(*session) != after.items.get(*session)
        })
        .cloned()
        .collect()
}

fn check_item(item: &Item) -> Result<(), String> {
    check_text("id", &item.id, MAX_ID_CHARS)?;
    if let ItemKind::Other(kind) = &item.kind {
        check_text("kind", kind, MAX_WORD_CHARS)?;
    }
    check_text("name", &item.name, MAX_WORD_CHARS)?;
    check_text("label", &item.label, MAX_LINE_CHARS)?;
    check_text("url", &item.url, MAX_URL_CHARS)?;
    check_text("state.word", &item.state.word, MAX_WORD_CHARS)?;
    if let ItemMark::Other(mark) = &item.state.mark {
        check_text("state.mark", mark, MAX_WORD_CHARS)?;
    }
    if let ItemUrgency::Other(urgency) = &item.state.urgency {
        check_text("state.urgency", urgency, MAX_WORD_CHARS)?;
    }
    if item.facts.len() > MAX_FACTS {
        return Err(format!("more than {MAX_FACTS} facts"));
    }
    for fact in &item.facts {
        check_text("a fact's label", &fact.label, MAX_WORD_CHARS)?;
        check_text("a fact's value", &fact.value, MAX_LINE_CHARS)?;
    }
    if item.controls.len() > MAX_CONTROLS {
        return Err(format!("more than {MAX_CONTROLS} controls"));
    }
    let mut ids = BTreeSet::new();
    for control in &item.controls {
        check_control(control)?;
        if !ids.insert(&control.id) {
            return Err(format!("control {:?} is there twice", control.id));
        }
    }
    Ok(())
}

fn check_control(control: &ItemControl) -> Result<(), String> {
    check_text("a control's id", &control.id, MAX_ID_CHARS)?;
    if let ControlType::Other(control_type) = &control.control_type {
        check_text("a control's type", control_type, MAX_WORD_CHARS)?;
    }
    check_text("a control's label", &control.label, MAX_LINE_CHARS)?;
    if let Some(group) = &control.group {
        check_text("a control's group", group, MAX_WORD_CHARS)?;
    }
    check_value(&control.control_type, control.value.as_ref())
        .map_err(|problem| format!("control {:?}: {problem}", control.id))
}

fn check_value(control_type: &ControlType, value: Option<&Value>) -> Result<(), String> {
    match (control_type, value) {
        (ControlType::Switch, Some(Value::Bool(_)))
        | (ControlType::Button | ControlType::Other(_), None) => Ok(()),
        (ControlType::Switch, _) => Err("a switch takes a boolean value".into()),
        (ControlType::Button, Some(_)) => Err("a button takes no value".into()),
        (ControlType::Other(_), Some(value)) if value.to_string().len() > MAX_VALUE_BYTES => {
            Err(format!("a value is at most {MAX_VALUE_BYTES} bytes"))
        }
        (ControlType::Other(_), Some(_)) => Ok(()),
    }
}

/// One line with something on it: a newline or an escape sequence would break a client's row.
fn check_text(what: &str, text: &str, most: usize) -> Result<(), String> {
    if text.trim().is_empty() {
        return Err(format!("{what} is empty"));
    }
    if text.chars().any(char::is_control) {
        return Err(format!("{what} holds a control character"));
    }
    if text.chars().count() > most {
        return Err(format!("{what} is longer than {most} characters"));
    }
    Ok(())
}
