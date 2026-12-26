//! A session's sub-agents, for an editor declaring `subagents`: each is a session of its own on
//! the daemon, and v1 announces it on its parent with `subagent_update`.
//!
//! The announcement comes before anything else naming the sub-agent, so what one raises first is
//! held until its row, or the parent's call that started it, says whose it is.
//! <https://agentclientprotocol.com/protocol/v1/subagents>

use std::collections::{HashMap, VecDeque};

use agent_client_protocol::Client;
use agent_client_protocol::v1::ConnectionTo;
use serde_json::{Map, Value, json};

use super::lower::Delegation;
use super::questions::Shows;
use super::{Session, is_subagent, send, show};

/// What the client may not take as current from a load's replay.
const CURRENT: [&str; 2] = ["state", "capabilities"];

/// Whose session it is, as the editor knows it.
#[derive(Debug, Default)]
pub(super) enum Place {
    #[default]
    Opened,
    /// Neither the editor's nor yet a known session's sub-agent; whose it is once that is read.
    Unplaced(Option<Row>),
    Child(Child),
    /// A sub-agent, for an editor that shows none.
    Hidden,
}

#[derive(Debug)]
pub(super) struct Row {
    parent: String,
    members: Map<String, Value>,
}

#[derive(Debug)]
pub(super) struct Child {
    parent: String,
    current: Map<String, Value>,
    /// What the editor was last sent, none before the announcement.
    told: Option<Map<String, Value>>,
}

impl Child {
    /// The members the editor does not have, less those a load's replay may not carry.
    fn update(&mut self, id: &str, loading: bool) -> Option<Value> {
        let announced = self.told.is_some();
        let told = self.told.get_or_insert_default();
        let mut update = Map::new();
        for (name, value) in &self.current {
            if (loading && CURRENT.contains(&name.as_str())) || told.get(name) == Some(value) {
                continue;
            }
            told.insert(name.clone(), value.clone());
            update.insert(name.clone(), value.clone());
        }
        if announced && update.is_empty() {
            return None;
        }
        update.insert("sessionUpdate".into(), "subagent_update".into());
        update.insert("sessionId".into(), id.into());
        Some(Value::Object(update))
    }

    fn learn(&mut self, mut members: Map<String, Value>) {
        if let Some(state) = members.remove("state") {
            self.moved(state);
        }
        self.current.extend(members);
    }

    /// A row names a state without its stop reason, so it does not replace the same state.
    fn moved(&mut self, state: Value) {
        let same = self.current.get("state").map(|held| &held["state"]) == Some(&state["state"]);
        if !(same && state["stopReason"].is_null()) {
            self.current.insert("state".into(), state);
        }
    }
}

type Sessions = HashMap<String, Session>;

/// Whether `row` is a sub-agent's, which is placed, or told to the editor when it moved.
pub(super) fn row(
    sessions: &mut Sessions,
    editor: &ConnectionTo<Client>,
    row: &Value,
    shows: Shows,
) -> bool {
    let meta = &row["_meta"]["sh.uniji/session"];
    if !is_subagent(row) {
        return false;
    }
    let (Some(id), Some(parent)) = (row["sessionId"].as_str(), meta["parent"].as_str()) else {
        return true;
    };
    let held = sessions
        .entry(id.to_owned())
        .or_insert_with(Session::unplaced);
    match &mut held.place {
        Place::Unplaced(_) if !shows.subagents => {
            held.place = Place::Hidden;
            held.reading = None;
        }
        Place::Unplaced(_) if !is_live(&meta["state"]) => {
            sessions.remove(id);
        }
        Place::Unplaced(known) => {
            *known = Some(Row {
                parent: parent.to_owned(),
                members: members(row),
            });
            place(sessions, editor, id, parent, shows);
        }
        Place::Child(child) => {
            child.learn(members(row));
            tell(sessions, editor, id);
        }
        Place::Opened | Place::Hidden => {}
    }
    true
}

fn is_live(state: &Value) -> bool {
    state == "running" || state == "requires_action"
}

fn members(row: &Value) -> Map<String, Value> {
    let meta = &row["_meta"]["sh.uniji/session"];
    let mut members = Map::new();
    for name in ["title", "cwd"] {
        if let Some(value) = row[name].as_str().filter(|value| !value.is_empty()) {
            members.insert(name.into(), value.into());
        }
    }
    let cancel = meta["capabilities"]["cancel"].is_object();
    members.insert(
        "capabilities".into(),
        if cancel {
            json!({"cancel": {}})
        } else {
            json!({})
        },
    );
    if meta["state"].is_string() {
        members.insert("state".into(), json!({"state": meta["state"]}));
    }
    members
}

/// A call on `parent`'s transcript names a sub-agent: its own, or in a fork's copied history the
/// source's, which stays a reference.
pub(super) fn delegated(
    sessions: &mut Sessions,
    editor: &ConnectionTo<Client>,
    parent: &str,
    delegation: Delegation,
    shows: Shows,
) {
    let Some(held) = sessions.get_mut(&delegation.child) else {
        return;
    };
    let members = match &mut held.place {
        Place::Unplaced(Some(row)) if row.parent == parent => &mut row.members,
        Place::Child(child) if child.parent == parent => &mut child.current,
        _ => return,
    };
    if let Some(title) = delegation.title {
        members.entry("title").or_insert_with(|| title.into());
    }
    if matches!(held.place, Place::Child(_)) {
        tell(sessions, editor, &delegation.child);
    } else {
        place(sessions, editor, &delegation.child, parent, shows);
    }
}

/// The sub-agents `update`'s call names whose parent is not known.
pub(super) fn strangers(sessions: &Sessions, update: &Value) -> Vec<String> {
    let content = match update["sessionUpdate"].as_str() {
        Some("tool_call_update") => update["content"].as_array().map_or(&[][..], Vec::as_slice),
        Some("tool_call_content_chunk") => std::slice::from_ref(&update["content"]),
        _ => &[],
    };
    content
        .iter()
        .filter(|item| item["type"] == "session")
        .filter_map(|item| item["sessionId"].as_str())
        .filter(|id| is_stranger(sessions, id))
        .map(str::to_owned)
        .collect()
}

fn is_stranger(sessions: &Sessions, id: &str) -> bool {
    sessions
        .get(id)
        .is_none_or(|held| matches!(held.place, Place::Unplaced(None)))
}

/// The parents of known sub-agents that are not known themselves, as one that ended is not.
pub(super) fn missing_parents(sessions: &Sessions) -> Vec<String> {
    sessions
        .values()
        .filter_map(|held| match &held.place {
            Place::Unplaced(Some(row)) if is_stranger(sessions, &row.parent) => {
                Some(row.parent.clone())
            }
            _ => None,
        })
        .collect()
}

/// `id` is a sub-agent of `parent`, read from the message its transcript opens on.
pub(super) fn started_by(sessions: &mut Sessions, id: &str, parent: String) {
    let held = sessions
        .entry(id.to_owned())
        .or_insert_with(Session::unplaced);
    if let Place::Unplaced(known @ None) = &mut held.place {
        *known = Some(Row {
            parent,
            members: Map::new(),
        });
    }
}

/// Announces each sub-agent whose parent the editor knows by now.
pub(super) fn place_known(sessions: &mut Sessions, editor: &ConnectionTo<Client>, shows: Shows) {
    let waiting: Vec<(String, String)> = sessions
        .iter()
        .filter_map(|(id, held)| match &held.place {
            Place::Unplaced(Some(row)) => Some((id.clone(), row.parent.clone())),
            _ => None,
        })
        .collect();
    for (id, parent) in waiting {
        place(sessions, editor, &id, &parent, shows);
    }
}

/// The sub-agent under `root` whose call `call` is: the daemon asks a sub-agent's questions on
/// its root, and v1 on the sub-agent.
pub(super) fn asker(sessions: &Sessions, root: &str, call: &str) -> Option<String> {
    descendants(sessions, root).into_iter().find(|id| {
        sessions
            .get(id)
            .is_some_and(|held| held.lowering.holds_call(call))
    })
}

/// Announces `id` on `parent` once the editor knows `parent`, then each sub-agent that waited on
/// `id`. During a load its updates stay held until its transcript is read.
fn place(
    sessions: &mut Sessions,
    editor: &ConnectionTo<Client>,
    id: &str,
    parent: &str,
    shows: Shows,
) {
    let mut waiting = VecDeque::from([(id.to_owned(), parent.to_owned())]);
    while let Some((id, parent)) = waiting.pop_front() {
        let loading = match sessions.get(&parent) {
            Some(held) if id != parent => match held.place {
                Place::Opened | Place::Child(_) => held.loading,
                Place::Unplaced(_) | Place::Hidden => continue,
            },
            _ => continue,
        };
        let Some(held) = sessions.get_mut(&id) else {
            continue;
        };
        let Place::Unplaced(known) = &mut held.place else {
            continue;
        };
        let mut child = Child {
            parent,
            current: Map::new(),
            told: None,
        };
        child.learn(known.take().map(|row| row.members).unwrap_or_default());
        held.place = Place::Child(child);
        held.loading = loading;
        tell(sessions, editor, &id);
        if !loading {
            flush(sessions, editor, &id, shows);
        }
        let nested = sessions.iter().filter(
            |(_, held)| matches!(&held.place, Place::Unplaced(Some(row)) if row.parent == id),
        );
        waiting.extend(nested.map(|(nested, _)| (nested.clone(), id.clone())));
    }
}

/// The sub-agent `id` raised a `state_update`, which v1 carries on its parent. Whether `id` is
/// one.
pub(super) fn moved(
    sessions: &mut Sessions,
    editor: &ConnectionTo<Client>,
    id: &str,
    update: &Value,
) -> bool {
    let Some(Place::Child(child)) = sessions.get_mut(id).map(|held| &mut held.place) else {
        return false;
    };
    let mut state = Map::new();
    for name in ["state", "stopReason", "error"] {
        if let Some(value) = update.get(name).filter(|value| !value.is_null()) {
            state.insert(name.into(), value.clone());
        }
    }
    child.moved(Value::Object(state));
    tell(sessions, editor, id);
    true
}

fn tell(sessions: &mut Sessions, editor: &ConnectionTo<Client>, id: &str) {
    let Some(held) = sessions.get_mut(id) else {
        return;
    };
    let loading = held.loading;
    let Place::Child(child) = &mut held.place else {
        return;
    };
    if let Some(update) = child.update(id, loading)
        && let Ok(update) = serde_json::from_value(update)
    {
        send(editor, &child.parent, update);
    }
}

/// Shows what was held of `id`.
pub(super) fn flush(
    sessions: &mut Sessions,
    editor: &ConnectionTo<Client>,
    id: &str,
    shows: Shows,
) {
    let raised = sessions
        .get_mut(id)
        .and_then(|held| held.reading.take())
        .unwrap_or_default();
    for notification in &raised {
        show(sessions, editor, notification, shows);
    }
}

/// The sub-agents under `root`, each after its parent.
fn descendants(sessions: &Sessions, root: &str) -> Vec<String> {
    let mut found = vec![root.to_owned()];
    let mut at = 0;
    while let Some(parent) = found.get(at).cloned() {
        let children = sessions.iter().filter(
            |(_, held)| matches!(&held.place, Place::Child(child) if child.parent == parent),
        );
        found.extend(children.map(|(id, _)| id.clone()));
        at += 1;
    }
    found.remove(0);
    found
}

/// A sub-agent under `root` whose transcript its load has not read.
pub(super) fn unread(sessions: &Sessions, root: &str) -> Option<String> {
    descendants(sessions, root).into_iter().find(|id| {
        sessions
            .get(id)
            .is_some_and(|held| held.loading && held.reading.is_some())
    })
}

/// `root`'s load is answered: its sub-agents' state is current from here on.
pub(super) fn settle(
    sessions: &mut Sessions,
    editor: &ConnectionTo<Client>,
    root: &str,
    shows: Shows,
) {
    let children = descendants(sessions, root);
    for id in std::iter::once(root).chain(children.iter().map(String::as_str)) {
        if let Some(held) = sessions.get_mut(id) {
            held.loading = false;
        }
    }
    for id in &children {
        tell(sessions, editor, id);
        flush(sessions, editor, id, shows);
    }
}

/// An editor resuming `root` drops what it held of its sub-agents, so each is announced again.
pub(super) fn announce_again(sessions: &mut Sessions, editor: &ConnectionTo<Client>, root: &str) {
    for id in descendants(sessions, root) {
        if let Some(Place::Child(child)) = sessions.get_mut(&id).map(|held| &mut held.place) {
            child.told = None;
        }
        tell(sessions, editor, &id);
    }
}

pub(super) fn forget(sessions: &mut Sessions, root: &str) {
    for id in descendants(sessions, root) {
        sessions.remove(&id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn child(members: &Value) -> Child {
        let mut child = Child {
            parent: "p".into(),
            current: Map::new(),
            told: None,
        };
        child.learn(members.as_object().cloned().unwrap_or_default());
        child
    }

    #[test]
    fn a_replay_announces_without_what_only_holds_live() {
        let mut child = child(&json!({"title": "Map", "capabilities": {"cancel": {}},
            "state": {"state": "running"}}));
        assert_eq!(
            child.update("c", true),
            Some(json!({"sessionUpdate": "subagent_update", "sessionId": "c", "title": "Map"}))
        );
        assert_eq!(
            child.update("c", false),
            Some(json!({"sessionUpdate": "subagent_update", "sessionId": "c",
                "capabilities": {"cancel": {}}, "state": {"state": "running"}}))
        );
        assert_eq!(child.update("c", false), None);
    }

    #[test]
    fn a_row_does_not_take_a_stop_reason_back() {
        let ended = json!({"state": "idle", "stopReason": "cancelled"});
        let mut child = child(&json!({"state": {"state": "running"}}));
        child.moved(ended.clone());
        child.moved(json!({"state": "idle"}));
        assert_eq!(child.current["state"], ended);
        child.moved(json!({"state": "running"}));
        assert_eq!(child.current["state"], json!({"state": "running"}));
    }
}
