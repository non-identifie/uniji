//! Where Uniji's additions sit in ACP's open `_meta` maps.
//!
//! Each type ACP defines carries what Uniji adds to it as one typed object
//! under one `sh.uniji/<name>` key of its `_meta`, and each of Uniji's
//! capabilities sits under `capabilities._meta` the same way. The protocol
//! specification's *Extensibility* page states the rules.

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

/// Every `sh.uniji/` key of the Uniji protocol but the review extension's.
pub mod key {
    /// `initialize`'s own members, both ways.
    pub const INITIALIZE: &str = "sh.uniji/initialize";
    /// On a sequenced notification: its `seq` and the topic it counts on.
    pub const SEQ: &str = "sh.uniji/seq";
    /// `session/update`'s entry envelope: the transcript entry an update records.
    pub const ENTRY: &str = "sh.uniji/entry";
    /// A `usage_update`'s `measuredAt`.
    pub const USAGE: &str = "sh.uniji/usage";
    /// The agents a server runs, the first available its default.
    pub const AGENTS: &str = "sh.uniji/agents";
    /// The server serves `_sh.uniji/agent/list`.
    pub const AGENT_LIST: &str = "sh.uniji/agentList";
    /// The backends the server reaches its agents through, itself first.
    pub const BACKENDS: &str = "sh.uniji/backends";
    /// The server host's home directory.
    pub const HOME: &str = "sh.uniji/home";
    /// Where a `session/new` naming no `cwd` runs.
    pub const DEFAULT_CWD: &str = "sh.uniji/defaultCwd";
    /// What `_sh.uniji/subscribe` serves.
    pub const SUBSCRIPTIONS: &str = "sh.uniji/subscriptions";
    /// The server serves `_sh.uniji/file/upload`.
    pub const UPLOAD: &str = "sh.uniji/upload";
    /// The server serves `_sh.uniji/file/fetch`.
    pub const FETCH: &str = "sh.uniji/fetch";
    /// The server this one reaches its agents through.
    pub const UPSTREAM: &str = "sh.uniji/upstream";
    /// The server reports accounts and their usage.
    pub const ACCOUNTS: &str = "sh.uniji/accounts";
    /// The server serves `_sh.uniji/auth/status`, `_sh.uniji/auth/login` and
    /// `_sh.uniji/auth/logout`.
    pub const AUTH: &str = "sh.uniji/auth";
    /// The server serves `_sh.uniji/directory/list`.
    pub const DIRECTORIES: &str = "sh.uniji/directories";
    /// The server serves `_sh.uniji/push/register` and `_sh.uniji/client/presence`.
    pub const PUSH: &str = "sh.uniji/push";
    /// In `capabilities.session._meta`: `session/new` takes a worktree.
    pub const WORKTREE: &str = "sh.uniji/worktree";
    /// In `capabilities.session._meta`: `session/new` reclaims a start.
    pub const START_KEY: &str = "sh.uniji/startKey";
    /// In `capabilities.session._meta`: the server pages a transcript.
    pub const PAGE: &str = "sh.uniji/page";
    /// In `capabilities.session._meta`: the marks `_sh.uniji/session/set_mark` takes.
    pub const MARK: &str = "sh.uniji/mark";
    /// In `capabilities.session._meta`: the server serves `_sh.uniji/session/set_parent`.
    pub const PARENT: &str = "sh.uniji/parent";
    /// In `capabilities.session._meta`: the server serves `_sh.uniji/session/dismiss_attention`.
    pub const ATTENTION: &str = "sh.uniji/attention";
    /// In `capabilities.session._meta`: a row carries `pendingArchive`, and the server serves
    /// `_sh.uniji/session/disarm_archive`.
    pub const PENDING_ARCHIVE: &str = "sh.uniji/pendingArchive";
    /// In `capabilities.session._meta`: the server serves `_sh.uniji/session/diff`.
    pub const DIFF: &str = "sh.uniji/diff";
    /// In `capabilities.session._meta`: the server serves `_sh.uniji/session/references`.
    pub const REFERENCES: &str = "sh.uniji/references";
    /// On `session/options`, and in `capabilities.session._meta`: a preview
    /// takes an adapter and starting values.
    pub const SESSION_OPTIONS: &str = "sh.uniji/sessionOptions";
    /// On a session row, ACP's `SessionInfo`.
    pub const SESSION: &str = "sh.uniji/session";
    /// On `session/new`.
    pub const SESSION_NEW: &str = "sh.uniji/sessionNew";
    /// On `session/fork`.
    pub const SESSION_FORK: &str = "sh.uniji/sessionFork";
    /// On `session/rewind`, and on a cursor's `capabilities.rewind`.
    pub const SESSION_REWIND: &str = "sh.uniji/sessionRewind";
    /// On `session/list`.
    pub const SESSION_LIST: &str = "sh.uniji/sessionList";
    /// On `session/set_title`.
    pub const SESSION_SET_TITLE: &str = "sh.uniji/sessionSetTitle";
    /// On `session/set_config_option`.
    pub const SESSION_SET_CONFIG_OPTION: &str = "sh.uniji/sessionSetConfigOption";
    /// On `session/archive`, and on its answer.
    pub const SESSION_ARCHIVE: &str = "sh.uniji/sessionArchive";
    /// In `capabilities.session._meta`: `session/archive` takes `force` and the server runs
    /// the guards of `PreArchive`.
    pub const ARCHIVE_FORCE: &str = "sh.uniji/archiveForce";
    /// In `capabilities.session._meta`: `session/set_title` with no `title` generates one.
    pub const GENERATE_TITLE: &str = "sh.uniji/generateTitle";
    /// On a tool call.
    pub const TOOL_CALL: &str = "sh.uniji/toolCall";
    /// On `session/prompt`.
    pub const PROMPT: &str = "sh.uniji/prompt";
    /// On a message chunk.
    pub const MESSAGE: &str = "sh.uniji/message";
    /// On a resource's contents.
    pub const RESOURCE: &str = "sh.uniji/resource";
    /// On a tool call's location.
    pub const LOCATION: &str = "sh.uniji/location";
    /// On a diff's change, ACP's `DiffChange`.
    pub const DIFF_CHANGE: &str = "sh.uniji/diffChange";
    /// On an elicitation's form, ACP's `ElicitationSchema`.
    pub const FORM: &str = "sh.uniji/form";
    /// On an elicitation's property schema.
    pub const PROPERTY: &str = "sh.uniji/property";
    /// On an option of an elicitation's choice property, ACP's `EnumOption`.
    pub const ENUM_OPTION: &str = "sh.uniji/enumOption";
    /// On a config option's choice.
    pub const CHOICE: &str = "sh.uniji/choice";
    /// On a session config option.
    pub const OPTION: &str = "sh.uniji/option";
    /// On a resource link to media.
    pub const MEDIA: &str = "sh.uniji/media";
    /// On `session/request_permission`, the server's id for the request.
    pub const PERMISSION: &str = "sh.uniji/permission";
    /// On `elicitation/create`, the server's id for the elicitation and its deadline.
    pub const ELICITATION: &str = "sh.uniji/elicitation";

    /// Every key above.
    pub const ALL: &[&str] = &[
        INITIALIZE,
        SEQ,
        ENTRY,
        USAGE,
        AGENTS,
        AGENT_LIST,
        BACKENDS,
        HOME,
        DEFAULT_CWD,
        SUBSCRIPTIONS,
        UPLOAD,
        FETCH,
        UPSTREAM,
        ACCOUNTS,
        AUTH,
        DIRECTORIES,
        PUSH,
        WORKTREE,
        START_KEY,
        PAGE,
        MARK,
        PARENT,
        ATTENTION,
        PENDING_ARCHIVE,
        DIFF,
        REFERENCES,
        SESSION_OPTIONS,
        SESSION,
        SESSION_NEW,
        SESSION_FORK,
        SESSION_REWIND,
        SESSION_LIST,
        SESSION_SET_TITLE,
        SESSION_SET_CONFIG_OPTION,
        SESSION_ARCHIVE,
        ARCHIVE_FORCE,
        GENERATE_TITLE,
        TOOL_CALL,
        PROMPT,
        MESSAGE,
        RESOURCE,
        LOCATION,
        DIFF_CHANGE,
        FORM,
        PROPERTY,
        ENUM_OPTION,
        CHOICE,
        OPTION,
        MEDIA,
        PERMISSION,
        ELICITATION,
    ];
}

/// Decodes a `_meta` map; anything but an object reads as none.
///
/// # Errors
///
/// Only when the input is not JSON at all.
pub fn object_or_none<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Map<String, Value>>, D::Error> {
    match <Value as serde::Deserialize>::deserialize(deserializer)? {
        Value::Object(object) => Ok(Some(object)),
        _ => Ok(None),
    }
}

/// Decodes a `_meta` map as [`object_or_none`] does, and refuses one whose
/// `key` holds what `T` does not decode, so a bad member fails the whole request
/// rather than hiding its siblings.
///
/// # Errors
///
/// When the input is not JSON, or `key` holds something `T` does not decode.
pub fn object_holding<'de, T: DeserializeOwned, D: serde::Deserializer<'de>>(
    deserializer: D,
    key: &str,
) -> Result<Option<Map<String, Value>>, D::Error> {
    let meta = object_or_none(deserializer)?;
    if let Some(held) = meta.as_ref().and_then(|map| map.get(key)) {
        serde_json::from_value::<T>(held.clone())
            .map_err(|error| serde::de::Error::custom(format!("_meta[\"{key}\"]: {error}")))?;
    }
    Ok(meta)
}

/// Reads the object under `key`; an absent or undecodable one is `None`.
#[must_use]
pub fn get<T: DeserializeOwned>(meta: Option<&Map<String, Value>>, key: &str) -> Option<T> {
    serde_json::from_value(meta?.get(key)?.clone()).ok()
}

/// One member of the object under `key`, read on its own so an undecodable
/// sibling does not hide it.
#[must_use]
pub fn member<'a>(
    meta: Option<&'a Map<String, Value>>,
    key: &str,
    name: &str,
) -> Option<&'a Value> {
    meta?.get(key)?.get(name)
}

/// Writes `value` under `key`, keeping every other key.
pub fn put<T: Serialize>(meta: &mut Option<Map<String, Value>>, key: &str, value: &T) {
    let Ok(value) = serde_json::to_value(value) else {
        return;
    };
    meta.get_or_insert_with(Map::new)
        .insert(key.to_string(), value);
}

/// Changes the object under `key`, from its default when absent or undecodable. Only the members
/// `change` alters are written, and an object or a map left empty is removed.
pub fn update<T: Serialize + DeserializeOwned + Default>(
    meta: &mut Option<Map<String, Value>>,
    key: &str,
    change: impl FnOnce(&mut T),
) {
    let mut held = get::<T>(meta.as_ref(), key).unwrap_or_default();
    let before = members(&held);
    change(&mut held);
    let after = members(&held);
    let mut object = match meta.as_ref().and_then(|map| map.get(key)) {
        Some(Value::Object(object)) => object.clone(),
        _ => Map::new(),
    };
    for name in before.keys().chain(after.keys()) {
        if before.get(name) == after.get(name) {
            continue;
        }
        match after.get(name) {
            Some(value) => object.insert(name.clone(), value.clone()),
            None => object.remove(name),
        };
    }
    if object.is_empty() {
        if let Some(map) = meta.as_mut() {
            map.remove(key);
            if map.is_empty() {
                *meta = None;
            }
        }
    } else {
        meta.get_or_insert_with(Map::new)
            .insert(key.to_string(), Value::Object(object));
    }
}

fn members<T: Serialize>(held: &T) -> Map<String, Value> {
    match serde_json::to_value(held) {
        Ok(Value::Object(object)) => object,
        _ => Map::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};
    use serde_json::{Map, Value, json};

    #[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
    struct Note {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        a: Option<u8>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        b: Option<u8>,
    }

    fn map(value: Value) -> Map<String, Value> {
        match value {
            Value::Object(object) => object,
            _ => Map::new(),
        }
    }

    #[test]
    fn a_value_round_trips_under_its_key() {
        let mut meta = None;
        put(
            &mut meta,
            key::CHOICE,
            &Note {
                a: Some(1),
                b: None,
            },
        );
        assert_eq!(
            meta.clone().map(Value::Object),
            Some(json!({"sh.uniji/choice": {"a": 1}}))
        );
        assert_eq!(
            get::<Note>(meta.as_ref(), key::CHOICE),
            Some(Note {
                a: Some(1),
                b: None
            })
        );
    }

    #[test]
    fn an_undecodable_value_reads_as_absent() {
        let wrong = map(json!({"sh.uniji/choice": {"a": "x"}}));
        assert_eq!(get::<Note>(Some(&wrong), key::CHOICE), None);
        assert_eq!(get::<Note>(None, key::CHOICE), None);
    }

    #[test]
    fn put_keeps_a_foreign_vendor_key() {
        let mut meta = Some(map(json!({"zed.dev/x": 1})));
        put(
            &mut meta,
            key::TOOL_CALL,
            &Note {
                a: Some(2),
                b: None,
            },
        );
        assert_eq!(
            meta.map(Value::Object),
            Some(json!({"zed.dev/x": 1, "sh.uniji/toolCall": {"a": 2}}))
        );
    }

    #[test]
    fn update_merges_into_the_held_object() {
        let mut meta = None;
        update::<Note>(&mut meta, key::MESSAGE, |note| note.a = Some(1));
        update::<Note>(&mut meta, key::MESSAGE, |note| note.b = Some(2));
        assert_eq!(
            meta.map(Value::Object),
            Some(json!({"sh.uniji/message": {"a": 1, "b": 2}}))
        );
    }

    #[test]
    fn update_keeps_a_member_this_build_does_not_know() {
        let mut meta = Some(map(
            json!({"sh.uniji/message": {"a": 1, "later": {"x": true}}}),
        ));
        update::<Note>(&mut meta, key::MESSAGE, |note| note.b = Some(2));
        assert_eq!(
            meta.map(Value::Object),
            Some(json!({"sh.uniji/message": {"a": 1, "later": {"x": true}, "b": 2}}))
        );
    }

    #[test]
    fn update_keeps_the_valid_siblings_of_a_malformed_member() {
        let mut meta = Some(map(json!({"sh.uniji/message": {"a": "bad", "b": 2}})));
        update::<Note>(&mut meta, key::MESSAGE, |note| note.a = Some(1));
        assert_eq!(
            meta.map(Value::Object),
            Some(json!({"sh.uniji/message": {"a": 1, "b": 2}}))
        );
    }

    #[test]
    fn update_to_empty_removes_the_key_and_an_empty_map() {
        let mut meta = Some(map(json!({"sh.uniji/message": {"a": 1}})));
        update::<Note>(&mut meta, key::MESSAGE, |note| note.a = None);
        assert_eq!(meta, None);

        let mut meta = Some(map(json!({"zed.dev/x": 1, "sh.uniji/message": {"a": 1}})));
        update::<Note>(&mut meta, key::MESSAGE, |note| note.a = None);
        assert_eq!(meta.map(Value::Object), Some(json!({"zed.dev/x": 1})));
    }

    #[test]
    fn a_member_reads_alone_beside_an_undecodable_sibling() {
        let held = map(json!({"sh.uniji/message": {"delivery": {"name": "a"}, "links": 3}}));
        assert_eq!(
            member(Some(&held), key::MESSAGE, "delivery"),
            Some(&json!({"name": "a"}))
        );
        assert_eq!(member(Some(&held), key::MESSAGE, "sessionLinks"), None);
        assert_eq!(member(None, key::MESSAGE, "delivery"), None);
    }

    #[test]
    fn all_lists_every_key_declared() {
        let declared = include_str!("meta.rs")
            .lines()
            .filter(|line| line.starts_with("    pub const ") && line.contains(": &str = \"sh."))
            .count();
        let listed: std::collections::BTreeSet<_> = key::ALL.iter().collect();
        assert_eq!(listed.len(), declared);
        assert_eq!(key::ALL.len(), declared);
    }

    #[test]
    fn every_key_is_uniji_and_one_camel_case_name() {
        for name in key::ALL {
            let rest = name.strip_prefix("sh.uniji/").unwrap_or_default();
            assert!(
                rest.starts_with(|first: char| first.is_ascii_lowercase()),
                "{name}"
            );
            assert!(
                rest.chars().all(|each| each.is_ascii_alphanumeric()),
                "{name}"
            );
        }
    }
}
