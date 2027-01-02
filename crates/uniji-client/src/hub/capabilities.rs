//! What the hub advertises in `initialize`.
//!
//! A Uniji client reads each relayed server's capabilities on its entry under
//! `sh.uniji/backends` ([`relayed`]), so the connection's own stay the core's, with the accounts
//! any server reports ([`join`]).
//!
//! An ACP client reads no entry, so it is offered a capability only where every server that
//! answered serves it, at the bound every one of them keeps ([`meet`]). A member survives only
//! when each server has it too. A list of names keeps the names every server lists, a number the
//! smallest, a flag only when all set it, and a string only when all agree. What the hub serves
//! from the daemon core alone stays the core's.

use serde::Deserialize as _;
use serde_json::{Value, json};

use uniji_protocol::initialize::AgentCapabilities;
use uniji_protocol::meta::key;

/// The members of a relayed server's `capabilities._meta` whose requests reach it. The hub
/// answers the rest itself or from the core, so a relayed server's entry leaves them out.
const ROUTED: &[&str] = &[
    key::ACCOUNTS,
    key::DEFAULT_CWD,
    key::DIRECTORIES,
    key::FETCH,
    key::HOME,
    key::UPLOAD,
    key::UPSTREAM,
];

const ACCOUNTS_TOPIC: &str = "accounts";

/// The core's members of `capabilities._meta` that are never met: the agents and the backends, which
/// the hub merges, and what it serves from the core alone.
const THE_CORES: &[&str] = &[
    key::AGENTS,
    key::AUTH,
    key::BACKENDS,
    key::HOME,
    key::DEFAULT_CWD,
    key::DIRECTORIES,
    key::PUSH,
    key::UPSTREAM,
];

/// The topic of what [`THE_CORES`] serves alone.
pub(super) const THE_CORES_TOPIC: &str = "auth";

/// What a relayed server's entry says it serves, of the `capabilities` it answered with.
pub(super) fn relayed(capabilities: &Value) -> Option<AgentCapabilities> {
    let mut served = AgentCapabilities::deserialize(capabilities).ok()?;
    served.auth = None;
    if let Some(members) = &mut served.meta {
        members.retain(|member, _| ROUTED.contains(&member.as_str()));
    }
    served.meta = served.meta.filter(|members| !members.is_empty());
    Some(served)
}

/// The topics a server's `capabilities` list.
pub(super) fn topics(capabilities: &Value) -> Vec<String> {
    capabilities["_meta"][key::SUBSCRIPTIONS]["topics"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_string)
        .collect()
}

/// Adds to the core's `capabilities` the accounts any of `others` reports, which the hub merges.
pub(super) fn join(capabilities: &mut Value, others: &[Value]) {
    let reported = others
        .iter()
        .any(|other| other["_meta"].get(key::ACCOUNTS).is_some());
    if !reported || !capabilities.is_object() {
        return;
    }
    let mut served = topics(capabilities);
    let ours = &mut capabilities["_meta"];
    if ours.get(key::ACCOUNTS).is_none() {
        ours[key::ACCOUNTS] = json!({});
    }
    let published = others
        .iter()
        .any(|other| topics(other).iter().any(|topic| topic == ACCOUNTS_TOPIC));
    if published && !served.iter().any(|topic| topic == ACCOUNTS_TOPIC) {
        served.push(ACCOUNTS_TOPIC.to_string());
        ours[key::SUBSCRIPTIONS] = json!({ "topics": served });
    }
}

/// Narrows the core's `capabilities` to what each of `others` serves too.
pub(super) fn meet(capabilities: &mut Value, others: &[Value]) {
    let Some(ours) = capabilities.as_object_mut() else {
        return;
    };
    ours.retain(|member, value| {
        others.iter().all(|other| match other.get(member) {
            _ if member == "_meta" => {
                meet_meta(value, other.get(member).unwrap_or(&Value::Null));
                true
            }
            Some(theirs) => met(value, theirs),
            None => false,
        })
    });
}

fn meet_meta(ours: &mut Value, theirs: &Value) {
    let Some(ours) = ours.as_object_mut() else {
        return;
    };
    ours.retain(|member, value| {
        let theirs = theirs.get(member);
        if member == key::SUBSCRIPTIONS && keeps_the_cores_topic(value, theirs) {
            return true;
        }
        THE_CORES.contains(&member.as_str()) || theirs.is_some_and(|theirs| met(value, theirs))
    });
}

/// Narrows the topics to `theirs` and the core's own; `false`, narrowing nothing, where the core
/// lists none of its own.
fn keeps_the_cores_topic(ours: &mut Value, theirs: Option<&Value>) -> bool {
    let Some(topics) = ours.get_mut("topics").and_then(Value::as_array_mut) else {
        return false;
    };
    if !topics.iter().any(|topic| topic == THE_CORES_TOPIC) {
        return false;
    }
    let served = theirs.and_then(|theirs| theirs["topics"].as_array());
    topics.retain(|topic| {
        topic == THE_CORES_TOPIC || served.is_some_and(|served| served.contains(topic))
    });
    true
}

/// Narrows `ours` to `theirs`; `false` when nothing of it is served by both.
fn met(ours: &mut Value, theirs: &Value) -> bool {
    match (ours, theirs) {
        (Value::Object(ours), Value::Object(theirs)) => {
            ours.retain(|member, value| {
                theirs.get(member).is_some_and(|theirs| met(value, theirs))
            });
            true
        }
        (Value::Array(ours), Value::Array(theirs)) => {
            ours.retain(|item| !item.is_string() || theirs.contains(item));
            true
        }
        (Value::Number(ours), Value::Number(theirs)) => {
            if let (Some(a), Some(b)) = (ours.as_u64(), theirs.as_u64()) {
                *ours = a.min(b).into();
            }
            true
        }
        (Value::Bool(ours), Value::Bool(theirs)) => {
            *ours &= *theirs;
            true
        }
        (ours, theirs) => ours == theirs,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Answered by the hub from every server: left off a relayed server's entry, and met.
    const THE_HUBS: &[&str] = &[key::AGENT_LIST, key::SUBSCRIPTIONS];

    /// The keys that are no member of `capabilities._meta`.
    const NO_CAPABILITY: &[&str] = &[
        key::INITIALIZE,
        key::SEQ,
        key::ENTRY,
        key::USAGE,
        key::WORKTREE,
        key::START_KEY,
        key::PAGE,
        key::MARK,
        key::PARENT,
        key::ATTENTION,
        key::PENDING_ARCHIVE,
        key::DIFF,
        key::REFERENCES,
        key::SESSION_OPTIONS,
        key::SESSION,
        key::SESSION_NEW,
        key::SESSION_FORK,
        key::SESSION_REWIND,
        key::SESSION_LIST,
        key::SESSION_SET_TITLE,
        key::SESSION_SET_CONFIG_OPTION,
        key::SESSION_ARCHIVE,
        key::ARCHIVE_FORCE,
        key::GENERATE_TITLE,
        key::TOOL_CALL,
        key::PROMPT,
        key::MESSAGE,
        key::RESOURCE,
        key::LOCATION,
        key::DIFF_CHANGE,
        key::FORM,
        key::PROPERTY,
        key::ENUM_OPTION,
        key::CHOICE,
        key::OPTION,
        key::MEDIA,
        key::PERMISSION,
        key::ELICITATION,
    ];

    #[test]
    fn every_capability_key_is_routed_the_cores_or_the_hubs() {
        for name in key::ALL {
            let sorted = [ROUTED, THE_CORES, THE_HUBS]
                .iter()
                .any(|sort| sort.contains(name));
            assert_ne!(
                sorted,
                NO_CAPABILITY.contains(name),
                "{name}: a capability is routed, the core's or the hub's, and nothing else is"
            );
        }
    }

    fn core() -> Value {
        json!({
            "loadSession": true,
            "session": {"delete": {}, "fork": {},
                "_meta": {"sh.uniji/mark": {"marks": ["pinned", "set_aside"]}}},
            "_meta": {
                "sh.uniji/agents": [{"name": "claude", "command": "c"}],
                "sh.uniji/home": "/core",
                "sh.uniji/upload": {"maxSize": 100},
                "sh.uniji/accounts": {},
                "sh.uniji/subscriptions": {"topics": ["sessions", "accounts"]}
            }
        })
    }

    fn lean() -> Value {
        json!({
            "loadSession": false,
            "session": {"delete": {}, "_meta": {"sh.uniji/mark": {"marks": ["pinned"]}}},
            "_meta": {
                "sh.uniji/home": "/elsewhere",
                "sh.uniji/upload": {"maxSize": 50},
                "sh.uniji/subscriptions": {"topics": ["sessions"]}
            }
        })
    }

    #[test]
    fn a_capability_is_advertised_only_where_every_server_serves_it() {
        let mut capabilities = core();
        meet(&mut capabilities, &[lean()]);
        assert_eq!(
            capabilities,
            json!({
                "loadSession": false,
                "session": {"delete": {}, "_meta": {"sh.uniji/mark": {"marks": ["pinned"]}}},
                "_meta": {
                    "sh.uniji/agents": [{"name": "claude", "command": "c"}],
                    "sh.uniji/home": "/core",
                    "sh.uniji/upload": {"maxSize": 50},
                    "sh.uniji/subscriptions": {"topics": ["sessions"]}
                }
            })
        );
    }

    #[test]
    fn a_relayed_servers_entry_leaves_out_what_is_not_routed_to_it() {
        let mut theirs = lean();
        theirs["auth"] = json!({});
        theirs["_meta"]["sh.uniji/directories"] = json!({});
        for member in ["auth", "push", "agentList", "example"] {
            theirs["_meta"][format!("sh.uniji/{member}")] = json!({});
        }
        let served = serde_json::to_value(relayed(&theirs)).expect("encodes");
        assert_eq!(
            served,
            json!({
                "session": {"delete": {}, "_meta": {"sh.uniji/mark": {"marks": ["pinned"]}}},
                "_meta": {
                    "sh.uniji/home": "/elsewhere",
                    "sh.uniji/upload": {"maxSize": 50},
                    "sh.uniji/directories": {}
                }
            })
        );
    }

    #[test]
    fn a_relayed_server_with_nothing_routed_to_it_sends_no_meta() {
        let theirs = json!({"session": {}, "_meta": {"sh.uniji/agents": []}});
        assert_eq!(
            serde_json::to_value(relayed(&theirs)).expect("encodes"),
            json!({"session": {}})
        );
    }

    #[test]
    fn the_accounts_of_any_server_are_the_connections() {
        let mut ours = lean();
        join(&mut ours, &[lean()]);
        assert_eq!(ours, lean());

        let mut theirs = core();
        theirs["_meta"]["sh.uniji/accounts"] = json!({"role": "usage"});
        join(&mut ours, &[lean(), theirs]);
        let mut expected = lean();
        expected["_meta"]["sh.uniji/accounts"] = json!({});
        expected["_meta"]["sh.uniji/subscriptions"]["topics"] = json!(["sessions", "accounts"]);
        assert_eq!(ours, expected);
    }

    #[test]
    fn sign_in_stays_the_cores_with_its_topic() {
        let mut ours = core();
        ours["_meta"]["sh.uniji/auth"] = json!({});
        ours["_meta"]["sh.uniji/subscriptions"]["topics"] = json!(["sessions", "auth"]);
        meet(&mut ours, &[lean()]);
        assert_eq!(ours["_meta"]["sh.uniji/auth"], json!({}));
        assert_eq!(
            ours["_meta"]["sh.uniji/subscriptions"]["topics"],
            json!(["sessions", "auth"])
        );

        let mut without = core();
        let mut theirs = lean();
        theirs["_meta"]["sh.uniji/auth"] = json!({});
        meet(&mut without, &[theirs]);
        assert_eq!(without["_meta"].get("sh.uniji/auth"), None);
    }

    #[test]
    fn nothing_relayed_leaves_the_cores_capabilities_whole() {
        let mut capabilities = core();
        meet(&mut capabilities, &[]);
        assert_eq!(capabilities, core());
    }

    #[test]
    fn a_server_advertising_nothing_leaves_only_the_cores_own() {
        let mut capabilities = core();
        meet(&mut capabilities, &[json!({})]);
        assert_eq!(
            capabilities,
            json!({"_meta": {
                "sh.uniji/agents": [{"name": "claude", "command": "c"}],
                "sh.uniji/home": "/core"
            }})
        );
    }
}
