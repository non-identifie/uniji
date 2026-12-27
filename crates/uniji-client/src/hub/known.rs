//! The rows a relayed server last made known, so a list can still show them while its link is
//! down, read as last known.
//!
//! One set per server, by session id, filled by its list answers and kept current by its row
//! events. A list served from it applies that list's own `cwd` and `archived` filters, so any
//! filter reads the same set.

use serde_json::Value;

use uniji_protocol::initialize::AgentCapabilities;
use uniji_protocol::meta::key;

use crate::merge::Reaching;

#[derive(Debug, Default)]
pub(super) struct KnownRows {
    rows: Vec<Value>,
    /// The listed servers behind its rows, from its handshake.
    reaching: Reaching,
}

impl KnownRows {
    /// The server's handshake, which says which listed server runs each of its sessions.
    pub(super) fn greeted(&mut self, accepted: &Value) {
        let capabilities = accepted["capabilities"].clone();
        if let Ok(capabilities) = serde_json::from_value::<AgentCapabilities>(capabilities) {
            self.reaching = Reaching::of(&capabilities);
        }
    }

    /// A list answer, under the params it was asked with. A whole list that filtered nothing
    /// is the whole set; a partial or filtered one only adds and replaces.
    pub(super) fn listed(&mut self, params: Option<&Value>, answer: &Value) {
        let Some(rows) = answer["sessions"].as_array() else {
            return;
        };
        let partial = answer["_meta"][key::SESSION_LIST]["partial"] == Value::Bool(true);
        if !partial && filters_nothing(params) {
            self.rows.clear();
        }
        if partial && let Some(named) = partial_backends(answer) {
            let admitted: Vec<String> = self
                .matching(params)
                .iter()
                .filter_map(id)
                .map(str::to_string)
                .collect();
            let gone = |known: &Value| {
                let session = id(known).unwrap_or_default();
                let agent = state_of(known)
                    .and_then(|meta| meta.get("agent"))
                    .and_then(Value::as_str);
                admitted.iter().any(|held| held == session)
                    && !rows.iter().any(|row| id(row) == Some(session))
                    && !self
                        .reaching
                        .may_yet_arrive(agent.unwrap_or_default(), Some(&named))
            };
            let kept: Vec<Value> = self
                .rows
                .iter()
                .filter(|known| !gone(known))
                .cloned()
                .collect();
            self.rows = kept;
        }
        for row in rows {
            self.put(row.clone(), false);
        }
    }

    /// A pushed row. One with no `state` keeps the state held, or reads `idle` over none, as
    /// the protocol's merge table has it.
    pub(super) fn changed(&mut self, row: &Value) {
        self.put(row.clone(), true);
    }

    pub(super) fn deleted(&mut self, session: &str) {
        self.rows.retain(|row| id(row) != Some(session));
    }

    /// `session`'s row, as its server sent it.
    pub(super) fn row(&self, session: &str) -> Option<&Value> {
        self.rows.iter().find(|row| id(row) == Some(session))
    }

    /// The rows a list asked with `params` would hold.
    pub(super) fn matching(&self, params: Option<&Value>) -> Vec<Value> {
        let cwd = params
            .and_then(|params| params.get("cwd"))
            .and_then(Value::as_str);
        let archived = params
            .and_then(|params| params.get("archived"))
            .and_then(Value::as_str)
            .unwrap_or("exclude");
        self.rows
            .iter()
            .filter(|row| {
                cwd.is_none_or(|cwd| {
                    row.get("cwd")
                        .and_then(Value::as_str)
                        .is_some_and(|held| same_path(held, cwd))
                })
            })
            .filter(|row| {
                let is_archived = state_of(row)
                    .and_then(|meta| meta.get("archivedAt"))
                    .is_some_and(|at| !at.is_null());
                match archived {
                    "only" => is_archived,
                    "include" => true,
                    _ => !is_archived,
                }
            })
            .cloned()
            .collect()
    }

    fn put(&mut self, mut row: Value, pushed: bool) {
        let Some(session) = id(&row).map(str::to_string) else {
            return;
        };
        let held = self
            .rows
            .iter()
            .position(|known| id(known) == Some(&session));
        if pushed && state_of(&row).is_some_and(|meta| meta.get("state").is_none()) {
            let kept = held
                .and_then(|at| state_of(&self.rows[at]))
                .and_then(|meta| meta.get("state"))
                .cloned()
                .unwrap_or_else(|| Value::String("idle".to_string()));
            row["_meta"][key::SESSION]["state"] = kept;
        }
        match held {
            Some(at) => self.rows[at] = row,
            None if pushed => self.rows.insert(0, row),
            None => self.rows.push(row),
        }
    }
}

/// The listed servers a partial answer names partial; `None` when it names none.
fn partial_backends(answer: &Value) -> Option<Vec<String>> {
    serde_json::from_value(answer["_meta"][key::SESSION_LIST]["partialBackends"].clone()).ok()
}

fn id(row: &Value) -> Option<&str> {
    row.get("sessionId").and_then(Value::as_str)
}

fn state_of(row: &Value) -> Option<&Value> {
    row.get("_meta")?
        .get(key::SESSION)
        .filter(|meta| meta.is_object())
}

fn filters_nothing(params: Option<&Value>) -> bool {
    params.is_some_and(|params| {
        params.get("cwd").is_none_or(Value::is_null)
            && params.get("archived").and_then(Value::as_str) == Some("include")
    })
}

/// Paths equal component by component: a repeated or trailing `/` and a `.` make no
/// difference, and nothing else is normalised (`session-setup.md`, § Listing sessions).
fn same_path(a: &str, b: &str) -> bool {
    let parts = |path: &str| {
        path.split('/')
            .filter(|part| !part.is_empty() && *part != ".")
            .map(str::to_string)
            .collect::<Vec<_>>()
    };
    a.starts_with('/') == b.starts_with('/') && parts(a) == parts(b)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn row(id: &str, cwd: &str, archived: bool) -> Value {
        json!({"sessionId": id, "cwd": cwd, "_meta": {"sh.uniji/session": {
            "state": "running", "archivedAt": if archived { json!(1) } else { Value::Null }}}})
    }

    fn answer(rows: &[Value]) -> Value {
        json!({"sessions": rows})
    }

    fn ids(rows: &[Value]) -> Vec<&str> {
        rows.iter().filter_map(id).collect()
    }

    #[test]
    fn a_partial_answer_drops_only_what_its_whole_parts_left_out() {
        let mut known = KnownRows::default();
        known.greeted(&json!({"protocolVersion": 1, "capabilities": {"_meta": {
            "sh.uniji/backends": [{"id": "own", "name": "Own", "kind": "uniji", "link": "live"},
                {"id": "far", "name": "Far", "kind": "uniji", "link": "down"}],
            "sh.uniji/agents": [{"name": "far/claude", "command": "c", "available": false,
                "backend": "far"}]}}}));
        let on = |id: &str, agent: &str| {
            json!({"sessionId": id, "cwd": "/w", "_meta": {"sh.uniji/session": {
                "state": "idle", "agent": agent}}})
        };
        let include = json!({"archived": "include"});
        known.listed(
            Some(&include),
            &answer(&[
                on("kept", "claude"),
                on("gone", "claude"),
                on("far-1", "far/claude"),
            ]),
        );

        known.listed(
            None,
            &json!({"sessions": [on("kept", "claude")], "_meta": {
            "sh.uniji/sessionList": {"partial": true, "partialBackends": ["far"]}}}),
        );

        assert_eq!(ids(&known.matching(Some(&include))), ["kept", "far-1"]);
    }

    #[test]
    fn a_list_reads_the_set_through_its_own_filters() {
        let mut known = KnownRows::default();
        known.listed(
            Some(&json!({"archived": "include"})),
            &answer(&[
                row("a", "/w", false),
                row("b", "/w/x", true),
                row("c", "/x", false),
            ]),
        );
        assert_eq!(ids(&known.matching(None)), ["a", "c"]);
        assert_eq!(
            ids(&known.matching(Some(&json!({"archived": "only"})))),
            ["b"]
        );
        assert_eq!(
            ids(&known.matching(Some(&json!({"cwd": "/w/./", "archived": "include"})))),
            ["a"]
        );
    }

    #[test]
    fn a_pushed_row_joins_moves_and_leaves() {
        let mut known = KnownRows::default();
        known.listed(None, &answer(&[row("a", "/w", false)]));
        known.changed(&row("new", "/w", false));
        known.changed(&row("a", "/w", true));
        assert_eq!(ids(&known.matching(None)), ["new"]);
        assert_eq!(
            ids(&known.matching(Some(&json!({"archived": "only"})))),
            ["a"]
        );
        known.deleted("new");
        assert_eq!(ids(&known.matching(None)), Vec::<&str>::new());
    }

    #[test]
    fn a_pushed_row_with_no_state_keeps_the_one_held_or_reads_idle() {
        let mut known = KnownRows::default();
        known.listed(None, &answer(&[row("a", "/w", false)]));
        let stateless = |id: &str| {
            json!({"sessionId": id, "cwd": "/w",
            "_meta": {"sh.uniji/session": {"archivedAt": null}}})
        };
        known.changed(&stateless("a"));
        known.changed(&stateless("b"));
        let states: Vec<_> = known
            .matching(None)
            .iter()
            .map(|row| row["_meta"]["sh.uniji/session"]["state"].clone())
            .collect();
        assert_eq!(states, [json!("idle"), json!("running")]);
    }

    #[test]
    fn a_filtered_list_adds_without_dropping_the_rest() {
        let mut known = KnownRows::default();
        known.listed(
            None,
            &answer(&[row("a", "/w", false), row("b", "/x", false)]),
        );
        known.listed(
            Some(&json!({"cwd": "/w"})),
            &answer(&[row("a", "/w", false)]),
        );
        assert_eq!(ids(&known.matching(None)), ["a", "b"]);
    }

    #[test]
    fn a_partial_list_adds_without_dropping_the_rest() {
        let mut known = KnownRows::default();
        let everything = json!({"archived": "include"});
        known.listed(
            Some(&everything),
            &answer(&[row("a", "/w", false), row("b", "/x", false)]),
        );
        let partial = json!({"sessions": [row("a", "/w", false)],
            "_meta": {"sh.uniji/sessionList": {"partial": true}}});
        known.listed(Some(&everything), &partial);
        assert_eq!(ids(&known.matching(None)), ["a", "b"]);
    }
}
