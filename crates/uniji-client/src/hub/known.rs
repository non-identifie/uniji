//! The rows a relayed server last made known, so a list can still show them while its link is
//! down, read as last known.
//!
//! One set per server, by session id, filled by its list answers and kept current by its row
//! events. A list served from it applies that list's own `cwd` and `archived` filters, so any
//! filter reads the same set.

use serde_json::Value;

use uniji_protocol::meta::key;

#[derive(Debug, Default)]
pub(super) struct KnownRows {
    rows: Vec<Value>,
}

impl KnownRows {
    /// A list answer's rows, under the params it was asked with. A list that filtered nothing
    /// is the whole set; any other only adds and replaces.
    pub(super) fn listed(&mut self, params: Option<&Value>, rows: &[Value]) {
        if filters_nothing(params) {
            self.rows.clear();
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

    fn ids(rows: &[Value]) -> Vec<&str> {
        rows.iter().filter_map(id).collect()
    }

    #[test]
    fn a_list_reads_the_set_through_its_own_filters() {
        let mut known = KnownRows::default();
        known.listed(
            Some(&json!({"archived": "include"})),
            &[
                row("a", "/w", false),
                row("b", "/w/x", true),
                row("c", "/x", false),
            ],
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
        known.listed(None, &[row("a", "/w", false)]);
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
        known.listed(None, &[row("a", "/w", false)]);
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
        known.listed(None, &[row("a", "/w", false), row("b", "/x", false)]);
        known.listed(Some(&json!({"cwd": "/w"})), &[row("a", "/w", false)]);
        assert_eq!(ids(&known.matching(None)), ["a", "b"]);
    }
}
