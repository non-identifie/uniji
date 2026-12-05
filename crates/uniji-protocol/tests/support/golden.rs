//! The serialized shape of each specimen, pinned against a checked-in golden.

// Each test binary that includes this module uses a different part of it.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::Path;

use serde::Serialize;
use serde_json::Value;

/// One specimen's recorded shape, keyed by the name it is filed under.
///
/// A [`BTreeMap`] so the rendering is sorted and two runs produce byte-identical
/// output — a golden that reorders itself is a golden nobody reviews.
#[derive(Default)]
pub(crate) struct Snapshot(pub(crate) BTreeMap<String, String>);

impl Snapshot {
    /// Record a value's structural shape — an object's key set, recursively,
    /// with scalars reduced to their JSON type.
    ///
    /// The reduction is the point: a `title` of `"a"` and one of `"b"` are the
    /// same wire shape, so the golden must not move when a specimen's filler
    /// text changes. What it must move on is a key appearing, vanishing, or
    /// being renamed.
    pub(crate) fn shape(&mut self, name: &str, value: &impl Serialize) {
        let json = serde_json::to_value(value).expect("specimen must serialize");
        self.insert(name, render_shape(&json));
    }

    /// Record a value's exact serialization, for types whose wire contract *is*
    /// the literal.
    ///
    /// [`Snapshot::shape`] would reduce a variant's spelling to `string` and let
    /// a rename through unnoticed, which is the opposite of what a client needs
    /// from a closed set of variant spellings.
    pub(crate) fn literal(&mut self, name: &str, value: &impl Serialize) {
        let json = serde_json::to_value(value).expect("specimen must serialize");
        self.insert(name, json.to_string());
    }

    pub(crate) fn insert(&mut self, name: &str, rendered: String) {
        assert!(
            self.0.insert(name.to_string(), rendered).is_none(),
            "two specimens filed under {name:?} — the second would silently \
             replace the first, so the shape it was meant to pin goes unchecked"
        );
    }

    pub(crate) fn render(&self, header: &str) -> String {
        let mut out = String::from(header);
        for (name, shape) in &self.0 {
            out.push_str(name);
            out.push_str(" = ");
            out.push_str(shape);
            out.push('\n');
        }
        out
    }
}

/// Render a value's shape: object key sets recursively, scalars as their type.
///
/// Keys are sorted explicitly rather than trusted to `serde_json::Map`'s
/// ordering, which is insertion-ordered under the `preserve_order` feature. The
/// guard should not start failing because a dependency turned a feature on.
pub(crate) fn render_shape(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let mut fields: Vec<String> = map
                .iter()
                .map(|(key, nested)| format!("{key}:{}", render_shape(nested)))
                .collect();
            fields.sort();
            format!("{{{}}}", fields.join(","))
        }
        // Only the first element: a wire array holds one type, so a second would restate it.
        Value::Array(items) => match items.first() {
            Some(first) => format!("[{}]", render_shape(first)),
            None => "[]".to_string(),
        },
        Value::String(_) => "string".to_string(),
        Value::Number(_) => "number".to_string(),
        Value::Bool(_) => "bool".to_string(),
        Value::Null => "null".to_string(),
    }
}

/// Parse a golden into its entries, refusing anything that does not parse.
///
/// A tolerated unparsable line is a pinned shape that quietly stops being
/// compared, so there is no lenient mode here.
pub(crate) fn parse_golden(golden: &str) -> Result<BTreeMap<String, String>, String> {
    let mut entries = BTreeMap::new();
    for (index, line) in golden.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((name, shape)) = line.split_once(" = ") else {
            return Err(format!(
                "golden line {} does not parse as `name = shape`: {line:?}",
                index + 1
            ));
        };
        if entries
            .insert(name.trim().to_string(), shape.trim().to_string())
            .is_some()
        {
            return Err(format!(
                "golden line {} repeats {name:?} — one of the two is not being \
                 compared to anything",
                index + 1
            ));
        }
    }
    Ok(entries)
}

/// Compare a snapshot to a golden, refusing the degenerate agreements first.
///
/// An empty snapshot and an empty golden agree perfectly, and so do a gutted
/// snapshot and a golden regenerated from it; both would pass a plain set
/// comparison while checking nothing. Those are ruled out before any comparison
/// happens, so agreement is only ever reported about a guard holding something.
pub(crate) fn verify(
    snapshot: &Snapshot,
    golden: &str,
    min_specimens: usize,
    regenerate: &str,
) -> Result<(), String> {
    let expected = parse_golden(golden)?;

    if expected.is_empty() {
        return Err("the golden pins no shapes — it is empty, or entirely \
                    comments. Nothing is being compared."
            .to_string());
    }
    if snapshot.0.is_empty() {
        return Err("the snapshot recorded no specimens. Nothing is being \
                    compared."
            .to_string());
    }
    if snapshot.0.len() < min_specimens {
        return Err(format!(
            "the snapshot recorded {} specimens, below the floor of \
             {min_specimens}. Coverage was removed; regenerating the golden \
             would hide that rather than fix it.",
            snapshot.0.len()
        ));
    }

    let mut problems = Vec::new();
    for (name, shape) in &snapshot.0 {
        match expected.get(name) {
            None => problems.push(format!("+ {name}\n    now: {shape}")),
            Some(pinned) if pinned != shape => {
                problems.push(format!("~ {name}\n    was: {pinned}\n    now: {shape}"));
            }
            Some(_) => {}
        }
    }
    for name in expected.keys() {
        if !snapshot.0.contains_key(name) {
            problems.push(format!("- {name}\n    was: {}", expected[name]));
        }
    }

    if problems.is_empty() {
        return Ok(());
    }
    problems.sort();
    Err(format!(
        "the wire shape changed:\n\n{}\n\nEvery line above is a client that has \
         to be told — a client outside this crate hand-writes these types. If \
         the change is intended, tell them, then regenerate:\n\n    {regenerate}",
        problems.join("\n")
    ))
}

/// Rewrites the golden at `path` under `UPDATE_WIRE_GOLDEN`, and otherwise compares.
pub(crate) fn check_golden(
    snapshot: &Snapshot,
    path: &Path,
    header: &str,
    min_specimens: usize,
    regenerate: &str,
) {
    if std::env::var_os("UPDATE_WIRE_GOLDEN").is_some() {
        std::fs::write(path, snapshot.render(header)).expect("the golden is writable");
        return;
    }
    let golden = std::fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("{} reads: {error}", path.display()));
    if let Err(problem) = verify(snapshot, &golden, min_specimens, regenerate) {
        panic!("{problem}");
    }
}
