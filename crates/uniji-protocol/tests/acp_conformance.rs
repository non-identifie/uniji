//! Every canonical frame (`frames/`) of a method ACP also names is validated
//! against ACP's own schema (`crates/uniji-protocol/schema/acp.json`). A
//! mismatch passes only when [`DEPARTURES`] maps it to an entry of
//! `docs/protocol/departures.md`. That the entry exists is checked outside this
//! crate, since the page is not packaged with it.

// allow-expect-in-tests covers only `#[test]` functions, and a helper panicking
// is how a test reports a broken fixture.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::LazyLock;

use serde_json::{Map, Value};

#[path = "support/json_schema.rs"]
mod json_schema;

use json_schema::Validator;

const ACP: &str = include_str!("../schema/acp.json");
const META: &str = include_str!("../schema/meta.json");

static VALIDATOR: LazyLock<Validator> = LazyLock::new(|| Validator::new(&[("acp.json", ACP)]));

/// Each known mismatch: the frame, the JSON pointer into it that fails, and
/// the `departures.md` entry that allows it.
const DEPARTURES: &[(&str, &str, &str)] = &[(
    "response.session-list+null-cwd",
    "/result/sessions/0/cwd",
    "D1",
)];

/// Values the wire carries that no canonical frame holds: a frame, named
/// `<base>+<variant>`, is `<base>` with the pointer set to the value.
const VARIANTS: &[(&str, &str, &str, Value)] = &[(
    "response.session-list",
    "null-cwd",
    "/result/sessions/0/cwd",
    Value::Null,
)];

/// The floor under how many frames are read against ACP, so a run that
/// stopped finding them cannot pass by comparing nothing.
const MIN_VALIDATED: usize = 35;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Mismatch {
    frame: String,
    path: String,
    reason: String,
}

fn acp_defs() -> Map<String, Value> {
    let acp: Value = serde_json::from_str(ACP).expect("acp.json parses");
    acp["$defs"].as_object().expect("a $defs table").clone()
}

fn acp_methods() -> BTreeSet<String> {
    let meta: Value = serde_json::from_str(META).expect("meta.json parses");
    meta["acp_methods"]
        .as_array()
        .expect("an acp_methods list")
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

fn acp_payload(defs: &Map<String, Value>, method: &str, result: bool) -> Option<String> {
    defs.iter()
        .find(|(name, def)| def["x-method"] == method && name.ends_with("Response") == result)
        .map(|(name, _)| name.clone())
}

/// `Err` names a frame of an ACP method whose role ACP gives no type at all.
type Reading = Result<(&'static str, String), String>;

fn reading(
    name: &str,
    frame: &Value,
    defs: &Map<String, Value>,
    acp: &BTreeSet<String>,
) -> Option<Reading> {
    if frame.get("error").is_some() {
        return Some(Ok(("/error", "Error".to_owned())));
    }
    if let Some(method) = frame["method"].as_str() {
        if !acp.contains(method) {
            return None;
        }
        return Some(
            acp_payload(defs, method, false)
                .map(|def| ("/params", def))
                .ok_or_else(|| format!("ACP defines no params for `{method}`")),
        );
    }
    let stem = name.strip_prefix("response.")?.split('+').next()?;
    let method = acp.iter().find(|method| method.replace('/', "-") == stem)?;
    Some(
        acp_payload(defs, method, true)
            .map(|def| ("/result", def))
            .ok_or_else(|| format!("ACP defines no result for `{method}`")),
    )
}

fn frames() -> Vec<(String, Value)> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("frames");
    let mut frames: Vec<(String, Value)> = std::fs::read_dir(&dir)
        .expect("frames/ is readable")
        .map(|entry| entry.expect("a dir entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .map(|path| {
            let name = path
                .file_stem()
                .and_then(|s| s.to_str())
                .expect("a frame name");
            let text = std::fs::read_to_string(&path).expect("a readable frame");
            let frame = serde_json::from_str(&text).expect("a frame parses");
            (name.to_owned(), frame)
        })
        .collect();
    let variants: Vec<(String, Value)> = VARIANTS
        .iter()
        .map(|(base, variant, pointer, value)| {
            let (_, frame) = frames
                .iter()
                .find(|(name, _)| name == base)
                .unwrap_or_else(|| panic!("no frame `{base}` for the `{variant}` variant"));
            (
                format!("{base}+{variant}"),
                with(frame, pointer, value.clone()),
            )
        })
        .collect();
    frames.extend(variants);
    frames.sort_by(|a, b| a.0.cmp(&b.0));
    frames
}

fn with(frame: &Value, pointer: &str, value: Value) -> Value {
    let mut frame = frame.clone();
    *frame
        .pointer_mut(pointer)
        .unwrap_or_else(|| panic!("`{pointer}` is not in the frame")) = value;
    frame
}

fn mismatches_of(
    name: &str,
    frame: &Value,
    defs: &Map<String, Value>,
    acp: &BTreeSet<String>,
) -> Option<Vec<Mismatch>> {
    let mismatch = |path: String, reason: String| Mismatch {
        frame: name.to_owned(),
        path,
        reason,
    };
    match reading(name, frame, defs, acp)? {
        Err(reason) => Some(vec![mismatch(String::new(), reason)]),
        Ok((pointer, def)) => {
            let payload = frame.pointer(pointer).expect("the payload is in the frame");
            let schema = serde_json::json!({ "$ref": format!("#/$defs/{def}") });
            let mut found: Vec<Mismatch> = VALIDATOR
                .errors("acp.json", &schema, payload, pointer)
                .into_iter()
                .map(|(path, reason)| mismatch(path, reason))
                .collect();
            found.sort();
            found.dedup();
            Some(found)
        }
    }
}

fn departure_for(mismatch: &Mismatch) -> Option<&'static str> {
    DEPARTURES
        .iter()
        .find(|(frame, path, _)| *frame == mismatch.frame && *path == mismatch.path)
        .map(|(_, _, anchor)| *anchor)
}

#[test]
fn every_acp_frame_matches_acp_or_a_listed_departure() {
    let defs = acp_defs();
    let acp = acp_methods();
    let mut validated = 0;
    let mut unlisted = Vec::new();
    let mut used = BTreeSet::new();
    for (name, frame) in frames() {
        let Some(found) = mismatches_of(&name, &frame, &defs, &acp) else {
            continue;
        };
        validated += 1;
        for mismatch in found {
            if departure_for(&mismatch).is_some() {
                used.insert((mismatch.frame.clone(), mismatch.path.clone()));
            } else {
                unlisted.push(mismatch);
            }
        }
    }
    assert!(
        validated >= MIN_VALIDATED,
        "only {validated} frames were read against acp.json"
    );
    let report: Vec<String> = unlisted
        .iter()
        .map(|m| format!("{}.json {}: {}", m.frame, m.path, m.reason))
        .collect();
    assert!(
        unlisted.is_empty(),
        "frames depart from acp.json without an entry in DEPARTURES and \
         docs/protocol/departures.md:\n{}",
        report.join("\n")
    );
    let stale: Vec<_> = DEPARTURES
        .iter()
        .filter(|(frame, path, _)| !used.contains(&((*frame).to_owned(), (*path).to_owned())))
        .collect();
    assert!(
        stale.is_empty(),
        "DEPARTURES rows that match no mismatch: {stale:?}"
    );
}

fn frame(name: &str) -> Value {
    let (_, frame) = frames()
        .into_iter()
        .find(|(held, _)| held == name)
        .unwrap_or_else(|| panic!("no frame `{name}`"));
    frame
}

#[test]
fn a_frame_that_drifts_from_acp_is_named_with_its_path() {
    let defs = acp_defs();
    let acp = acp_methods();
    let drifted = with(
        &frame("response.session-new"),
        "/result/sessionId",
        Value::from(7),
    );
    let found =
        mismatches_of("response.session-new", &drifted, &defs, &acp).expect("session/new is ACP's");
    assert_eq!(
        found
            .iter()
            .map(|m| (m.frame.as_str(), m.path.as_str()))
            .collect::<Vec<_>>(),
        [("response.session-new", "/result/sessionId")],
        "{found:?}"
    );
    assert_eq!(departure_for(&found[0]), None);
}

#[test]
fn a_null_cwd_on_the_session_row_is_departure_d1() {
    let defs = acp_defs();
    let acp = acp_methods();
    let name = "response.session-list+null-cwd";
    let found = mismatches_of(name, &frame(name), &defs, &acp).expect("session/list is ACP's");
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].path, "/result/sessions/0/cwd");
    assert_eq!(departure_for(&found[0]), Some("D1"));
}

#[test]
fn a_frame_of_a_uniji_method_is_not_read_against_acp() {
    let defs = acp_defs();
    let acp = acp_methods();
    let name = "response._sh.uniji-session-page";
    assert!(mismatches_of(name, &frame(name), &defs, &acp).is_none());
}
