//! A change that breaks a peer moves the version: the schema, the method table and the
//! canonical frames are compared with the last exported snapshot, under `exported/`.
//! docs/protocol/extensibility.md

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};
use uniji_protocol::initialize::protocol_version;
use uniji_protocol::version::UnijiVersion;

#[derive(Debug, Default, PartialEq, Eq)]
struct Changes {
    breaks: Vec<String>,
    additions: Vec<String>,
}

impl Changes {
    fn broke(&mut self, at: &str, what: impl std::fmt::Display) {
        self.breaks.push(format!("{at}: {what}"));
    }

    fn added(&mut self, at: &str, what: impl std::fmt::Display) {
        self.additions.push(format!("{at}: {what}"));
    }
}

fn compare_schema(was: &Value, now: &Value, at: &str, changes: &mut Changes) {
    let (Some(was), Some(now)) = (was.as_object(), now.as_object()) else {
        if was != now {
            changes.broke(at, format!("{was} became {now}"));
        }
        return;
    };
    for word in [
        "type",
        "const",
        "$ref",
        "format",
        "pattern",
        "minimum",
        "maximum",
        "exclusiveMinimum",
        "exclusiveMaximum",
        "multipleOf",
        "minLength",
        "maxLength",
        "minItems",
        "maxItems",
        "uniqueItems",
        "minProperties",
        "maxProperties",
    ] {
        if was.get(word) != now.get(word) {
            changes.broke(at, format!("`{word}` changed"));
        }
    }
    compare_enum(was, now, at, changes);
    compare_required(was, now, at, changes);
    compare_members(was, now, "properties", at, changes);
    compare_members(was, now, "$defs", at, changes);
    for word in ["items", "additionalProperties", "not"] {
        if let (Some(was), Some(now)) = (was.get(word), now.get(word)) {
            compare_schema(was, now, &format!("{at}.{word}"), changes);
        }
    }
    for word in ["oneOf", "anyOf", "allOf"] {
        compare_variants(was, now, word, at, changes);
    }
}

fn compare_enum(
    was: &Map<String, Value>,
    now: &Map<String, Value>,
    at: &str,
    changes: &mut Changes,
) {
    let values = |schema: &Map<String, Value>| -> Option<BTreeSet<String>> {
        Some(
            schema
                .get("enum")?
                .as_array()?
                .iter()
                .map(Value::to_string)
                .collect(),
        )
    };
    match (values(was), values(now)) {
        (Some(was), Some(now)) => {
            for gone in was.difference(&now) {
                changes.broke(at, format!("enum value {gone} removed"));
            }
            for new in now.difference(&was) {
                changes.added(at, format!("enum value {new}"));
            }
        }
        (None, Some(_)) => changes.broke(at, "now an enum"),
        (Some(_), None) => changes.added(at, "no longer an enum"),
        (None, None) => {}
    }
}

fn names(schema: &Map<String, Value>, word: &str) -> BTreeSet<String> {
    match schema.get(word) {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        Some(Value::Object(members)) => members.keys().cloned().collect(),
        _ => BTreeSet::new(),
    }
}

fn compare_required(
    was: &Map<String, Value>,
    now: &Map<String, Value>,
    at: &str,
    changes: &mut Changes,
) {
    for new in names(now, "required").difference(&names(was, "required")) {
        changes.broke(at, format!("`{new}` now required"));
    }
}

fn compare_members(
    was: &Map<String, Value>,
    now: &Map<String, Value>,
    word: &str,
    at: &str,
    changes: &mut Changes,
) {
    let empty = Map::new();
    let was = was.get(word).and_then(Value::as_object).unwrap_or(&empty);
    let now = now.get(word).and_then(Value::as_object).unwrap_or(&empty);
    for (name, was) in was {
        match now.get(name) {
            Some(now) => compare_schema(was, now, &format!("{at}/{name}"), changes),
            None => changes.broke(&format!("{at}.{word}"), format!("`{name}` removed")),
        }
    }
    for name in now.keys().filter(|name| !was.contains_key(*name)) {
        changes.added(&format!("{at}.{word}"), format!("`{name}`"));
    }
}

/// What names a variant wherever it sits: its own `const`, or its tag member's.
fn constant(variant: &Value) -> Option<Value> {
    variant.get("const").cloned().or_else(|| {
        variant
            .get("properties")?
            .as_object()?
            .values()
            .find_map(|member| member.get("const").cloned())
    })
}

fn compare_variants(
    was: &Map<String, Value>,
    now: &Map<String, Value>,
    word: &str,
    at: &str,
    changes: &mut Changes,
) {
    let none = Vec::new();
    let was = was.get(word).and_then(Value::as_array).unwrap_or(&none);
    let now = now.get(word).and_then(Value::as_array).unwrap_or(&none);
    let (was_constants, was): (Vec<_>, Vec<_>) =
        was.iter().partition(|each| constant(each).is_some());
    let (now_constants, now): (Vec<_>, Vec<_>) =
        now.iter().partition(|each| constant(each).is_some());
    for was in &was_constants {
        let value = constant(was).unwrap_or_default();
        match now_constants
            .iter()
            .find(|now| constant(now).as_ref() == Some(&value))
        {
            Some(now) => compare_schema(was, now, &format!("{at}.{word}[{value}]"), changes),
            None => changes.broke(at, format!("{word} {value} removed")),
        }
    }
    for now in &now_constants {
        let value = constant(now).unwrap_or_default();
        if !was_constants
            .iter()
            .any(|was| constant(was).as_ref() == Some(&value))
        {
            changes.added(at, format!("{word} {value}"));
        }
    }
    for (index, was) in was.iter().enumerate() {
        match now.get(index) {
            Some(now) => compare_schema(was, now, &format!("{at}.{word}[{index}]"), changes),
            None => changes.broke(at, format!("{word}[{index}] removed")),
        }
    }
    for index in was.len()..now.len() {
        changes.added(at, format!("{word}[{index}]"));
    }
}

fn compare_names(was: &Value, now: &Value, table: &str, changes: &mut Changes) {
    let empty = Map::new();
    let entries = |meta: &'_ Value| {
        meta.get(table)
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_else(|| empty.clone())
    };
    let (was, now) = (entries(was), entries(now));
    for (name, entry) in &was {
        match now.get(name) {
            None => changes.broke(table, format!("`{name}` no longer served")),
            Some(other) if other != entry => {
                changes.broke(table, format!("`{name}` now carries {other}, was {entry}"));
            }
            Some(_) => {}
        }
    }
    for name in now.keys().filter(|name| !was.contains_key(*name)) {
        changes.added(table, format!("`{name}`"));
    }
}

fn compare_frame(was: &Value, now: &Value, at: &str, changes: &mut Changes) {
    match (was, now) {
        (Value::Object(was), Value::Object(now)) => {
            for (key, was) in was {
                match now.get(key) {
                    Some(now) => compare_frame(was, now, &format!("{at}.{key}"), changes),
                    None => changes.broke(at, format!("`{key}` gone")),
                }
            }
            for key in now.keys().filter(|key| !was.contains_key(*key)) {
                changes.added(at, format!("`{key}`"));
            }
        }
        (Value::Array(was), Value::Array(now)) => {
            for (index, (was, now)) in was.iter().zip(now).enumerate() {
                compare_frame(was, now, &format!("{at}[{index}]"), changes);
            }
        }
        (was, now) if json_type(was) != json_type(now) => {
            changes.broke(
                at,
                format!("a {} became a {}", json_type(was), json_type(now)),
            );
        }
        _ => {}
    }
}

const fn json_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

struct Wire {
    schema: Value,
    acp: Value,
    meta: Value,
    frames: Vec<(String, Value)>,
}

impl Wire {
    fn read(schema_dir: &Path, frames_dir: &Path) -> Self {
        let frames = frame_names(frames_dir)
            .into_iter()
            .map(|name| {
                let frame = read_json(&frames_dir.join(&name));
                (name, frame)
            })
            .collect();
        Self {
            schema: read_json(&schema_dir.join("schema.json")),
            acp: read_json(&schema_dir.join("acp.json")),
            meta: read_json(&schema_dir.join("meta.json")),
            frames,
        }
    }

    fn version(&self) -> UnijiVersion {
        self.meta["protocol_version"]
            .as_str()
            .and_then(|text| text.parse().ok())
            .unwrap_or_else(|| panic!("meta.json names no protocol_version"))
    }

    fn changes_to(&self, now: &Self) -> Changes {
        let mut changes = Changes::default();
        compare_schema(&self.schema, &now.schema, "schema", &mut changes);
        compare_schema(&self.acp, &now.acp, "acp.json", &mut changes);
        compare_names(&self.meta, &now.meta, "methods", &mut changes);
        compare_names(&self.meta, &now.meta, "notifications", &mut changes);
        for (name, was) in &self.frames {
            match now.frames.iter().find(|(other, _)| other == name) {
                Some((_, now)) => compare_frame(was, now, name, &mut changes),
                None => changes.broke(name, "frame removed"),
            }
        }
        for (name, _) in &now.frames {
            if !self.frames.iter().any(|(other, _)| other == name) {
                changes.added(name, "new frame");
            }
        }
        changes
    }
}

fn frame_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap_or_else(|error| panic!("{} reads: {error}", dir.display()))
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .filter(|name| {
            Path::new(name)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("json"))
        })
        .collect();
    names.sort();
    names
}

fn read_json(path: &Path) -> Value {
    let text = fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("{} reads: {error}", path.display()));
    serde_json::from_str(&text).unwrap_or_else(|error| panic!("{} parses: {error}", path.display()))
}

/// The version a break of `was` ships under: the next patch while the version is 0.1.
fn cut_for_a_break(was: UnijiVersion) -> UnijiVersion {
    match was.patch.checked_add(1) {
        Some(patch) if was.major == 0 && was.minor == 1 => UnijiVersion::new(0, 1, patch),
        _ => was.next_break(),
    }
}

fn refusal(was: UnijiVersion, now: UnijiVersion, changes: &Changes) -> Option<String> {
    if changes.breaks.is_empty() {
        return None;
    }
    let cut = cut_for_a_break(was);
    if now >= cut {
        return None;
    }
    Some(format!(
        "the wire breaks a {was} peer, so the protocol version moves to {cut} \
         in `protocol_version` and in every client, and \
         docs/protocol/CHANGELOG.md lists it:\n  {}",
        changes.breaks.join("\n  ")
    ))
}

/// Breaks judged by hand to break no peer, each with why. An entry matching no
/// break fails the check, so one is deleted once the snapshot moves past it.
const NOT_BREAKS: &[(&str, &str)] = &[];

/// Drops the breaks `overrides` names, and answers the overrides that named none.
fn overridden<'a>(changes: &mut Changes, overrides: &[(&'a str, &str)]) -> Vec<&'a str> {
    let stale = overrides
        .iter()
        .map(|(named, _)| *named)
        .filter(|named| !changes.breaks.iter().any(|each| each == named))
        .collect();
    changes
        .breaks
        .retain(|each| !overrides.iter().any(|(named, _)| each == named));
    stale
}

fn crate_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

#[test]
fn a_break_since_the_exported_snapshot_moves_the_version() {
    let exported = crate_dir().join("exported");
    if !exported.join("meta.json").exists() {
        println!(
            "no baseline: no snapshot exported yet under {}",
            exported.display()
        );
        return;
    }
    let was = Wire::read(&exported, &exported.join("frames"));
    let now = Wire::read(&crate_dir().join("schema"), &crate_dir().join("frames"));
    assert_eq!(
        now.version(),
        protocol_version(),
        "meta.json is stale; regenerate the schema"
    );
    let mut changes = was.changes_to(&now);
    let stale = overridden(&mut changes, NOT_BREAKS);
    assert!(
        stale.is_empty(),
        "NOT_BREAKS names no break here; delete: {stale:?}"
    );
    if let Some(refusal) = refusal(was.version(), now.version(), &changes) {
        panic!("{refusal}");
    }
}

#[test]
fn an_override_drops_the_break_it_names_and_a_stale_one_is_answered() {
    let mut changes = Changes {
        breaks: vec!["a: x removed".to_string(), "b: y removed".to_string()],
        additions: Vec::new(),
    };
    let stale = overridden(&mut changes, &[("a: x removed", "why"), ("c: gone", "why")]);
    assert_eq!(changes.breaks, ["b: y removed"]);
    assert_eq!(stale, ["c: gone"]);
}

fn schema_with(properties: &Value, required: &[&str]) -> Value {
    json!({"$defs": {"Thing": {"type": "object", "properties": properties, "required": required}}})
}

fn changes(was: &Value, now: &Value) -> Changes {
    let mut changes = Changes::default();
    compare_schema(was, now, "schema", &mut changes);
    changes
}

const fn v(major: u16, minor: u16, patch: u16) -> UnijiVersion {
    UnijiVersion::new(major, minor, patch)
}

#[test]
fn a_break_on_the_same_version_is_refused() {
    let was = schema_with(
        &json!({"id": {"type": "string"}, "name": {"type": "string"}}),
        &["id"],
    );
    let renamed = schema_with(
        &json!({"id": {"type": "string"}, "title": {"type": "string"}}),
        &["id"],
    );
    let found = changes(&was, &renamed);
    assert_eq!(found.breaks, ["schema/Thing.properties: `name` removed"]);
    assert!(refusal(v(0, 1, 0), v(0, 1, 0), &found).is_some_and(|words| words.contains("0.1.1")));
    assert_eq!(refusal(v(0, 1, 0), v(0, 1, 1), &found), None);
    assert_eq!(refusal(v(0, 1, 0), v(0, 2, 0), &found), None);
    assert!(refusal(v(0, 2, 0), v(0, 2, 1), &found).is_some());
    assert_eq!(refusal(v(0, 1, u16::MAX), v(0, 2, 0), &found), None);
    assert!(refusal(v(1, 2, 0), v(1, 3, 0), &found).is_some());
    assert_eq!(refusal(v(1, 2, 0), v(2, 0, 0), &found), None);
}

#[test]
fn an_addition_passes_on_the_same_version() {
    let was = schema_with(&json!({"id": {"type": "string"}}), &["id"]);
    let widened = schema_with(
        &json!({"id": {"type": "string"}, "note": {"type": "string"}}),
        &["id"],
    );
    let found = changes(&was, &widened);
    assert!(found.breaks.is_empty(), "{:?}", found.breaks);
    assert_eq!(found.additions, ["schema/Thing.properties: `note`"]);
    assert_eq!(refusal(v(0, 1, 0), v(0, 1, 0), &found), None);
}

#[test]
fn what_a_peer_relies_on_changing_is_a_break() {
    let was = schema_with(
        &json!({"id": {"type": "string"}, "kind": {"enum": ["a", "b"]}}),
        &["id"],
    );
    for (now, expected) in [
        (
            schema_with(
                &json!({"id": {"type": "integer"}, "kind": {"enum": ["a", "b"]}}),
                &["id"],
            ),
            "`type` changed",
        ),
        (
            schema_with(
                &json!({"id": {"type": "string"}, "kind": {"enum": ["a", "b"]}}),
                &["id", "kind"],
            ),
            "`kind` now required",
        ),
        (
            schema_with(
                &json!({"id": {"type": "string"}, "kind": {"enum": ["a"]}}),
                &["id"],
            ),
            "enum value \"b\" removed",
        ),
        (json!({"$defs": {}}), "`Thing` removed"),
    ] {
        let found = changes(&was, &now);
        assert!(
            found.breaks.iter().any(|line| line.ends_with(expected)),
            "{expected}: {:?}",
            found.breaks
        );
    }
    let widened = schema_with(
        &json!({"id": {"type": "string"}, "kind": {"enum": ["a", "b", "c"]}}),
        &["id"],
    );
    assert_eq!(changes(&was, &widened).breaks, Vec::<String>::new());
}

#[test]
fn a_constant_variant_is_matched_by_its_value_not_its_place() {
    let kinds = |values: &[&str]| {
        let mut variants: Vec<Value> = values
            .iter()
            .map(|value| json!({"const": value, "type": "string"}))
            .collect();
        variants.push(json!({"type": "string"}));
        json!({"$defs": {"Kind": {"anyOf": variants}}})
    };
    let was = kinds(&["a", "c"]);
    let inserted = changes(&was, &kinds(&["a", "b", "c"]));
    assert_eq!(inserted.breaks, Vec::<String>::new());
    assert_eq!(inserted.additions, ["schema/Kind: anyOf \"b\""]);
    assert_eq!(
        changes(&was, &kinds(&["a"])).breaks,
        ["schema/Kind: anyOf \"c\" removed"]
    );
}

#[test]
fn a_tagged_variant_is_matched_by_its_tag_not_its_place() {
    let union = |tags: &[(&str, &str)]| {
        let variants: Vec<Value> = tags
            .iter()
            .map(|(tag, body)| {
                json!({"$ref": body, "properties": {"kind": {"type": "string", "const": tag}}})
            })
            .collect();
        json!({"$defs": {"Update": {"anyOf": variants}}})
    };
    let was = union(&[("first", "#/a"), ("last", "#/z")]);

    let inserted = changes(
        &was,
        &union(&[("first", "#/a"), ("middle", "#/m"), ("last", "#/z")]),
    );
    assert_eq!(inserted.breaks, Vec::<String>::new());
    assert_eq!(inserted.additions, ["schema/Update: anyOf \"middle\""]);

    let removed = changes(&was, &union(&[("last", "#/z")]));
    assert_eq!(removed.breaks, ["schema/Update: anyOf \"first\" removed"]);

    let retyped = changes(&was, &union(&[("first", "#/b"), ("last", "#/z")]));
    assert_eq!(
        retyped.breaks,
        ["schema/Update.anyOf[\"first\"]: `$ref` changed"]
    );
}

#[test]
fn a_frame_losing_a_member_or_changing_its_type_is_a_break() {
    let was = json!({"result": {"_meta": {"version": "0.1.0"}, "items": [{"id": "a"}]}});
    let mut found = Changes::default();
    compare_frame(
        &was,
        &json!({"result": {"_meta": {"version": 1}, "items": [{}]}}),
        "f",
        &mut found,
    );
    assert_eq!(
        found.breaks,
        [
            "f.result._meta.version: a string became a number",
            "f.result.items[0]: `id` gone"
        ]
    );
    let mut found = Changes::default();
    compare_frame(
        &was,
        &json!({"result": {"_meta": {"version": "0.1.1", "x": 1}, "items": [{"id": "b"}]}}),
        "f",
        &mut found,
    );
    assert_eq!(found.breaks, Vec::<String>::new());
    assert_eq!(found.additions, ["f.result._meta: `x`"]);
}

#[test]
fn a_tightened_constraint_is_a_break() {
    let was = schema_with(&json!({"n": {"type": "integer", "minimum": 0}}), &[]);
    let now = schema_with(&json!({"n": {"type": "integer", "minimum": 1}}), &[]);
    assert_eq!(
        changes(&was, &now).breaks,
        ["schema/Thing/n: `minimum` changed"]
    );
}

#[test]
fn a_method_whose_params_point_elsewhere_is_a_break() {
    let was = json!({"methods": {"session/new": {"params": "#/$defs/A", "result": null}}});
    let now = json!({"methods": {"session/new": {"params": "#/$defs/B", "result": null}}});
    let mut found = Changes::default();
    compare_names(&was, &now, "methods", &mut found);
    assert_eq!(found.breaks.len(), 1, "{:?}", found.breaks);
    assert!(found.breaks[0].starts_with("methods: `session/new` now carries"));
}

#[test]
fn a_change_to_an_acp_type_the_wire_refers_to_is_a_break() {
    let wire = |acp: Value| Wire {
        schema: json!({}),
        acp,
        meta: json!({"protocol_version": "0.1.0"}),
        frames: Vec::new(),
    };
    let was = wire(schema_with(&json!({"sessionId": {"type": "string"}}), &[]));
    let now = wire(schema_with(&json!({"id": {"type": "string"}}), &[]));
    assert_eq!(
        was.changes_to(&now).breaks,
        ["acp.json/Thing.properties: `sessionId` removed"]
    );
}

#[test]
fn a_method_no_longer_served_is_a_break() {
    let was = json!({"methods": {"session/new": {}, "_sh.uniji/old": {}}});
    let now = json!({"methods": {"session/new": {}, "_sh.uniji/new": {}}});
    let mut found = Changes::default();
    compare_names(&was, &now, "methods", &mut found);
    assert_eq!(found.breaks, ["methods: `_sh.uniji/old` no longer served"]);
    assert_eq!(found.additions, ["methods: `_sh.uniji/new`"]);
}
