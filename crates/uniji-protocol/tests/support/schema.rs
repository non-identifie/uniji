//! A schema document written from the types and checked in beside them: the protocol's
//! own, or an extension's, which refers into the protocol's for every type defined there.

// Each test binary that includes this module uses a different part of it.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use schemars::generate::SchemaSettings;
use schemars::{JsonSchema, SchemaGenerator};
use serde_json::{Map, Value, json};

pub(crate) const LOCAL: &str = "#/$defs/";

/// A method or notification, and the `$defs` entries its params and result take.
pub(crate) struct Shape {
    pub(crate) name: &'static str,
    pub(crate) params: Option<String>,
    pub(crate) result: Option<String>,
}

pub(crate) fn generator() -> SchemaGenerator {
    SchemaSettings::draft2020_12().into_generator()
}

pub(crate) fn def<T: JsonSchema>(generator: &mut SchemaGenerator) -> String {
    generator.subschema_for::<T>();
    T::schema_name().into_owned()
}

pub(crate) fn request<P: JsonSchema, R: JsonSchema>(
    g: &mut SchemaGenerator,
    name: &'static str,
) -> Shape {
    Shape {
        name,
        params: Some(def::<P>(g)),
        result: Some(def::<R>(g)),
    }
}

pub(crate) fn paramless_request<R: JsonSchema>(
    g: &mut SchemaGenerator,
    name: &'static str,
) -> Shape {
    Shape {
        name,
        params: None,
        result: Some(def::<R>(g)),
    }
}

pub(crate) fn push<P: JsonSchema>(g: &mut SchemaGenerator, name: &'static str) -> Shape {
    Shape {
        name,
        params: Some(def::<P>(g)),
        result: None,
    }
}

pub(crate) fn meta_key<T: JsonSchema>(
    g: &mut SchemaGenerator,
    key: &str,
    on: &[&str],
    at: &str,
) -> Value {
    let value = serde_json::to_value(g.subschema_for::<T>()).expect("a schema serializes");
    json!({"name": key, "on": on, "at": at, "value": value})
}

pub(crate) fn empty_object(key: &str, on: &[&str], at: &str) -> Value {
    json!({"name": key, "on": on, "at": at, "value": {"type": "object", "maxProperties": 0}})
}

pub(crate) fn sort_meta_keys(keys: &mut [Value]) {
    keys.sort_by(|a, b| {
        (a["name"].as_str(), a["at"].as_str()).cmp(&(b["name"].as_str(), b["at"].as_str()))
    });
}

/// The `$defs` entries `theirs` defines as they are, everything they refer to included.
pub(crate) fn owned_by(
    defs: &BTreeMap<String, Value>,
    theirs: &BTreeMap<String, Value>,
) -> BTreeSet<String> {
    let mut owned: BTreeSet<String> = defs
        .iter()
        .filter(|(name, schema)| theirs.get(*name) == Some(*schema))
        .map(|(name, _)| name.clone())
        .collect();
    loop {
        let closed: BTreeSet<String> = owned
            .iter()
            .filter(|name| local_refs(&defs[*name]).is_subset(&owned))
            .cloned()
            .collect();
        if closed.len() == owned.len() {
            return owned;
        }
        owned = closed;
    }
}

pub(crate) fn local_refs(value: &Value) -> BTreeSet<String> {
    all_refs(value)
        .into_iter()
        .filter_map(|target| target.strip_prefix(LOCAL).map(str::to_owned))
        .collect()
}

pub(crate) fn all_refs(value: &Value) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let mut todo = vec![value];
    while let Some(value) = todo.pop() {
        match value {
            Value::Object(map) => {
                if let Some(target) = map.get("$ref").and_then(Value::as_str) {
                    found.insert(target.to_owned());
                }
                todo.extend(map.values());
            }
            Value::Array(items) => todo.extend(items),
            _ => {}
        }
    }
    found
}

/// Rewrites each local `$ref` to `reference(name)`.
pub(crate) fn repoint(value: &mut Value, reference: &dyn Fn(&str) -> String) {
    match value {
        Value::Object(map) => {
            if let Some(Value::String(target)) = map.get_mut("$ref")
                && let Some(name) = target.strip_prefix(LOCAL)
            {
                *target = reference(name);
            }
            map.values_mut().for_each(|child| repoint(child, reference));
        }
        Value::Array(items) => items.iter_mut().for_each(|child| repoint(child, reference)),
        _ => {}
    }
}

/// The `methods` or `notifications` table of a meta document.
pub(crate) fn table(
    shapes: &[Shape],
    with_result: bool,
    reference: &dyn Fn(&str) -> String,
) -> Map<String, Value> {
    let entry = |name: &Option<String>| match name {
        Some(name) => json!(reference(name)),
        None => Value::Null,
    };
    shapes
        .iter()
        .map(|shape| {
            let sig = if with_result {
                json!({"params": entry(&shape.params), "result": entry(&shape.result)})
            } else {
                json!({"params": entry(&shape.params)})
            };
            (shape.name.to_string(), sig)
        })
        .collect()
}

/// Rewrites the references of each `meta_keys` entry, its `on` names included.
pub(crate) fn repoint_meta_keys(keys: &mut Value, reference: &dyn Fn(&str) -> String) {
    repoint(keys, reference);
    for entry in keys.as_array_mut().into_iter().flatten() {
        for on in entry["on"].as_array_mut().into_iter().flatten() {
            *on = Value::from(reference(on.as_str().unwrap_or_default()));
        }
    }
}

// The workspace build unifies serde_json's `preserve_order`, so key order differs between
// `cargo test -p` and `just check` unless it is imposed here.
pub(crate) fn sorted(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let entries: BTreeMap<String, Value> =
                map.into_iter().map(|(k, v)| (k, sorted(v))).collect();
            Value::Object(entries.into_iter().collect())
        }
        Value::Array(items) => Value::Array(items.into_iter().map(sorted).collect()),
        other => other,
    }
}

pub(crate) fn render(value: &Value) -> String {
    let mut text =
        serde_json::to_string_pretty(&sorted(value.clone())).expect("a schema serializes");
    text.push('\n');
    text
}

/// Writes `files` into `dir` under `UPDATE_SCHEMA`, and otherwise fails when one differs.
pub(crate) fn write_or_check(dir: &Path, files: &[(&str, String)], regenerate: &str) {
    if std::env::var_os("UPDATE_SCHEMA").is_some() {
        std::fs::create_dir_all(dir).expect("the schema directory is creatable");
        for (name, text) in files {
            std::fs::write(dir.join(name), text).expect("a schema file is writable");
        }
        return;
    }
    let stale: Vec<&str> = files
        .iter()
        .filter(|(name, text)| std::fs::read_to_string(dir.join(name)).ok().as_ref() != Some(text))
        .map(|(name, _)| *name)
        .collect();
    assert!(
        stale.is_empty(),
        "{} is stale against the types: {stale:?}. If the wire change is intended, run \
         `{regenerate}` and review the diff: it is the change every client has to be told about.",
        dir.display()
    );
}

pub(crate) fn read_json(path: &Path) -> Value {
    let text = std::fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("{} reads: {error}", path.display()));
    serde_json::from_str(&text).expect("a checked-in document parses")
}

pub(crate) fn defs_of(path: &Path) -> BTreeMap<String, Value> {
    read_json(path)["$defs"]
        .as_object()
        .expect("a $defs object")
        .iter()
        .map(|(name, def)| (name.clone(), def.clone()))
        .collect()
}

/// Where an extension's document finds the protocol's, and what it says about itself.
pub(crate) struct Extension<'a> {
    /// The protocol's `schema/` directory, to read.
    pub(crate) protocol_dir: &'a Path,
    /// The same directory relative to the extension's document, to refer to.
    pub(crate) protocol_ref: &'a str,
    pub(crate) title: &'a str,
    pub(crate) description: &'a str,
}

/// An extension's schema and meta documents. Its `$defs` hold only what it adds: a type
/// the protocol's schema.json or acp.json defines is referred to there, and must be
/// defined as it is there.
pub(crate) fn extension_documents(
    mut g: SchemaGenerator,
    methods: &[Shape],
    notifications: &[Shape],
    mut meta_keys: Vec<Value>,
    extension: &Extension,
) -> (Value, Value) {
    sort_meta_keys(&mut meta_keys);
    let mut meta_keys = Value::from(meta_keys);
    let mut defs: BTreeMap<String, Value> = g.take_definitions(true).into_iter().collect();
    let acp = defs_of(&extension.protocol_dir.join("acp.json"));
    let protocol = defs_of(&extension.protocol_dir.join("schema.json"));
    let acp_owned = owned_by(&defs, &acp);
    let protocol_owned: BTreeSet<String> = defs
        .keys()
        .filter(|name| !acp_owned.contains(*name) && protocol.contains_key(*name))
        .cloned()
        .collect();
    let as_the_protocol_writes = |name: &str| {
        let document = if acp_owned.contains(name) {
            "acp.json"
        } else {
            ""
        };
        format!("{document}{LOCAL}{name}")
    };
    for name in &protocol_owned {
        let mut ours = defs[name].clone();
        repoint(&mut ours, &as_the_protocol_writes);
        assert_eq!(
            Some(&ours),
            protocol.get(name),
            "`{name}` is defined differently from the protocol's schema.json"
        );
    }
    defs.retain(|name, _| !acp_owned.contains(name) && !protocol_owned.contains(name));
    let reference = |name: &str| {
        if defs.contains_key(name) {
            format!("{LOCAL}{name}")
        } else if protocol.contains_key(name) {
            format!("{}schema.json{LOCAL}{name}", extension.protocol_ref)
        } else {
            format!("{}acp.json{LOCAL}{name}", extension.protocol_ref)
        }
    };
    let mut own = defs.clone();
    for def in own.values_mut() {
        repoint(def, &reference);
    }
    repoint_meta_keys(&mut meta_keys, &reference);
    let schema = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": extension.title,
        "description": extension.description,
        "$defs": own,
    });
    let meta = json!({
        "methods": table(methods, true, &reference),
        "notifications": table(notifications, false, &reference),
        "meta_keys": meta_keys,
    });
    (schema, meta)
}

/// Whether `reference`, as an extension's document writes it, names an entry of its own
/// `$defs`, the protocol's schema.json or acp.json.
fn extension_ref_resolves(
    reference: &str,
    own: &Map<String, Value>,
    protocol_ref: &str,
    protocol: &BTreeMap<String, Value>,
    acp: &BTreeMap<String, Value>,
) -> bool {
    let into = |document: &str| {
        reference
            .strip_prefix(&format!("{protocol_ref}{document}{LOCAL}"))
            .map(str::to_owned)
    };
    if let Some(name) = reference.strip_prefix(LOCAL) {
        own.contains_key(name)
    } else if let Some(name) = into("schema.json") {
        protocol.contains_key(&name)
    } else if let Some(name) = into("acp.json") {
        acp.contains_key(&name)
    } else {
        false
    }
}

/// Every distinct reference a schema and its meta document write.
pub(crate) fn references(schema: &Value, meta: &Value) -> BTreeSet<String> {
    let mut references = all_refs(schema);
    references.extend(all_refs(&meta["meta_keys"]));
    for table in ["methods", "notifications"] {
        for sig in meta[table].as_object().expect("a table of names").values() {
            references.extend(
                ["params", "result"]
                    .iter()
                    .filter_map(|k| sig[*k].as_str())
                    .map(str::to_owned),
            );
        }
    }
    references
}

/// The [`references`] of an extension's documents, each checked to resolve.
pub(crate) fn resolved_references(
    schema: &Value,
    meta: &Value,
    protocol_dir: &Path,
    protocol_ref: &str,
) -> BTreeSet<String> {
    let own = schema["$defs"].as_object().expect("a $defs object");
    let protocol = defs_of(&protocol_dir.join("schema.json"));
    let acp = defs_of(&protocol_dir.join("acp.json"));
    let references = references(schema, meta);
    for reference in &references {
        assert!(
            extension_ref_resolves(reference, own, protocol_ref, &protocol, &acp),
            "`{reference}` does not resolve"
        );
    }
    references
}

/// The names a module of `pub const` strings declares.
pub(crate) fn declared_names(source: &str) -> Vec<&str> {
    source
        .lines()
        .filter_map(|line| line.trim().strip_prefix("pub const "))
        .filter_map(|decl| decl.split('"').nth(1))
        .collect()
}
