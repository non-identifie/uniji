//! `crates/uniji-daemon/schema/session-file.json` is what a session file holds, as JSON
//! Schema. This fails when it drifts from the stored types. Regenerate with
//! `UPDATE_SESSION_SCHEMA=1 cargo test -p uniji-daemon --lib stored::schema`.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use schemars::generate::SchemaSettings;
use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde_json::{Map, Value, json};
use uniji_protocol::entry::v2;

use super::names::{META, Name};
use super::{Acp, FORMAT_VERSION, StoredChunk, StoredMeta, StoredPatch, TAG};
use crate::session_file::Record;

mod meta;
mod validate;

const REGENERATE: &str = "UPDATE_SESSION_SCHEMA=1 cargo test -p uniji-daemon --lib stored::schema";

impl<T: JsonSchema> JsonSchema for Acp<T> {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> Cow<'static, str> {
        T::schema_name()
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        generator.subschema_for::<T>()
    }
}

impl JsonSchema for StoredMeta {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> Cow<'static, str> {
        meta::Meta::schema_name()
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        generator.subschema_for::<meta::Meta>()
    }
}

impl JsonSchema for StoredChunk {
    fn schema_name() -> Cow<'static, str> {
        "StoredChunk".into()
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        let block = generator.subschema_for::<v2::ContentBlock>();
        let content = generator.subschema_for::<v2::ToolCallContent>();
        json_schema!({"anyOf": [block, content]})
    }
}

impl JsonSchema for StoredPatch {
    fn schema_name() -> Cow<'static, str> {
        "StoredPatch".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "description": "Members of the stored body it patches, named by that body's tag.",
            "type": "object",
            "properties": {TAG: {"type": "string"}},
        })
    }
}

fn name_every_meta(value: &mut Value) {
    match value {
        Value::Object(map) => {
            if let Some(Value::Object(properties)) = map.get_mut("properties")
                && let Some(meta) = properties.get_mut("_meta")
            {
                *meta = json!({"anyOf": [{"$ref": "#/$defs/Meta"}, {"type": "null"}]});
            }
            map.values_mut().for_each(name_every_meta);
        }
        Value::Array(items) => items.iter_mut().for_each(name_every_meta),
        _ => {}
    }
}

/// Key order differs with `serde_json`'s `preserve_order`, which the workspace build unifies.
fn sorted(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<_> = map.into_iter().collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            Value::Object(entries.into_iter().map(|(k, v)| (k, sorted(v))).collect())
        }
        Value::Array(items) => Value::Array(items.into_iter().map(sorted).collect()),
        other => other,
    }
}

fn generated() -> Value {
    let mut generator = SchemaSettings::draft2020_12().into_generator();
    let record = generator.subschema_for::<Record>();
    let mut defs = Value::Object(generator.take_definitions(true));
    name_every_meta(&mut defs);
    let mut document = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "A record of a Uniji session file",
        "description": "One line of a session file, as the daemon reads it. The protocol \
            specification's \"The session file\" page states what each record means.",
        "x-format-version": FORMAT_VERSION,
        "$defs": defs,
    });
    document
        .as_object_mut()
        .expect("an object")
        .extend(record.as_object().expect("a reference").clone());
    sorted(document)
}

fn crate_path(path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(path)
}

fn properties(root: &Value, node: &Value) -> Map<String, Value> {
    let node = validate::resolved(root, node);
    let mut found = node["properties"].as_object().cloned().unwrap_or_default();
    for union in ["anyOf", "oneOf", "allOf"] {
        for variant in node[union].as_array().into_iter().flatten() {
            found.extend(properties(root, variant));
        }
    }
    if let Some(items) = node.get("items") {
        found.extend(properties(root, items));
    }
    found
}

fn assert_schema_names(root: &Value, node: &Value, names: &[Name], within: &str) {
    let held = properties(root, node);
    for name in names {
        let member = held
            .get(name.stored)
            .unwrap_or_else(|| panic!("the schema has no {within}{}", name.stored));
        let within = format!("{within}{}.", name.stored);
        assert_schema_names(root, member, name.within, &within);
    }
}

#[test]
fn the_schema_is_the_stored_types() {
    let mut text = serde_json::to_string_pretty(&generated()).expect("a schema serializes");
    text.push('\n');
    let path = crate_path("schema/session-file.json");
    if std::env::var_os("UPDATE_SESSION_SCHEMA").is_some() {
        std::fs::create_dir_all(crate_path("schema")).expect("created");
        std::fs::write(path, text).expect("written");
        return;
    }
    let held = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        held == text,
        "{} is stale against the stored types. If the session file is meant to change, run \
         `{REGENERATE}` and review the diff: it is a change to every file on disk.",
        path.display()
    );
}

#[test]
fn the_schema_names_every_record_kind() {
    let document = generated();
    let kinds: BTreeSet<&str> = document["$defs"]["Record"]["anyOf"]
        .as_array()
        .expect("a union")
        .iter()
        .map(|kind| kind["properties"]["kind"]["const"].as_str().expect("a tag"))
        .collect();
    assert_eq!(kinds, Record::KINDS.iter().copied().collect());
}

#[test]
fn the_schema_names_every_stored_meta_member() {
    let document = generated();
    let meta = &document["$defs"]["Meta"];
    assert_schema_names(&document, meta, META, "");
    let keys: BTreeSet<String> = properties(&document, meta)
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    assert_eq!(
        keys,
        META.iter().map(|name| name.stored.to_string()).collect()
    );
}

#[test]
fn no_two_types_share_a_name_in_the_schema() {
    let document = generated();
    let defs = document["$defs"].as_object().expect("a $defs object");
    let numbered: Vec<&String> = defs
        .keys()
        .filter(|name| name.ends_with(|last: char| last.is_ascii_digit()))
        .collect();
    assert!(numbered.is_empty(), "{numbered:?}");
}

#[test]
fn every_meta_an_acp_value_holds_is_described() {
    let document = generated();
    for def in [
        "ToolCallUpdate",
        "UserMessage",
        "SessionConfigSelectOption",
        "StoredPermission",
    ] {
        let meta = &document["$defs"][def]["properties"]["_meta"];
        assert!(meta.to_string().contains("#/$defs/Meta"), "{def}: {meta}");
    }
}

#[test]
fn every_source_the_server_reads_off_a_tools_name_is_in_the_schema() {
    let document = generated();
    let described = &document["$defs"]["CallSource"];
    for name in [
        "Read",
        "mcp__notes__search",
        "mcp__plugin_kit_notes__search",
    ] {
        let source = serde_json::to_value(uniji_server::source::named_call_source(name))
            .expect("a source serializes");
        let problems = validate::problems(&document, described, &source);
        assert!(problems.is_empty(), "{problems:#?}");
        let members = properties(&document, described);
        for member in source.as_object().expect("an object").keys() {
            assert!(members.contains_key(member), "{member}");
        }
    }
}

#[test]
fn a_known_block_that_lacks_a_member_is_outside_the_schema() {
    let document = generated();
    let block = &document["$defs"]["ContentBlock"];
    let outside = |value: &Value| !validate::problems(&document, block, value).is_empty();
    assert!(outside(&json!({"type": "text"})));
    assert!(outside(&json!({"type": "text", "text": 1})));
    assert!(!outside(&json!({"type": "text", "text": "a"})));
    assert!(!outside(&json!({"type": "hologram", "x": 1})));
}

#[test]
fn every_line_the_daemon_writes_is_in_the_schema() {
    let document = generated();
    assert_holds(
        &document,
        include_str!("../../tests/fixtures/session-bytes.jsonl"),
    );
}

#[test]
fn every_frozen_line_of_a_versioned_file_is_in_the_schema() {
    let document = generated();
    let mut versioned = 0;
    for file in std::fs::read_dir(crate_path("tests/corpus")).expect("the corpus is checked in") {
        let path = file.expect("reads").path();
        if path.extension().is_none_or(|suffix| suffix != "jsonl") {
            continue;
        }
        let contents = std::fs::read_to_string(&path).expect("reads");
        if contents.starts_with(r#"{"kind":"header","version":"#) {
            assert_holds(&document, &contents);
            versioned += 1;
        }
    }
    assert!(versioned > 0, "no versioned file was read");
}

fn assert_holds(document: &Value, contents: &str) {
    for line in contents.lines() {
        let line: Value = serde_json::from_str(line).expect("JSON");
        let problems = validate::problems(document, document, &line);
        assert!(problems.is_empty(), "{problems:#?}\n{line}");
    }
}
