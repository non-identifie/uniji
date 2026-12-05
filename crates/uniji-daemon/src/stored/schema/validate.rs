//! The keywords of JSON Schema the session file's schema uses, and no other.

use serde_json::{Map, Value};

pub(super) fn resolved<'a>(root: &'a Value, mut node: &'a Value) -> &'a Value {
    while let Some(target) = node.get("$ref").and_then(Value::as_str) {
        let name = target
            .strip_prefix("#/$defs/")
            .expect("a reference to $defs");
        node = &root["$defs"][name];
    }
    node
}

fn is_of(value: &Value, kind: &str) -> bool {
    match kind {
        "null" => value.is_null(),
        "boolean" => value.is_boolean(),
        "integer" => value.is_i64() || value.is_u64(),
        "number" => value.is_number(),
        "string" => value.is_string(),
        "array" => value.is_array(),
        "object" => value.is_object(),
        other => panic!("unknown type {other}"),
    }
}

fn listed(node: &Map<String, Value>, keyword: &str) -> Vec<Value> {
    match node.get(keyword) {
        Some(Value::Array(items)) => items.clone(),
        Some(item) => vec![item.clone()],
        None => Vec::new(),
    }
}

/// Every way `value` is outside `node`; empty when it is inside.
pub(super) fn problems(root: &Value, node: &Value, value: &Value) -> Vec<String> {
    let Value::Object(keywords) = node else {
        return match node {
            Value::Bool(false) => vec![format!("{value} is refused")],
            _ => Vec::new(),
        };
    };
    let mut found = Vec::new();
    if keywords.contains_key("$ref") {
        found.extend(problems(root, resolved(root, node), value));
    }
    let types = listed(keywords, "type");
    let of_a_type = types
        .iter()
        .any(|kind| is_of(value, kind.as_str().expect("a type name")));
    if !types.is_empty() && !of_a_type {
        found.push(format!("{value} is not of {types:?}"));
    }
    for keyword in ["const", "enum"] {
        let values = listed(keywords, keyword);
        if !values.is_empty() && !values.contains(value) {
            found.push(format!("{value} is not one of {values:?}"));
        }
    }
    if let Some(excluded) = keywords.get("not")
        && problems(root, excluded, value).is_empty()
    {
        found.push(format!("{value} is excluded"));
    }
    for part in listed(keywords, "allOf") {
        found.extend(problems(root, &part, value));
    }
    for union in ["anyOf", "oneOf"] {
        let variants = listed(keywords, union);
        let inside = variants
            .iter()
            .any(|variant| problems(root, variant, value).is_empty());
        if !variants.is_empty() && !inside {
            found.push(format!("{value} is in no variant"));
        }
    }
    match value {
        Value::Object(held) => found.extend(member_problems(root, keywords, held, value)),
        Value::Array(values) => {
            if let Some(items) = keywords.get("items") {
                found.extend(values.iter().flat_map(|item| problems(root, items, item)));
            }
        }
        _ => {}
    }
    found
}

fn member_problems(
    root: &Value,
    keywords: &Map<String, Value>,
    held: &Map<String, Value>,
    value: &Value,
) -> Vec<String> {
    let mut found = Vec::new();
    let named = keywords.get("properties").and_then(Value::as_object);
    for (name, member) in held {
        let schema = named
            .and_then(|named| named.get(name))
            .or_else(|| keywords.get("additionalProperties"));
        if let Some(schema) = schema {
            found.extend(problems(root, schema, member));
        }
    }
    for name in listed(keywords, "required") {
        if !held.contains_key(name.as_str().expect("a member name")) {
            found.push(format!("{value} has no {name}"));
        }
    }
    found
}
