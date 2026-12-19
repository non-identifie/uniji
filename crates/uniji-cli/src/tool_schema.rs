//! Input schemas cut to what an agent reads, since each session pays for them in tokens.

use std::sync::Arc;

use rmcp::handler::server::router::tool::ToolRouter;
use serde_json::{Map, Value};

/// The router with every tool's input schema slimmed.
#[must_use]
pub fn slimmed<S>(mut router: ToolRouter<S>) -> ToolRouter<S> {
    for route in router.map.values_mut() {
        slim(Arc::make_mut(&mut route.attr.input_schema));
    }
    router
}

/// An optional property is already absent from `required`, so its `null` says nothing more.
fn slim(schema: &mut Map<String, Value>) {
    for noise in ["$schema", "format", "default"] {
        if !schema.get(noise).is_some_and(Value::is_object) {
            schema.remove(noise);
        }
    }
    if let Some(Value::Array(types)) = schema.get_mut("type") {
        types.retain(|name| name != "null");
        if let [only] = types.as_slice() {
            let only = only.clone();
            schema.insert("type".to_string(), only);
        }
    }
    if let Some(Value::Array(values)) = schema.get_mut("enum") {
        values.retain(|value| !value.is_null());
    }
    if let Some(Value::Array(branches)) = schema.get_mut("anyOf") {
        branches.retain(|branch| branch.get("type").is_none_or(|name| name != "null"));
        if let [Value::Object(only)] = branches.as_slice() {
            let only = only.clone();
            schema.remove("anyOf");
            for (key, value) in only {
                schema.entry(key).or_insert(value);
            }
        }
    }
    for child in schema.values_mut() {
        slim_within(child);
    }
}

fn slim_within(value: &mut Value) {
    match value {
        Value::Object(schema) => slim(schema),
        Value::Array(values) => values.iter_mut().for_each(slim_within),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::slim;

    fn slimmed(schema: Value) -> Value {
        let Value::Object(mut schema) = schema else {
            unreachable!("a schema is an object")
        };
        slim(&mut schema);
        Value::Object(schema)
    }

    #[test]
    fn an_optional_property_loses_its_null_and_stays_optional() {
        assert_eq!(
            slimmed(json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": {
                    "id": {"type": "string"},
                    "title": {"type": ["string", "null"], "default": null},
                    "until": {
                        "description": "When to stop.",
                        "anyOf": [{"type": "string", "enum": ["idle"]}, {"type": "null"}]
                    }
                },
                "required": ["id"]
            })),
            json!({
                "type": "object",
                "properties": {
                    "id": {"type": "string"},
                    "title": {"type": "string"},
                    "until": {"description": "When to stop.", "type": "string", "enum": ["idle"]}
                },
                "required": ["id"]
            })
        );
    }

    #[test]
    fn a_property_named_like_a_keyword_is_kept() {
        let schema = json!({"type": "object", "properties": {"format": {"type": "string"}}});
        assert_eq!(slimmed(schema.clone()), schema);
    }
}
