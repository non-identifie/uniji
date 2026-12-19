//! A JSON Schema walker over the checked-in documents, enough of 2020-12 to read a frame
//! against them: `type`, `const`, `enum`, bounds, `required`, `properties`,
//! `additionalProperties`, `items`, `$ref`, `anyOf`, `oneOf` and `not`. Other keywords pass.
//! A `$ref` is `#/$defs/<name>` in the document it appears in, or `<document>#/$defs/<name>`.

// Each test binary that includes this module uses a different part of it.
#![allow(dead_code, clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeMap;

use serde_json::{Map, Value};

/// The documents a walk can reach, each by the name a `$ref` gives it, and their `$defs`.
pub(crate) struct Validator {
    documents: BTreeMap<String, Map<String, Value>>,
}

impl Validator {
    /// `documents` pairs each name a `$ref` may give with that document's text.
    pub(crate) fn new(documents: &[(&str, &str)]) -> Self {
        let documents = documents
            .iter()
            .map(|(name, text)| {
                let document: Value = serde_json::from_str(text)
                    .unwrap_or_else(|e| panic!("{name} does not parse: {e}"));
                let defs = document["$defs"]
                    .as_object()
                    .unwrap_or_else(|| panic!("{name} has no $defs"))
                    .clone();
                ((*name).to_owned(), defs)
            })
            .collect();
        Self { documents }
    }

    pub(crate) fn defines(&self, document: &str, name: &str) -> bool {
        self.documents
            .get(document)
            .is_some_and(|defs| defs.contains_key(name))
    }

    /// Each `(path, reason)` that keeps `value` out of `schema`, read in `document`.
    pub(crate) fn errors(
        &self,
        document: &str,
        schema: &Value,
        value: &Value,
        path: &str,
    ) -> Vec<(String, String)> {
        let mut found = Vec::new();
        self.check(document, schema, value, path, &mut found);
        found
    }

    fn check(
        &self,
        document: &str,
        schema: &Value,
        value: &Value,
        path: &str,
        out: &mut Vec<(String, String)>,
    ) {
        let schema = match schema {
            Value::Bool(false) => {
                out.push((path.to_owned(), "no value is allowed here".to_owned()));
                return;
            }
            Value::Object(schema) => schema,
            _ => return,
        };
        let mut fail = |reason: String| out.push((path.to_owned(), reason));

        if let Some(types) = schema.get("type")
            && !types_admit(types, value)
        {
            fail(format!("expected type {types}, found {}", kind(value)));
            return;
        }
        if let Some(expected) = schema.get("const")
            && expected != value
        {
            fail(format!("expected {expected}, found {value}"));
        }
        if let Some(Value::Array(members)) = schema.get("enum")
            && !members.contains(value)
        {
            fail(format!(
                "{value} is not one of {}",
                Value::from(members.clone())
            ));
        }
        if let Some(n) = value.as_f64() {
            if let Some(min) = schema.get("minimum").and_then(Value::as_f64)
                && n < min
            {
                fail(format!("{n} is below the minimum {min}"));
            }
            if let Some(max) = schema.get("maximum").and_then(Value::as_f64)
                && n > max
            {
                fail(format!("{n} is above the maximum {max}"));
            }
        }
        if let Some(text) = value.as_str() {
            let len = text.chars().count() as u64;
            if let Some(min) = schema.get("minLength").and_then(Value::as_u64)
                && len < min
            {
                fail(format!("shorter than {min} characters"));
            }
            if let Some(max) = schema.get("maxLength").and_then(Value::as_u64)
                && len > max
            {
                fail(format!("longer than {max} characters"));
            }
        }
        if let Some(items) = value.as_array() {
            let len = items.len() as u64;
            if let Some(min) = schema.get("minItems").and_then(Value::as_u64)
                && len < min
            {
                fail(format!("fewer than {min} items"));
            }
            if let Some(max) = schema.get("maxItems").and_then(Value::as_u64)
                && len > max
            {
                fail(format!("more than {max} items"));
            }
            if let Some(item) = schema.get("items") {
                for (i, element) in items.iter().enumerate() {
                    self.check(document, item, element, &format!("{path}/{i}"), out);
                }
            }
        }
        if let Some(object) = value.as_object() {
            self.check_object(document, schema, object, path, out);
        }
        if let Some(target) = schema.get("$ref").and_then(Value::as_str) {
            let (into, def) = self.resolve(document, target);
            self.check(into, def, value, path, out);
        }
        if let Some(Value::Array(branches)) = schema.get("anyOf") {
            self.check_branches(document, branches, value, path, false, out);
        }
        if let Some(Value::Array(branches)) = schema.get("oneOf") {
            self.check_branches(document, branches, value, path, true, out);
        }
        if let Some(negated) = schema.get("not")
            && self.errors(document, negated, value, path).is_empty()
        {
            out.push((path.to_owned(), "matches a schema it must not".to_owned()));
        }
    }

    fn resolve<'a>(&'a self, document: &'a str, target: &str) -> (&'a str, &'a Value) {
        let (named, pointer) = target
            .split_once('#')
            .unwrap_or_else(|| panic!("`{target}` has no fragment"));
        let (into, defs) = if named.is_empty() {
            (document, &self.documents[document])
        } else {
            let (into, defs) = self
                .documents
                .get_key_value(named)
                .unwrap_or_else(|| panic!("`{target}` names a document this walk does not hold"));
            (into.as_str(), defs)
        };
        let name = pointer
            .strip_prefix("/$defs/")
            .unwrap_or_else(|| panic!("`{target}` does not point into $defs"));
        let def = defs
            .get(name)
            .unwrap_or_else(|| panic!("`{target}` does not resolve in {into}"));
        (into, def)
    }

    fn check_object(
        &self,
        document: &str,
        schema: &Map<String, Value>,
        object: &Map<String, Value>,
        path: &str,
        out: &mut Vec<(String, String)>,
    ) {
        let properties = schema.get("properties").and_then(Value::as_object);
        for required in schema
            .get("required")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            if !object.contains_key(required) {
                out.push((
                    format!("{path}/{required}"),
                    "required, and absent".to_owned(),
                ));
            }
        }
        for (key, member) in object {
            let at = format!("{path}/{key}");
            match properties.and_then(|properties| properties.get(key)) {
                Some(property) => self.check(document, property, member, &at, out),
                None => {
                    if let Some(additional) = schema.get("additionalProperties") {
                        self.check(document, additional, member, &at, out);
                    }
                }
            }
        }
    }

    /// A union that fails reports the errors of its closest branch, so the path
    /// names the member that keeps the value out rather than the union.
    fn check_branches(
        &self,
        document: &str,
        branches: &[Value],
        value: &Value,
        path: &str,
        exactly_one: bool,
        out: &mut Vec<(String, String)>,
    ) {
        let outcomes: Vec<Vec<(String, String)>> = branches
            .iter()
            .map(|branch| self.errors(document, branch, value, path))
            .collect();
        let matched = outcomes.iter().filter(|errors| errors.is_empty()).count();
        match matched {
            0 => {
                let closest = outcomes
                    .into_iter()
                    .min_by_key(|errors| (errors.len(), usize::MAX - deepest(errors)))
                    .unwrap_or_default();
                out.extend(closest);
            }
            1 => {}
            n if exactly_one => {
                out.push((path.to_owned(), format!("matches {n} branches of a oneOf")));
            }
            _ => {}
        }
    }
}

fn deepest(errors: &[(String, String)]) -> usize {
    errors
        .iter()
        .map(|(path, _)| path.matches('/').count())
        .max()
        .unwrap_or(0)
}

fn kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(n) if n.is_i64() || n.is_u64() => "integer",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn type_admits(name: &str, value: &Value) -> bool {
    match (name, value) {
        ("number", Value::Number(_)) => true,
        ("integer", Value::Number(n)) => {
            n.is_i64() || n.is_u64() || n.as_f64().is_some_and(|f| f.fract() == 0.0)
        }
        _ => name == kind(value),
    }
}

fn types_admit(types: &Value, value: &Value) -> bool {
    match types {
        Value::String(name) => type_admits(name, value),
        Value::Array(names) => names
            .iter()
            .filter_map(Value::as_str)
            .any(|name| type_admits(name, value)),
        _ => true,
    }
}
