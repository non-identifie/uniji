//! The spellings a file without a format version can hold, read as version 1's.

use serde_json::{Map, Value};

use super::TAG;

const TAGS: &[(&str, &str)] = &[
    ("_permission", "_sh.uniji/permission"),
    ("_elicitation", "_sh.uniji/elicitation"),
    ("_error", "_sh.uniji/error"),
    ("_turn_end", "_sh.uniji/turn_end"),
    ("_unknown", "_sh.uniji/unknown"),
];

fn renamed_tag(tag: &str) -> Option<&'static str> {
    TAGS.iter()
        .find(|(old, _)| *old == tag)
        .map(|(_, stored)| *stored)
}

/// `body` under the tag that replaced its own; `None` when nothing did.
pub(super) fn renamed_body(body: &Value) -> Option<Value> {
    let renamed = renamed_tag(body.get(TAG)?.as_str()?)?;
    let mut body = body.clone();
    body[TAG] = Value::from(renamed);
    Some(body)
}

pub(super) fn rename_tag(patch: &mut Map<String, Value>) {
    if let Some(tag) = patch.get_mut(TAG)
        && let Some(renamed) = tag.as_str().and_then(renamed_tag)
    {
        *tag = Value::from(renamed);
    }
}
