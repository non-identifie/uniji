//! The stored spelling of every wire name a session file holds outside a typed
//! struct: Uniji's `_meta` keys and the values it names under them, the members of
//! a patch to one of its kinds, and its own stop reasons.

use serde_json::{Map, Value};
use uniji_protocol::meta::key;
use uniji_server::features::REVIEW_KEY;

use super::TAG;
use super::shapes::PATCH;

pub(super) struct Name {
    pub(super) stored: &'static str,
    pub(super) wire: &'static str,
    pub(super) within: &'static [Name],
}

const fn name(stored: &'static str, wire: &'static str, within: &'static [Name]) -> Name {
    Name {
        stored,
        wire,
        within,
    }
}

const fn alike(both: &'static str) -> Name {
    name(both, both, &[])
}

const fn alike_with(both: &'static str, within: &'static [Name]) -> Name {
    name(both, both, within)
}

const FILE_LINK: &[Name] = &[
    alike("start"),
    alike("end"),
    alike("uri"),
    alike("mimeType"),
    alike("line"),
    alike("heading"),
];

const SESSION_MENTION: &[Name] = &[alike("start"), alike("end"), alike("sessionId")];

const EXTERNAL_LINK: &[Name] = &[
    alike("start"),
    alike("end"),
    alike("url"),
    alike("label"),
    alike("glyph"),
    alike("rule"),
];

pub(super) const META: &[Name] = &[
    alike_with(
        key::MESSAGE,
        &[
            alike_with("delivery", &[alike("name"), alike("hook")]),
            alike_with("links", FILE_LINK),
            alike_with("sessionLinks", SESSION_MENTION),
            alike_with("externalLinks", EXTERNAL_LINK),
            alike("progressUpdate"),
        ],
    ),
    alike_with(
        key::TOOL_CALL,
        &[
            alike("source"),
            alike("role"),
            alike("steps"),
            alike("query"),
            alike("url"),
            alike("lastLine"),
            alike("description"),
            alike("explanation"),
        ],
    ),
    alike_with(key::RESOURCE, &[alike_with("links", FILE_LINK)]),
    alike_with(key::LOCATION, &[alike("uri")]),
    alike_with(key::DIFF_CHANGE, &[alike("unplaced")]),
    alike_with(key::PROPERTY, &[alike("freeTextFor")]),
    alike_with(key::ENUM_OPTION, &[alike("preview")]),
    alike_with(
        key::CHOICE,
        &[alike("default"), alike("recommended"), alike("ladder")],
    ),
    alike_with(key::OPTION, &[alike("readOnly")]),
    alike_with(
        key::MEDIA,
        &[alike("width"), alike("height"), alike("path")],
    ),
    alike_with(REVIEW_KEY, &[]),
];

const PERMISSION: &[Name] = &[
    alike(TAG),
    alike("permissionId"),
    alike("title"),
    alike("description"),
    alike("subject"),
    alike("options"),
    alike("_meta"),
    alike("outcome"),
    alike("requestedAt"),
    alike("decidedAt"),
];

const ELICITATION: &[Name] = &[
    alike(TAG),
    alike("elicitationId"),
    alike("toolCallId"),
    alike("mode"),
    alike("message"),
    alike("requestedSchema"),
    alike("_meta"),
    alike("response"),
    alike("requestedAt"),
    alike("decidedAt"),
];

/// Each kind of Uniji's own a patch can name, its tag spelled as a name is.
pub(super) const PATCHED: &[Name] = &[
    alike_with("_sh.uniji/permission", PERMISSION),
    alike_with("_sh.uniji/elicitation", ELICITATION),
];

#[derive(Clone, Copy)]
enum To {
    Stored,
    Wire,
}

impl To {
    fn spelled_from(self, name: &Name) -> &'static str {
        match self {
            Self::Stored => name.wire,
            Self::Wire => name.stored,
        }
    }

    fn spelled_into(self, name: &Name) -> &'static str {
        match self {
            Self::Stored => name.stored,
            Self::Wire => name.wire,
        }
    }
}

fn rename(map: &mut Map<String, Value>, names: &[Name], to: To) {
    for (key, mut value) in std::mem::take(map) {
        match names.iter().find(|name| to.spelled_from(name) == key) {
            Some(name) => {
                rename_within(&mut value, name.within, to);
                map.insert(to.spelled_into(name).to_string(), value);
            }
            None => {
                map.insert(key, value);
            }
        }
    }
}

fn rename_within(value: &mut Value, names: &[Name], to: To) {
    if names.is_empty() {
        return;
    }
    match value {
        Value::Object(map) => rename(map, names, to),
        Value::Array(items) => {
            for item in items {
                rename_within(item, names, to);
            }
        }
        _ => {}
    }
}

pub(super) fn meta_to_stored(meta: &mut Map<String, Value>) {
    rename(meta, META, To::Stored);
}

pub(super) fn meta_to_wire(meta: &mut Map<String, Value>) {
    rename(meta, META, To::Wire);
}

pub(super) fn members_to_stored(members: &mut Map<String, Value>) {
    rename_members(members, To::Stored);
    PATCH.each_meta_of(members, &mut |meta| meta_to_stored(meta));
}

pub(super) fn members_to_wire(members: &mut Map<String, Value>) {
    PATCH.each_meta_of(members, &mut |meta| meta_to_wire(meta));
    rename_members(members, To::Wire);
}

fn rename_members(members: &mut Map<String, Value>, to: To) {
    let Some(tag) = members.get(TAG).and_then(Value::as_str) else {
        return;
    };
    let Some(kind) = PATCHED.iter().find(|kind| to.spelled_from(kind) == tag) else {
        return;
    };
    members.insert(TAG.to_string(), Value::from(to.spelled_into(kind)));
    rename(members, kind.within, to);
}
