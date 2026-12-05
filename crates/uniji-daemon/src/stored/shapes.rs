//! Where an ACP value holds `_meta`, in the stored spelling. A variant or a member
//! named nowhere here is opaque, and what it holds is left as it was written.

use serde_json::{Map, Value};
use uniji_protocol::entry::v2;
use uniji_protocol::session_options::SessionConfigOption;

use super::TAG;

/// Where a value holds `_meta`: its own, and those its members lead to.
#[derive(Debug)]
pub struct Shape {
    members: &'static [(&'static str, &'static Shape)],
    tagged: Option<(&'static str, &'static [(&'static str, &'static Shape)])>,
    of_an_unknown_kind: Option<&'static Shape>,
    of_no_kind: Option<&'static Shape>,
    named_by_the_agent: Option<&'static Shape>,
}

const fn holding(members: &'static [(&'static str, &'static Shape)]) -> Shape {
    Shape {
        members,
        tagged: None,
        of_an_unknown_kind: None,
        of_no_kind: None,
        named_by_the_agent: None,
    }
}

const fn tagged(tag: &'static str, kinds: &'static [(&'static str, &'static Shape)]) -> Shape {
    Shape {
        members: &[],
        tagged: Some((tag, kinds)),
        of_an_unknown_kind: None,
        of_no_kind: None,
        named_by_the_agent: None,
    }
}

const fn map_of(value: &'static Shape) -> Shape {
    Shape {
        members: &[],
        tagged: None,
        of_an_unknown_kind: None,
        of_no_kind: None,
        named_by_the_agent: Some(value),
    }
}

pub(super) static OWN: Shape = holding(&[]);

static ANNOTATED: Shape = holding(&[("annotations", &OWN)]);
static LINK: Shape = holding(&[("annotations", &OWN), ("icons", &OWN)]);
static RESOURCE: Shape = holding(&[("annotations", &OWN), ("resource", &OWN)]);
static BLOCK: Shape = tagged(
    "type",
    &[
        ("text", &ANNOTATED),
        ("image", &ANNOTATED),
        ("audio", &ANNOTATED),
        ("resource_link", &LINK),
        ("resource", &RESOURCE),
        ("skill", &OWN),
    ],
);

static CONTENT: Shape = holding(&[("content", &BLOCK)]);
static DIFF: Shape = holding(&[("changes", &OWN), ("patch", &OWN)]);
static TOOL_CONTENT: Shape = tagged(
    "type",
    &[
        ("content", &CONTENT),
        ("diff", &DIFF),
        ("terminal", &OWN),
        ("session", &OWN),
    ],
);

/// A content block or a tool call's content, which share no tag.
pub(super) static CHUNK: Shape = tagged(
    "type",
    &[
        ("text", &ANNOTATED),
        ("image", &ANNOTATED),
        ("audio", &ANNOTATED),
        ("resource_link", &LINK),
        ("resource", &RESOURCE),
        ("skill", &OWN),
        ("content", &CONTENT),
        ("diff", &DIFF),
        ("terminal", &OWN),
        ("session", &OWN),
    ],
);

static MESSAGE: Shape = holding(&[("content", &BLOCK)]);
static CAPABILITIES: Shape = holding(&[("cancel", &OWN)]);
static TOOL_CALL: Shape = holding(&[
    ("content", &TOOL_CONTENT),
    ("locations", &OWN),
    ("capabilities", &CAPABILITIES),
]);
static PLAN_ITEMS: Shape = holding(&[("entries", &OWN)]);
static PLAN: Shape = tagged("type", &[("items", &PLAN_ITEMS), ("markdown", &OWN)]);
static PLAN_UPDATE: Shape = holding(&[("plan", &PLAN)]);
static TERMINAL: Shape = holding(&[
    ("output", &OWN),
    ("exitStatus", &OWN),
    ("size", &OWN),
    ("capabilities", &CAPABILITIES),
]);
static COMPACTION: Shape = holding(&[("summary", &BLOCK)]);

static TOOL_CALL_SUBJECT: Shape = holding(&[("toolCall", &TOOL_CALL)]);
static SUBJECT: Shape = tagged(
    "type",
    &[("tool_call", &TOOL_CALL_SUBJECT), ("command", &OWN)],
);
static OUTCOME: Shape = tagged("outcome", &[("selected", &OWN), ("cancelled", &OWN)]);
static PERMISSION: Shape = holding(&[
    ("subject", &SUBJECT),
    ("options", &OWN),
    ("outcome", &OUTCOME),
]);

static TITLED: Shape = holding(&[("oneOf", &OWN)]);
static TITLED_ITEMS: Shape = holding(&[("anyOf", &OWN)]);
static ITEMS: Shape = Shape {
    of_no_kind: Some(&TITLED_ITEMS),
    ..tagged("type", &[("string", &OWN)])
};
static MULTI_SELECT: Shape = holding(&[("items", &ITEMS)]);
static PROPERTY: Shape = tagged(
    "type",
    &[
        ("string", &TITLED),
        ("number", &OWN),
        ("integer", &OWN),
        ("boolean", &OWN),
        ("array", &MULTI_SELECT),
    ],
);
static PROPERTIES: Shape = map_of(&PROPERTY);
static SCHEMA: Shape = holding(&[("properties", &PROPERTIES)]);
static ELICITATION: Shape = holding(&[("requestedSchema", &SCHEMA), ("response", &OWN)]);

static CHOICE: Shape = holding(&[("options", &OWN)]);
static SELECT: Shape = holding(&[("options", &CHOICE)]);
/// ACP holds `_meta` on the option, beside the kind its tag names.
static CONFIG_OPTION: Shape = Shape {
    of_an_unknown_kind: Some(&OWN),
    ..tagged("type", &[("select", &SELECT), ("boolean", &OWN)])
};

/// A patch to a body, by the body's tag.
pub(super) static PATCH: Shape = tagged(
    TAG,
    &[
        ("user_message", &MESSAGE),
        ("agent_message", &MESSAGE),
        ("agent_thought", &MESSAGE),
        ("tool_call_update", &TOOL_CALL),
        ("plan_update", &PLAN_UPDATE),
        ("terminal_update", &TERMINAL),
        ("compaction_update", &COMPACTION),
        ("_sh.uniji/permission", &PERMISSION),
        ("_sh.uniji/elicitation", &ELICITATION),
    ],
);

/// An ACP type, and where it holds `_meta`.
pub trait Shaped {
    /// Where it holds `_meta`.
    const SHAPE: &'static Shape;
}

macro_rules! shaped {
    ($($acp:ty => $shape:ident),* $(,)?) => {
        $(impl Shaped for $acp {
            const SHAPE: &'static Shape = &$shape;
        })*
    };
}

shaped! {
    v2::UserMessage => MESSAGE,
    v2::AgentMessage => MESSAGE,
    v2::AgentThought => MESSAGE,
    v2::ToolCallUpdate => TOOL_CALL,
    v2::PlanUpdate => PLAN_UPDATE,
    v2::TerminalUpdate => TERMINAL,
    v2::CompactionUpdate => COMPACTION,
    v2::RequestPermissionSubject => SUBJECT,
    Vec<v2::PermissionOption> => OWN,
    v2::RequestPermissionOutcome => OUTCOME,
    v2::ElicitationId => OWN,
    v2::ElicitationSchema => SCHEMA,
    v2::CreateElicitationResponse => OWN,
    SessionConfigOption => CONFIG_OPTION,
}

impl Shape {
    pub(super) fn each_meta(
        &self,
        value: &mut Value,
        change: &mut impl FnMut(&mut Map<String, Value>),
    ) {
        match value {
            Value::Array(items) => {
                for item in items {
                    self.each_meta(item, change);
                }
            }
            Value::Object(members) => self.each_meta_of(members, change),
            _ => {}
        }
    }

    pub(super) fn each_meta_of(
        &self,
        members: &mut Map<String, Value>,
        change: &mut impl FnMut(&mut Map<String, Value>),
    ) {
        if let Some(value) = self.named_by_the_agent {
            for member in members.values_mut() {
                value.each_meta(member, change);
            }
            return;
        }
        if let Some((tag, kinds)) = self.tagged {
            let shape = match members.get(tag) {
                Some(kind) => kinds
                    .iter()
                    .find(|(name, _)| kind == name)
                    .map(|(_, shape)| *shape)
                    .or(self.of_an_unknown_kind),
                None => self.of_no_kind,
            };
            if let Some(shape) = shape {
                shape.each_meta_of(members, change);
            }
            return;
        }
        if let Some(Value::Object(meta)) = members.get_mut("_meta") {
            change(meta);
        }
        for (name, shape) in self.members {
            if let Some(member) = members.get_mut(*name) {
                shape.each_meta(member, change);
            }
        }
    }
}

#[cfg(test)]
impl Shape {
    /// Every place `_meta` sits, an array's items on the array's own path.
    pub(super) fn meta_paths(&self, path: &str, found: &mut std::collections::BTreeSet<String>) {
        if let Some(value) = self.named_by_the_agent {
            return value.meta_paths(&format!("{path}.*"), found);
        }
        if let Some((_, kinds)) = self.tagged {
            let kinds = kinds.iter().map(|(_, shape)| *shape);
            for shape in kinds.chain(self.of_no_kind) {
                shape.meta_paths(path, found);
            }
            return;
        }
        found.insert(path.to_string());
        for (name, shape) in self.members {
            shape.meta_paths(&format!("{path}.{name}"), found);
        }
    }
}
