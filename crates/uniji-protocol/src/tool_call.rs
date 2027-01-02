//! What Uniji marks on a tool call beyond ACP's members. The protocol
//! specification's *Tool calls* page states the rules.

use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

use crate::entry::v2;

/// What Uniji marks on a tool call, under `sh.uniji/toolCall`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallMeta {
    /// Where the call comes from.
    #[serde(
        default,
        deserialize_with = "readable",
        skip_serializing_if = "Option::is_none"
    )]
    pub source: Option<ToolCallSource>,
    /// What the call is for, beyond its kind.
    #[serde(
        default,
        deserialize_with = "readable",
        skip_serializing_if = "Option::is_none"
    )]
    pub role: Option<ToolCallRole>,
    /// What a sub-agent did, one step per tool call, in order.
    #[serde(
        default,
        deserialize_with = "readable_steps",
        skip_serializing_if = "Option::is_none"
    )]
    pub steps: Option<Vec<ToolCallStep>>,
    /// A search's query.
    #[serde(
        default,
        deserialize_with = "readable",
        skip_serializing_if = "Option::is_none"
    )]
    pub query: Option<String>,
    /// A fetch's url.
    #[serde(
        default,
        deserialize_with = "readable",
        skip_serializing_if = "Option::is_none"
    )]
    pub url: Option<String>,
    /// The last line a read reached.
    #[serde(
        default,
        deserialize_with = "readable",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_line: Option<u64>,
    /// What the agent wrote a shell command does.
    #[serde(
        default,
        deserialize_with = "readable",
        skip_serializing_if = "Option::is_none"
    )]
    pub description: Option<String>,
    /// A model's account of what a shell command does, once a client asked for one.
    #[serde(
        default,
        deserialize_with = "readable",
        skip_serializing_if = "Option::is_none"
    )]
    pub explanation: Option<ToolCallExplanation>,
}

/// A member that does not decode is read as absent, so it hides none of its siblings.
pub(crate) fn readable<'de, T: DeserializeOwned, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    let sent = Value::deserialize(deserializer)?;
    Ok(serde_json::from_value(sent).ok())
}

/// An item that does not decode is left out, so it hides none of the others.
fn readable_items<'de, T: DeserializeOwned, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<T>>, D::Error> {
    let sent = Option::<Vec<Value>>::deserialize(deserializer)?;
    Ok(sent.map(decodable))
}

fn readable_steps<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<ToolCallStep>>, D::Error> {
    let sent: Option<Vec<Value>> = readable(deserializer)?;
    Ok(sent.map(decodable).filter(|steps| !steps.is_empty()))
}

fn decodable<T: DeserializeOwned>(sent: Vec<Value>) -> Vec<T> {
    sent.into_iter()
        .filter_map(|item| serde_json::from_value(item).ok())
        .collect()
}

/// Where a call's tool comes from.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
#[non_exhaustive]
pub enum ToolCallSource {
    /// A tool an MCP server provides.
    Mcp {
        /// Spelled as the agent configured it.
        server: String,
        /// Spelled as the server does.
        tool: String,
        /// The plugin that supplied the server.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        plugin: Option<String>,
    },
    /// A skill loaded by name.
    Skill {
        /// The whole spelling the agent used, a scope prefix included.
        name: String,
    },
    /// Work handed to a sub-agent.
    Agent {
        /// The kind of agent, spelled whole.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_type: Option<String>,
    },
    /// A tool from the agent's own tool set.
    Builtin {},
    /// Kept as received, and read as no source.
    #[serde(untagged)]
    Other(OtherTagged),
}

/// Where a model's account of a shell command stands, started by
/// [`crate::method::EXPLAIN`]. A list that would be empty is absent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
#[non_exhaustive]
pub enum ToolCallExplanation {
    /// A model is reading the command.
    Running {
        /// The scripts it was given, each as the command names it.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        scripts: Vec<String>,
    },
    /// The model answered.
    Done {
        /// What the command does, in one sentence.
        summary: String,
        /// What it deletes.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        deletes: Vec<String>,
        /// What it sends off the machine.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        leaves_machine: Vec<String>,
        /// What else it changes outside the session's directory.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        changes_outside: Vec<String>,
        /// What the account leaves open: each script the model was not given whole, then what
        /// the model could not settle.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        could_not_tell: Vec<String>,
        /// The model that answered, by its display name; absent when its agent names none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        /// The scripts it was given, each as the command names it.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        scripts: Vec<String>,
    },
    /// No answer came, or none that could be read. A client can ask again.
    Failed {},
    /// Kept as received, and read as no explanation.
    #[serde(untagged)]
    Other(OtherTagged),
}

/// What a call is, beyond its kind.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
#[non_exhaustive]
pub enum ToolCallRole {
    /// A question put to a person, or several.
    Question {
        /// In the order asked; empty when the agent does not report them.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        questions: Vec<AskedQuestion>,
        /// Whether the person refused to answer.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        declined: Option<bool>,
    },
    /// A report on background work that settled.
    TaskReport {
        /// The call reported on, by id.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin: Option<String>,
    },
    /// The agent loading tools it has deferred.
    ToolSearch {
        /// How many tools a query found.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        matches: Option<u64>,
        /// The tools a call loaded by name, in place of `matches`.
        #[serde(
            default,
            deserialize_with = "readable_items",
            skip_serializing_if = "Option::is_none"
        )]
        loaded: Option<Vec<LoadedTool>>,
    },
    /// Kept as received, and read as no role.
    #[serde(untagged)]
    Other(OtherTagged),
}

/// A variant this version does not know, or whose members it cannot read, whole.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct OtherTagged {
    /// Which variant it is.
    #[serde(rename = "type")]
    pub tag: String,
    /// Every other member, as received.
    #[serde(flatten)]
    pub members: Map<String, Value>,
}

/// One question put to a person.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AskedQuestion {
    /// As it was put.
    pub question: String,
    /// A short label for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub header: Option<String>,
    /// The choices offered; empty when the question takes free text.
    #[serde(default)]
    pub options: Vec<AskedOption>,
    /// Whether several options may be chosen; absent reads as `false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub multi_select: Option<bool>,
    /// What the person answered, as one string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<String>,
}

/// One choice a question offers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AskedOption {
    /// What a person picks it by.
    pub label: String,
    /// What choosing it means.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// A tool a tool search loaded.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct LoadedTool {
    /// As the agent spells it.
    pub name: String,
    /// Where the tool comes from, when its spelling says.
    #[serde(
        default,
        deserialize_with = "readable",
        skip_serializing_if = "Option::is_none"
    )]
    pub source: Option<ToolCallSource>,
}

/// One tool call a sub-agent made, its `kind` an open vocabulary as a call's is.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ToolCallStep {
    /// As the agent spells it.
    pub name: String,
    /// The same kinds a call has.
    pub kind: v2::ToolKind,
    /// What the step acted on, as the agent summarized it.
    #[serde(
        default,
        deserialize_with = "readable",
        skip_serializing_if = "Option::is_none"
    )]
    pub title: Option<String>,
    /// Where the step's tool comes from.
    #[serde(
        default,
        deserialize_with = "readable",
        skip_serializing_if = "Option::is_none"
    )]
    pub source: Option<ToolCallSource>,
    /// Every member this version does not know, as received.
    #[serde(flatten)]
    pub members: Map<String, Value>,
}

impl ToolCallStep {
    /// A step with nothing more said of it.
    #[must_use]
    pub fn new(name: impl Into<String>, kind: v2::ToolKind) -> Self {
        Self {
            name: name.into(),
            kind,
            title: None,
            source: None,
            members: Map::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn round_trips<T: DeserializeOwned + Serialize>(wire: &Value) -> T {
        let decoded: T = serde_json::from_value(wire.clone()).expect("decodes");
        assert_eq!(&serde_json::to_value(&decoded).expect("encodes"), wire);
        decoded
    }

    #[test]
    fn every_source_round_trips_by_its_type() {
        for wire in [
            json!({"type": "mcp", "server": "notes", "tool": "search", "plugin": "notes-kit"}),
            json!({"type": "mcp", "server": "notes", "tool": "search"}),
            json!({"type": "skill", "name": "notes:summarize"}),
            json!({"type": "agent", "agentType": "explorer"}),
            json!({"type": "agent"}),
            json!({"type": "builtin"}),
        ] {
            let source: ToolCallSource = round_trips(&wire);
            assert!(!matches!(source, ToolCallSource::Other(_)), "{wire}");
        }
    }

    #[test]
    fn every_role_round_trips_by_its_type() {
        for wire in [
            json!({"type": "question"}),
            json!({"type": "question", "declined": true, "questions": [
                {"question": "Which?", "header": "Pick", "multiSelect": true,
                 "options": [{"label": "A", "description": "The first."}], "answer": "A"},
                {"question": "Why?", "options": []}]}),
            json!({"type": "task_report", "origin": "call_6"}),
            json!({"type": "task_report"}),
            json!({"type": "tool_search", "matches": 0}),
            json!({"type": "tool_search", "loaded": [
                {"name": "a", "source": {"type": "mcp", "server": "s", "tool": "a"}},
                {"name": "b"}]}),
        ] {
            let role: ToolCallRole = round_trips(&wire);
            assert!(!matches!(role, ToolCallRole::Other(_)), "{wire}");
        }
    }

    #[test]
    fn every_explanation_round_trips_by_its_type() {
        for wire in [
            json!({"type": "running"}),
            json!({"type": "running", "scripts": ["./ship.sh"]}),
            json!({"type": "done", "summary": "Lists the files."}),
            json!({"type": "done", "summary": "Ships it.", "deletes": ["dist/"],
                "leavesMachine": ["the archive"], "changesOutside": ["~/.netrc"],
                "couldNotTell": ["what $HOST is"], "model": "Haiku", "scripts": ["./ship.sh"]}),
            json!({"type": "failed"}),
        ] {
            let read: ToolCallExplanation = round_trips(&wire);
            assert!(!matches!(read, ToolCallExplanation::Other(_)), "{wire}");
        }
    }

    #[test]
    fn a_variant_this_version_does_not_know_keeps_its_own_members() {
        let wire = json!({
            "source": {"type": "hologram", "shimmer": 4, "nested": {"a": [1, null]}},
            "role": {"type": "duet", "with": "call_2"},
            "explanation": {"type": "sung", "verse": 2},
            "steps": [{"name": "Beam", "kind": "_vendor_beam", "lux": 9,
                "source": {"type": "hologram", "shimmer": 4}}]
        });
        let meta: ToolCallMeta = round_trips(&wire);
        assert!(matches!(meta.source, Some(ToolCallSource::Other(_))));
        assert!(matches!(meta.role, Some(ToolCallRole::Other(_))));
    }

    #[test]
    fn a_known_type_whose_members_do_not_read_is_kept_whole() {
        let wire = json!({"type": "mcp", "server": 3, "tool": "t"});
        let source: ToolCallSource = round_trips(&wire);
        assert!(matches!(source, ToolCallSource::Other(_)));
    }

    #[test]
    fn a_loaded_tool_or_a_step_that_does_not_decode_hides_none_of_the_others() {
        let meta: ToolCallMeta = serde_json::from_value(json!({
            "role": {"type": "tool_search", "loaded": [
                {"name": "a"}, {"title": "b"}, 3, {"name": "c", "source": "mcp"}]},
            "steps": [{"title": "x"}, {"name": "Read", "kind": "read", "title": 3, "source": "mcp"}]
        }))
        .expect("decodes");
        let loaded = |name: &str| LoadedTool {
            name: name.into(),
            source: None,
        };
        assert_eq!(
            meta.role,
            Some(ToolCallRole::ToolSearch {
                matches: None,
                loaded: Some(vec![loaded("a"), loaded("c")]),
            })
        );
        assert_eq!(
            meta.steps,
            Some(vec![ToolCallStep::new("Read", v2::ToolKind::Read)])
        );
    }

    #[test]
    fn a_member_that_does_not_decode_hides_none_of_its_siblings() {
        let meta: ToolCallMeta = serde_json::from_value(json!({
            "source": "mcp", "role": {"origin": "call_1"}, "steps": [{"title": "x"}],
            "url": 3, "lastLine": "12", "description": 3, "query": "q"
        }))
        .expect("decodes");
        assert_eq!(
            meta,
            ToolCallMeta {
                query: Some("q".into()),
                ..ToolCallMeta::default()
            }
        );
    }
}
