//! What a stored `_meta` holds of Uniji's, described for the schema. `source`, `role`,
//! `steps` and `uniji/review` are stored as they come, so this is where their members
//! are named.

#![allow(
    dead_code,
    reason = "These types are read for their schema, and none is ever built."
)]

use std::path::PathBuf;

use schemars::JsonSchema;

/// The keys of Uniji's a stored `_meta` holds, beside an agent's own.
#[derive(JsonSchema)]
pub(super) struct Meta {
    #[serde(rename = "sh.uniji/message")]
    message: Option<MessageMeta>,
    #[serde(rename = "sh.uniji/toolCall")]
    tool_call: Option<ToolCallMeta>,
    #[serde(rename = "sh.uniji/resource")]
    resource: Option<ResourceMeta>,
    #[serde(rename = "sh.uniji/location")]
    location: Option<LocationMeta>,
    #[serde(rename = "sh.uniji/diffChange")]
    diff: Option<DiffMeta>,
    #[serde(rename = "sh.uniji/property")]
    property: Option<PropertyMeta>,
    #[serde(rename = "sh.uniji/enumOption")]
    enum_option: Option<EnumOptionMeta>,
    #[serde(rename = "sh.uniji/option")]
    option: Option<OptionMeta>,
    #[serde(rename = "sh.uniji/choice")]
    choice: Option<ChoiceMeta>,
    #[serde(rename = "sh.uniji/media")]
    media: Option<MediaMeta>,
    #[serde(rename = "sh.uniji/review")]
    review: Option<ReviewMeta>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
struct MessageMeta {
    sender: Option<Sender>,
    delivery: Option<Delivery>,
    links: Option<Vec<FileLink>>,
    session_links: Option<Vec<SessionMention>>,
    external_links: Option<Vec<ExternalLink>>,
    progress_update: Option<bool>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
struct Sender {
    /// Absent on a `session_message` that names no sender; a build before it always wrote one.
    session_id: Option<String>,
    title: Option<String>,
    /// Written by builds before review took its own key, and kept as it comes; nothing reads it.
    review: Option<SubmittedReview>,
}

#[derive(JsonSchema)]
struct Delivery {
    name: String,
    /// Absent on a scheduled job's output, and on every delivery a build before it wrote.
    hook: Option<bool>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
struct FileLink {
    start: u32,
    end: u32,
    uri: String,
    /// Absent on a link to a text file, and on every link a build before it wrote.
    mime_type: Option<String>,
    line: Option<u32>,
    heading: Option<String>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
struct SessionMention {
    start: u32,
    end: u32,
    session_id: String,
}

#[derive(JsonSchema)]
struct ExternalLink {
    start: u32,
    end: u32,
    url: String,
    label: String,
    glyph: String,
    rule: String,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
struct ToolCallMeta {
    source: Option<CallSource>,
    role: Option<CallRole>,
    steps: Option<Vec<CallStep>>,
    query: Option<String>,
    url: Option<String>,
    last_line: Option<u64>,
    description: Option<String>,
    explanation: Option<Explanation>,
}

/// Where a model's account of a shell command stands.
#[derive(JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Explanation {
    Running {
        scripts: Option<Vec<String>>,
    },
    #[serde(rename_all = "camelCase")]
    Done {
        summary: String,
        deletes: Option<Vec<String>>,
        leaves_machine: Option<Vec<String>>,
        changes_outside: Option<Vec<String>>,
        could_not_tell: Option<Vec<String>>,
        model: Option<String>,
        scripts: Option<Vec<String>>,
    },
    Failed {},
}

/// Where a call comes from.
#[derive(JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
enum CallSource {
    Mcp {
        server: String,
        tool: String,
        plugin: Option<String>,
    },
    Skill {
        name: String,
    },
    #[serde(rename_all = "camelCase")]
    Agent {
        agent_type: Option<String>,
    },
    Builtin {},
}

/// What a call is.
#[derive(JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
enum CallRole {
    Question {
        questions: Option<Vec<Asked>>,
        declined: Option<bool>,
    },
    TaskReport {
        origin: Option<String>,
    },
    ToolSearch {
        matches: Option<u64>,
        loaded: Option<Vec<LoadedTool>>,
    },
}

/// A question put to a person, and what they answered.
#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
struct Asked {
    question: String,
    header: Option<String>,
    options: Vec<AskedOption>,
    multi_select: Option<bool>,
    answer: Option<String>,
}

#[derive(JsonSchema)]
struct AskedOption {
    label: String,
    description: Option<String>,
}

#[derive(JsonSchema)]
struct LoadedTool {
    name: String,
    source: Option<CallSource>,
}

/// One tool call a sub-agent made.
#[derive(JsonSchema)]
struct CallStep {
    name: String,
    kind: String,
    title: Option<String>,
    source: Option<CallSource>,
}

#[derive(JsonSchema)]
struct ResourceMeta {
    links: Option<Vec<FileLink>>,
}

#[derive(JsonSchema)]
struct LocationMeta {
    uri: Option<String>,
}

#[derive(JsonSchema)]
struct DiffMeta {
    unplaced: Option<bool>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
struct PropertyMeta {
    free_text_for: Option<String>,
}

#[derive(JsonSchema)]
struct EnumOptionMeta {
    preview: Option<String>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
struct OptionMeta {
    read_only: Option<bool>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
struct ChoiceMeta {
    default: Option<bool>,
    recommended: Option<bool>,
    ladder: Option<String>,
    no_level: Option<bool>,
}

#[derive(JsonSchema)]
struct MediaMeta {
    width: Option<u32>,
    height: Option<u32>,
    path: Option<PathBuf>,
}

/// What `uniji/review` holds: on a tool call, the review it posted; on a user message, the
/// review it submits.
#[derive(JsonSchema)]
#[serde(untagged)]
enum ReviewMeta {
    Posted(Review),
    Submitted(SubmittedReview),
}

#[derive(JsonSchema)]
struct SubmittedReview {
    id: String,
    title: String,
}

/// The summary of the review a call posted.
#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
struct Review {
    id: String,
    title: String,
    item_count: u32,
    kinds: Vec<String>,
    replaces: Option<String>,
    state: String,
    posted_at: u64,
}
