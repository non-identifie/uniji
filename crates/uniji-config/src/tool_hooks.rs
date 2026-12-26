//! What a hook on a tool call reads and is narrowed by: the call as its agent sent it, and
//! the portable view of it in the tool profiles of
//! [Agent Plugins 1.1](https://agent-plugins.org/specification), §7.3.6 and §7.3.7.

use std::borrow::Cow;
use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{HookEvent, RaisedEnvelope};

/// Which calls a `[[hooks]]` entry's `tool` narrows a tool event to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
#[non_exhaustive]
pub enum ToolFilter {
    /// Shell commands.
    Shell,
    /// File reads.
    FileRead,
    /// File edits, writes, deletions and moves.
    FileModify,
    /// Fetches of one URL.
    WebFetch,
    /// Web searches.
    WebSearch,
    /// One tool of one MCP server.
    Mcp {
        /// The server's name, as the agent has it.
        server: String,
        /// The tool's name on that server.
        tool: String,
    },
    /// Calls no profile describes.
    Other,
}

impl ToolFilter {
    /// Whether a call with this profile, or with none, is one the filter names.
    #[must_use]
    pub fn matches(&self, profile: Option<&ToolProfile>) -> bool {
        match (self, profile) {
            (Self::Shell, Some(ToolProfile::Shell { .. }))
            | (Self::FileRead, Some(ToolProfile::FileRead { .. }))
            | (Self::FileModify, Some(ToolProfile::FileModify { .. }))
            | (Self::WebFetch, Some(ToolProfile::WebFetch { .. }))
            | (Self::WebSearch, Some(ToolProfile::WebSearch { .. }))
            | (Self::Other, None) => true,
            (Self::Mcp { server, tool }, Some(ToolProfile::Mcp { input, .. })) => {
                *server == input.server && *tool == input.name
            }
            _ => false,
        }
    }
}

impl fmt::Display for ToolFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Shell => f.write_str("shell"),
            Self::FileRead => f.write_str("file.read"),
            Self::FileModify => f.write_str("file.modify"),
            Self::WebFetch => f.write_str("web.fetch"),
            Self::WebSearch => f.write_str("web.search"),
            Self::Mcp { server, tool } => write!(f, "mcp:{server}/{tool}"),
            Self::Other => f.write_str("other"),
        }
    }
}

impl From<ToolFilter> for String {
    fn from(filter: ToolFilter) -> Self {
        filter.to_string()
    }
}

impl TryFrom<String> for ToolFilter {
    type Error = UnknownTool;

    fn try_from(word: String) -> Result<Self, UnknownTool> {
        // A pattern would be read as a literal name, and match no call.
        let named = |part: &str| {
            !part.is_empty() && !part.contains(|c: char| c.is_whitespace() || c == '*')
        };
        match word.as_str() {
            "shell" => Ok(Self::Shell),
            "file.read" => Ok(Self::FileRead),
            "file.modify" => Ok(Self::FileModify),
            "web.fetch" => Ok(Self::WebFetch),
            "web.search" => Ok(Self::WebSearch),
            "other" => Ok(Self::Other),
            _ => word
                .strip_prefix("mcp:")
                .and_then(|rest| rest.split_once('/'))
                .filter(|(server, tool)| named(server) && named(tool))
                .map(|(server, tool)| Self::Mcp {
                    server: server.to_string(),
                    tool: tool.to_string(),
                })
                .ok_or(UnknownTool(word)),
        }
    }
}

impl JsonSchema for ToolFilter {
    fn schema_name() -> Cow<'static, str> {
        "ToolFilter".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "A kind of tool call, one tool of one MCP server as `mcp:<server>/<tool>`, or `other` for a call of no known kind.",
            "type": "string",
            "pattern": r"^(shell|file\.read|file\.modify|web\.fetch|web\.search|other|mcp:[^\s*/]+/[^\s*]+)$"
        })
    }
}

/// A `tool` that names no kind of call.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "`{0}` is not a tool a hook can narrow to: use `shell`, `file.read`, `file.modify`, \
     `web.fetch`, `web.search`, `mcp:<server>/<tool>` or `other`"
)]
pub struct UnknownTool(String);

/// The portable view of a tool call, named from what the call does. `result` is there on
/// `PostToolUse` alone, and absent where the profile cannot say what the call gave.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "name")]
#[non_exhaustive]
pub enum ToolProfile {
    /// A shell command.
    #[serde(rename = "shell")]
    Shell {
        /// What runs.
        input: ShellInput,
        /// What it printed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<ShellResult>,
    },
    /// A read of one file.
    #[serde(rename = "file.read")]
    FileRead {
        /// What is read.
        input: FileReadInput,
        /// What was read.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<FileReadResult>,
    },
    /// A change to one or more files.
    #[serde(rename = "file.modify")]
    FileModify {
        /// What changes.
        input: FileModifyInput,
        /// How it went.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<FileModifyResult>,
    },
    /// A fetch of one URL.
    #[serde(rename = "web.fetch")]
    WebFetch {
        /// What is fetched.
        input: WebFetchInput,
        /// What the server answered.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<WebFetchResult>,
    },
    /// A web search.
    #[serde(rename = "web.search")]
    WebSearch {
        /// What is searched for.
        input: WebSearchInput,
        /// What was found.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<WebSearchResult>,
    },
    /// A call of an MCP server's tool.
    #[serde(rename = "mcp")]
    Mcp {
        /// The call.
        input: McpInput,
        /// MCP's `CallToolResult`, as the server sent it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<Map<String, Value>>,
    },
}

impl ToolProfile {
    fn has_result(&self) -> bool {
        match self {
            Self::Shell { result, .. } => result.is_some(),
            Self::FileRead { result, .. } => result.is_some(),
            Self::FileModify { result, .. } => result.is_some(),
            Self::WebFetch { result, .. } => result.is_some(),
            Self::WebSearch { result, .. } => result.is_some(),
            Self::Mcp { result, .. } => result.is_some(),
        }
    }
}

/// What a shell call runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ShellInput {
    /// The exact string the shell runs.
    pub command: String,
}

/// What a shell call gave.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ShellResult {
    /// Standard output and standard error, in one string.
    pub output: String,
    /// The exit code.
    pub exit_code: i64,
}

/// What a file read reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FileReadInput {
    /// The file's path, absolute save where the agent does not say what the model's relative or
    /// `~` path is relative to.
    pub path: String,
}

/// What a file read gave.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
#[non_exhaustive]
pub enum FileReadResult {
    /// The file was read.
    Read {
        /// What it holds.
        content: Vec<ProfileContent>,
    },
    /// The read failed.
    Failed {
        /// Why.
        error: String,
    },
}

/// One piece of what a file read gave.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ProfileContent {
    /// Text.
    Text {
        /// The text.
        text: String,
    },
    /// Bytes.
    Binary {
        /// Their media type.
        media_type: String,
        /// The bytes, in base64.
        data: String,
    },
}

/// What a file change does.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FileModifyInput {
    /// Each change, in no promised order.
    pub operations: Vec<FileOperation>,
}

/// One change to one file, its paths absolute save as [`FileReadInput::path`] says.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum FileOperation {
    /// Part of the file is replaced.
    Edit {
        /// The file.
        path: String,
    },
    /// The whole file is written.
    Write {
        /// The file.
        path: String,
    },
    /// The file is deleted.
    Delete {
        /// The file.
        path: String,
    },
    /// The file is moved.
    Move {
        /// Where it was.
        from: String,
        /// Where it goes.
        to: String,
    },
}

/// How a file change went: `{}` when it was made.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FileModifyResult {
    /// Why it failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// What a fetch asks for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WebFetchInput {
    /// The absolute URL.
    pub url: String,
}

/// What a fetch gave.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WebFetchResult {
    /// The status of the response `content` is from, from 100 through 599.
    #[serde(deserialize_with = "http_status")]
    #[schemars(range(min = 100, max = 599))]
    pub status_code: u16,
    /// The response, as text.
    pub content: Vec<TextContent>,
}

/// One piece of what a fetch gave, which is text alone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum TextContent {
    /// Text.
    Text {
        /// The text.
        text: String,
    },
}

fn http_status<'de, D: serde::Deserializer<'de>>(from: D) -> Result<u16, D::Error> {
    let status = u16::deserialize(from)?;
    if (100..=599).contains(&status) {
        Ok(status)
    } else {
        Err(serde::de::Error::custom(format!(
            "status_code {status} is not an HTTP status"
        )))
    }
}

/// What a search asks for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WebSearchInput {
    /// Each query.
    pub queries: Vec<String>,
}

/// What a search gave.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
#[non_exhaustive]
pub enum WebSearchResult {
    /// The search ran.
    Found {
        /// Each page found.
        items: Vec<WebSearchItem>,
    },
    /// The search failed.
    Failed {
        /// Why.
        error: String,
    },
}

/// One page a search found.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WebSearchItem {
    /// Its address.
    pub url: String,
    /// Its title.
    pub title: String,
    /// The extract the search gave, where it gave one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snippet: Option<String>,
}

/// A call of an MCP server's tool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct McpInput {
    /// The server's name, which Uniji adds to the standard's fields.
    pub server: String,
    /// The tool's name on that server.
    pub name: String,
    /// What it is called with, `{}` where the call names nothing.
    pub arguments: Map<String, Value>,
}

/// What a `PreToolUse` hook reads beside its `hook_event_name`: the envelope every event
/// carries, and the call.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ToolCall {
    /// The session the call was made in.
    #[serde(flatten)]
    pub envelope: RaisedEnvelope,
    /// The agent's id for the call.
    pub tool_use_id: String,
    /// The agent's own name for the tool.
    pub tool_name: String,
    /// What the agent calls the tool with, in its own shape.
    pub tool_input: Value,
    /// The portable view of the call, absent when no profile describes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_profile: Option<ToolProfile>,
}

impl ToolCall {
    /// Replaces the input the tool is called with. The profile follows where the new command
    /// or arguments can be read off `input`, and is dropped where they cannot, so it never
    /// describes the call that was replaced.
    pub fn rewrite(&mut self, input: Value) {
        self.tool_profile = match self.tool_profile.take() {
            Some(ToolProfile::Shell { input: shell, .. })
                if self.tool_input["command"] == shell.command.as_str() =>
            {
                input["command"].as_str().map(|command| ToolProfile::Shell {
                    input: ShellInput {
                        command: command.to_string(),
                    },
                    result: None,
                })
            }
            Some(ToolProfile::Mcp { input: call, .. })
                if self.tool_input.as_object() == Some(&call.arguments) =>
            {
                input.as_object().map(|arguments| ToolProfile::Mcp {
                    input: McpInput {
                        arguments: arguments.clone(),
                        ..call
                    },
                    result: None,
                })
            }
            _ => None,
        };
        self.tool_input = input;
    }
}

/// What a `PostToolUse` hook reads beside its `hook_event_name`: the call, and what it gave.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ToolCallEnded {
    /// The call, whose profile carries its `result` where the profile can say it.
    #[serde(flatten)]
    pub call: ToolCall,
    /// What the tool gave, in the agent's own shape.
    pub tool_result: Value,
}

/// One tool event, as a hook reads it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "hook_event_name")]
#[non_exhaustive]
pub enum ToolHookInput {
    /// A tool is about to run.
    PreToolUse(ToolCall),
    /// A tool ran.
    PostToolUse(ToolCallEnded),
}

/// A `tool_profile` whose `result` does not fit its event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum MisplacedResult {
    /// A result before the call ran.
    #[error("`tool_profile` has a `result` on PreToolUse, before the call ran")]
    Early,
}

impl ToolHookInput {
    /// Checks what the type does not rule out: a profile has a `result` only after the call.
    ///
    /// # Errors
    ///
    /// When the `result` is there too early.
    pub fn check(&self) -> Result<(), MisplacedResult> {
        match self {
            Self::PreToolUse(call)
                if call
                    .tool_profile
                    .as_ref()
                    .is_some_and(ToolProfile::has_result) =>
            {
                Err(MisplacedResult::Early)
            }
            _ => Ok(()),
        }
    }

    /// The event whose hooks read it.
    #[must_use]
    pub fn event(&self) -> HookEvent {
        match self {
            Self::PreToolUse(_) => HookEvent::PreToolUse,
            Self::PostToolUse(_) => HookEvent::PostToolUse,
        }
    }

    /// The call it is about.
    #[must_use]
    pub fn call(&self) -> &ToolCall {
        match self {
            Self::PreToolUse(call) => call,
            Self::PostToolUse(ended) => &ended.call,
        }
    }

    /// The call it is about, to complete or rewrite.
    pub fn call_mut(&mut self) -> &mut ToolCall {
        match self {
            Self::PreToolUse(call) => call,
            Self::PostToolUse(ended) => &mut ended.call,
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn filter(word: &str) -> Result<ToolFilter, UnknownTool> {
        ToolFilter::try_from(word.to_string())
    }

    #[test]
    fn a_tool_filter_reads_back_as_written_and_refuses_what_names_no_call() {
        for word in [
            "shell",
            "file.read",
            "file.modify",
            "web.fetch",
            "web.search",
            "mcp:github/create_pull_request",
            "mcp:files/a/b",
            "other",
        ] {
            assert_eq!(String::from(filter(word).expect("reads")), word);
        }
        for word in [
            "",
            "Bash",
            "mcp",
            "mcp:",
            "mcp:github",
            "mcp:github/",
            "mcp:/x",
            "mcp:github/*",
            "mcp:*/x",
            "SHELL",
            "shell ",
        ] {
            let refused = filter(word).expect_err(word).to_string();
            assert!(refused.contains(&format!("`{word}`")), "{refused}");
        }
    }

    #[test]
    fn a_tool_filter_matches_its_own_profile_and_other_matches_none() {
        let profiles = [
            json!({"name": "shell", "input": {"command": "ls"}}),
            json!({"name": "file.read", "input": {"path": "/a"}}),
            json!({"name": "file.modify", "input": {"operations": []}}),
            json!({"name": "web.fetch", "input": {"url": "https://example.com"}}),
            json!({"name": "web.search", "input": {"queries": ["q"]}}),
            json!({"name": "mcp", "input": {"server": "s", "name": "t", "arguments": {}}}),
        ]
        .map(|profile| serde_json::from_value::<ToolProfile>(profile).expect("decodes"));
        let filters = [
            "shell",
            "file.read",
            "file.modify",
            "web.fetch",
            "web.search",
            "mcp:s/t",
        ]
        .map(|word| filter(word).expect("reads"));
        for (nth, filter) in filters.iter().enumerate() {
            for (other, profile) in profiles.iter().enumerate() {
                assert_eq!(filter.matches(Some(profile)), nth == other, "{filter}");
            }
            assert!(!filter.matches(None), "{filter}");
        }
        assert!(!filter("mcp:s/u").expect("reads").matches(profiles.last()));
        assert!(!filter("mcp:r/t").expect("reads").matches(profiles.last()));
        let other = filter("other").expect("reads");
        assert!(other.matches(None));
        assert!(!other.matches(profiles.first()));
    }

    #[test]
    fn every_profile_carries_the_standards_fields_and_its_result() {
        for profile in [
            json!({"name": "shell", "input": {"command": "ls"},
                "result": {"output": "a\n", "exit_code": 0}}),
            json!({"name": "file.read", "input": {"path": "/a"}, "result": {"content": [
                {"type": "text", "text": "x"},
                {"type": "binary", "media_type": "image/png", "data": "AA=="}]}}),
            json!({"name": "file.read", "input": {"path": "/a"}, "result": {"error": "gone"}}),
            json!({"name": "file.modify", "input": {"operations": [
                {"kind": "edit", "path": "/a"}, {"kind": "write", "path": "/b"},
                {"kind": "delete", "path": "/c"}, {"kind": "move", "from": "/d", "to": "/e"}]},
                "result": {}}),
            json!({"name": "file.modify", "input": {"operations": []}, "result": {"error": "no"}}),
            json!({"name": "web.fetch", "input": {"url": "https://example.com"},
                "result": {"status_code": 404, "content": [{"type": "text", "text": "none"}]}}),
            json!({"name": "web.search", "input": {"queries": ["a", "b"]}, "result": {"items": [
                {"url": "https://example.com", "title": "t"},
                {"url": "https://example.org", "title": "u", "snippet": "s"}]}}),
            json!({"name": "web.search", "input": {"queries": ["a"]}, "result": {"error": "no"}}),
            json!({"name": "mcp",
                "input": {"server": "s", "name": "t", "arguments": {"a": 1}},
                "result": {"content": [], "isError": true}}),
        ] {
            let event = json!({
                "hook_event_name": "PostToolUse", "agent": "claude", "tool_use_id": "u1",
                "tool_name": "native", "tool_input": {"a": 1}, "tool_result": "native",
                "tool_profile": profile,
            });
            let read: ToolHookInput = serde_json::from_value(event.clone()).expect("decodes");
            assert_eq!(read.event(), HookEvent::PostToolUse);
            assert_eq!(read.check(), Ok(()));
            assert_eq!(serde_json::to_value(read).expect("encodes"), event);
        }
    }

    #[test]
    fn a_fetch_gives_text_and_an_http_status() {
        let text = json!({"type": "text", "text": "x"});
        let binary = json!({"type": "binary", "media_type": "image/png", "data": "AA=="});
        for (status, content, taken) in [
            (100, &text, true),
            (599, &text, true),
            (99, &text, false),
            (600, &text, false),
            (200, &binary, false),
        ] {
            let result = json!({"status_code": status, "content": [content]});
            let read = serde_json::from_value::<WebFetchResult>(result);
            assert_eq!(read.is_ok(), taken, "{status} {content}");
        }
    }

    fn call(input: &Value, profile: &Value) -> ToolCall {
        serde_json::from_value(json!({
            "agent": "claude", "tool_use_id": "u1", "tool_name": "native",
            "tool_input": input, "tool_profile": profile,
        }))
        .expect("decodes")
    }

    #[test]
    fn a_rewrite_never_leaves_the_replaced_call_in_the_profile() {
        let shell = json!({"name": "shell", "input": {"command": "git status"}});
        let mut rewritten = call(&json!({"command": "git status"}), &shell);
        rewritten.rewrite(json!({"command": "rtk git status"}));
        assert_eq!(rewritten.tool_input, json!({"command": "rtk git status"}));
        assert_eq!(
            serde_json::to_value(&rewritten.tool_profile).expect("encodes"),
            json!({"name": "shell", "input": {"command": "rtk git status"}})
        );

        let mut elsewhere = call(&json!({"cmd": "git status"}), &shell);
        elsewhere.rewrite(json!({"cmd": "rtk git status"}));
        assert_eq!(elsewhere.tool_profile, None);

        let mcp =
            json!({"name": "mcp", "input": {"server": "s", "name": "t", "arguments": {"a": 1}}});
        let mut mcp = call(&json!({"a": 1}), &mcp);
        mcp.rewrite(json!({"a": 2}));
        assert_eq!(
            serde_json::to_value(&mcp.tool_profile).expect("encodes")["input"],
            json!({"server": "s", "name": "t", "arguments": {"a": 2}})
        );

        let read = json!({"name": "file.read", "input": {"path": "/a"}});
        let mut read = call(&json!({"file_path": "/a"}), &read);
        read.rewrite(json!({"file_path": "/b"}));
        assert_eq!(read.tool_profile, None);
    }

    fn parse(source: &str) -> Result<crate::UserConfig, crate::UserConfigError> {
        crate::UserConfig::parse(source, std::path::Path::new("config.toml"))
    }

    #[test]
    fn a_tool_hook_reads_its_tool_and_falls_open() {
        let config = parse(
            "[[hooks]]\nevent = \"PreToolUse\"\ntool = \"shell\"\ncommand = \"gate\"\n\
             [[hooks]]\nevent = \"PreToolUse\"\ntool = \"mcp:github/merge\"\ncommand = \"gate\"\non-failure = \"deny\"\n\
             [[hooks]]\nevent = \"PostToolUse\"\ncommand = \"log\"\n",
        )
        .unwrap();
        let [shell, mcp, after] = config.hooks.as_slice() else {
            panic!("three hooks: {:?}", config.hooks);
        };
        assert_eq!(shell.tool, Some(crate::ToolFilter::Shell));
        assert_eq!(shell.failure(), crate::OnFailure::Allow);
        assert_eq!(shell.timeout_seconds(), crate::DEFAULT_TIMEOUT_SECONDS);
        assert_eq!(
            mcp.tool,
            Some(crate::ToolFilter::Mcp {
                server: "github".into(),
                tool: "merge".into()
            })
        );
        assert_eq!(mcp.failure(), crate::OnFailure::Deny);
        assert_eq!(after.tool, None);
        assert_eq!(after.failure(), crate::OnFailure::Allow);
        assert_eq!(after.timeout_seconds(), crate::OBSERVER_TIMEOUT_SECONDS);
    }

    #[test]
    fn a_tool_hook_that_would_never_run_or_never_hold_refuses_the_file() {
        for (event, extra, said) in [
            ("PreToolUse", "command = \"b\"\ntool = \"Bash\"", "`Bash`"),
            (
                "PostToolUse",
                "command = \"b\"\ntool = \"mcp:x/*\"",
                "`mcp:x/*`",
            ),
            (
                "PreToolUse",
                "command = \"b\"\nsource = \"new\"",
                "`source`",
            ),
            (
                "PostToolUse",
                "command = \"b\"\non-failure = \"deny\"",
                "nothing to refuse",
            ),
            ("PreToolUse", "followup = \"x\"", "a turn can start"),
            ("PostToolUse", "skill = \"x\"", "a turn can start"),
            (
                "PreToolUse",
                "side-chat = { prompt = \"x\" }",
                "does not run on",
            ),
        ] {
            let source = format!("[[hooks]]\nevent = \"{event}\"\n{extra}\n");
            let err = parse(&source).expect_err("refuses").to_string();
            assert!(err.contains(said), "{event} {extra}: {err}");
        }
    }
}
