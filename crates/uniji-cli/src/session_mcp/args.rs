//! What each session tool takes.

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::path::PathBuf;

use rmcp::schemars;
use serde::Deserialize;

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct RenameArgs {
    /// At most 200 characters.
    pub(super) title: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ForkArgs {
    /// A few words, at most 200 characters.
    pub(super) title: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ArchiveArgs {
    /// Another session's, from `list_sessions`: archived at once, its running turn stopped.
    pub(super) id: Option<String>,
    /// What you checked.
    pub(super) note: Option<String>,
    /// Skips the checks, only when the user dismissed them.
    pub(super) force: Option<bool>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ListArgs {
    /// Include archived sessions.
    pub(super) archived: Option<bool>,
    /// Absolute; only sessions there.
    pub(super) cwd: Option<PathBuf>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct GetArgs {
    /// From `list_sessions`; absent is this session.
    pub(super) id: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct CloseArgs {
    /// From `list_sessions`.
    pub(super) id: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ConfigureArgs {
    /// From `list_sessions`; absent is this session.
    pub(super) id: Option<String>,
    /// A value or name the agent offers, as for effort and mode.
    pub(super) model: Option<String>,
    pub(super) effort: Option<String>,
    pub(super) mode: Option<String>,
    /// Others, by their id in `get_session`'s settings.
    #[serde(default)]
    #[schemars(schema_with = "options_schema")]
    pub(super) options: Option<BTreeMap<String, serde_json::Value>>,
}

fn options_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "object",
        "additionalProperties": {"type": ["string", "boolean"]},
    })
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct AttachArgs {
    /// Absolute, ~/, or relative to this session's directory, in a directory the daemon
    /// reads; at most 32 MiB.
    pub(super) path: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct SendArgs {
    /// From `list_sessions`.
    pub(super) id: String,
    pub(super) message: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct StartArgs {
    /// A name `list_sessions` shows; absent is the default.
    pub(super) agent: Option<String>,
    /// Absolute; absent is this session's.
    pub(super) cwd: Option<String>,
    /// Run in a new worktree of that repository.
    pub(super) worktree: Option<bool>,
    pub(super) title: Option<String>,
    /// Its first message; the turn is not awaited.
    pub(super) prompt: Option<String>,
    /// A value or name the agent offers, as for effort and mode.
    pub(super) model: Option<String>,
    pub(super) effort: Option<String>,
    /// The approval and sandboxing preset, such as read-only.
    pub(super) mode: Option<String>,
    /// For automation nobody watches: listed apart, reaching the user only when it needs them.
    pub(super) unattended: Option<bool>,
    /// Message this session when that turn ends: no need to wait.
    pub(super) notify_on_finish: Option<bool>,
    /// Experimental: start it then, with no parent: `+2h`, `tomorrow 07:00` or RFC 3339.
    /// Needs a prompt.
    pub(super) at: Option<String>,
}

impl StartArgs {
    pub(super) fn asked(&self) -> crate::session::Asked<'_> {
        crate::session::Asked {
            model: self.model.as_deref(),
            effort: self.effort.as_deref(),
            mode: self.mode.as_deref(),
        }
    }
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "kebab-case")]
#[schemars(inline)]
pub(super) enum UntilArg {
    Idle,
    #[serde(rename = "requires_action")]
    RequiresAction,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct WaitArgs {
    /// From `list_sessions`.
    pub(super) id: String,
    /// Default idle, the turn's end; `requires_action` also stops once it needs the user.
    pub(super) until: Option<UntilArg>,
    /// Seconds, default 50; a client may cut a longer call.
    pub(super) timeout: Option<u64>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ReadReplyArgs {
    /// From `list_sessions`.
    pub(super) id: String,
    /// Read the last N turns instead: prompts, replies and tool calls.
    pub(super) turns: Option<NonZeroU32>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct RequestAttentionArgs {
    /// One line, at most 200 characters, what to act on first.
    pub(super) reason: String,
    /// Markdown: links, what to decide. At most 2,000 characters.
    pub(super) details: Option<String>,
}
