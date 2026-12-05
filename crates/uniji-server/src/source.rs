//! Where a tool call comes from, the `source` of a call's `sh.uniji/toolCall` meta.

use agent_client_protocol::v1::schema::Meta;
use serde_json::Value;
use uniji_protocol::meta::{self, key};
use uniji_protocol::tool_call::ToolCallSource;

/// Claude Code's spelling of an MCP tool, `mcp__<server>__<tool>`, with a
/// plugin's server spelled `plugin_<plugin>_<server>`.
#[must_use]
pub fn claude_mcp_source(name: &str) -> Option<ToolCallSource> {
    let qualified = name.strip_prefix("mcp__")?;
    let (server, tool) = qualified.split_once("__")?;
    // A plugin name with an underscore misreads: kebab-case is a convention, not a rule.
    // https://code.claude.com/docs/en/plugins-reference#name
    let (plugin, server) = server
        .strip_prefix("plugin_")
        .and_then(|rest| rest.split_once('_'))
        .map_or((None, server), |(plugin, server)| (Some(plugin), server));
    Some(ToolCallSource::Mcp {
        server: server.to_string(),
        tool: tool.to_string(),
        plugin: plugin.map(str::to_string),
    })
}

/// A call's source read off a tool's name, for a translator that knows which
/// agent named it: Claude's MCP spelling, else a tool the agent brought itself.
#[must_use]
pub fn named_call_source(tool_name: &str) -> ToolCallSource {
    claude_mcp_source(tool_name).unwrap_or(ToolCallSource::Builtin {})
}

/// An ACP call's source, read only off claude-agent-acp's
/// `_meta.claudeCode.toolName`: ACP's own `name` is opaque, so a spelling is
/// trusted only where the agent that wrote it is known.
pub(crate) fn acp_call_source(meta: Option<&Meta>) -> Option<ToolCallSource> {
    let tool_name = meta?.get("claudeCode")?.get("toolName")?.as_str()?;
    Some(named_call_source(tool_name))
}

/// The source a translator named itself on the call it sent, which outranks
/// reading one off an ACP spelling. Raw, so a member no type knows is relayed.
pub(crate) fn carried_call_source(meta: Option<&Meta>) -> Option<Value> {
    meta::member(meta, key::TOOL_CALL, "source").cloned()
}

/// What a translator said the call is, which no ACP update can say.
pub(crate) fn carried_call_role(meta: Option<&Meta>) -> Option<Value> {
    meta::member(meta, key::TOOL_CALL, "role").cloned()
}

/// claude-agent-acp opens a `Skill` call titled `Load skill` and names the skill
/// only in a later update, so the title is read at each report, not the first.
pub(crate) fn acp_skill_source(name: Option<&str>, title: Option<&str>) -> Option<ToolCallSource> {
    if name? != "Skill" {
        return None;
    }
    let skill = title?.strip_prefix("Load skill: ")?;
    (!skill.is_empty()).then(|| ToolCallSource::Skill {
        name: skill.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn source(wire: serde_json::Value) -> ToolCallSource {
        serde_json::from_value(wire).expect("a source")
    }

    fn claude_meta(tool_name: &str) -> Meta {
        json!({"claudeCode": {"toolName": tool_name}})
            .as_object()
            .cloned()
            .unwrap_or_default()
    }

    #[test]
    fn a_claude_mcp_tool_names_its_server_and_tool() {
        assert_eq!(
            acp_call_source(Some(&claude_meta("mcp__safari__evaluate_javascript"))),
            Some(source(
                json!({"type": "mcp", "server": "safari", "tool": "evaluate_javascript"})
            ))
        );
    }

    #[test]
    fn a_plugins_mcp_tool_names_the_same_server_and_its_plugin() {
        assert_eq!(
            claude_mcp_source("mcp__plugin_xcode-integration_xcode__XcodeListWorkspaces"),
            Some(source(
                json!({"type": "mcp", "server": "xcode", "tool": "XcodeListWorkspaces",
                "plugin": "xcode-integration"})
            ))
        );
    }

    #[test]
    fn a_claude_tool_without_an_mcp_spelling_is_builtin() {
        for name in ["Read", "ToolSearch", "EnterWorktree"] {
            assert_eq!(
                acp_call_source(Some(&claude_meta(name))),
                Some(ToolCallSource::Builtin {})
            );
        }
    }

    #[test]
    fn an_unknown_agent_carries_no_source() {
        let other = json!({"other": {"toolName": "mcp__a__b"}})
            .as_object()
            .cloned();
        assert_eq!(acp_call_source(other.as_ref()), None);
        assert_eq!(acp_call_source(None), None);
    }

    #[test]
    fn a_skill_names_the_skill_it_loads_from_its_title_whole() {
        assert_eq!(
            acp_skill_source(Some("Skill"), Some("Load skill: acme:acme-tasks")),
            Some(source(json!({"type": "skill", "name": "acme:acme-tasks"})))
        );
    }

    #[test]
    fn a_title_naming_no_skill_or_another_tool_reads_no_skill() {
        for (name, title) in [
            (Some("Skill"), Some("Load skill")),
            (Some("Skill"), Some("Load skill: ")),
            (Some("Skill"), None),
            (Some("Read"), Some("Load skill: proofread")),
            (None, Some("Load skill: proofread")),
        ] {
            assert_eq!(acp_skill_source(name, title), None);
        }
    }
}
