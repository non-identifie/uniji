//! The text a loaded skill's call opens to, read from the `SKILL.md` that
//! claude-agent-acp names under `_meta.jetbrains.air.skill.path`.
//! Specified in the ACP backend page, § claude-agent-acp's AIR extension.

use std::path::{Path, PathBuf};

use agent_client_protocol::v1::schema::{Meta, SessionUpdate};
use uniji_protocol::entry::v2;
use uniji_server::air::AirName;
use uniji_server::fold::amend_held_call;
use uniji_server::sink::TranscriptSink;

const LONGEST_SKILL_BYTES: u64 = 256 * 1024;

/// A call's skill file, as a report named it.
pub(crate) struct SkillFile {
    tool_call_id: String,
    path: PathBuf,
}

impl SkillFile {
    #[must_use]
    pub(crate) fn named_by(update: &SessionUpdate) -> Option<Self> {
        let (tool_call_id, meta) = match update {
            SessionUpdate::ToolCall(call) => (&call.tool_call_id, call.meta.as_ref()),
            SessionUpdate::ToolCallUpdate(call) => (&call.tool_call_id, call.meta.as_ref()),
            _ => return None,
        };
        Some(Self {
            tool_call_id: tool_call_id.to_string(),
            path: skill_path(meta?)?,
        })
    }

    /// Run after the report that named it is folded, since it amends that call.
    pub(crate) async fn attach<S: TranscriptSink>(self, sink: &S) {
        let Some(text) = skill_text(&self.path).await else {
            return;
        };
        amend_held_call(sink, &self.tool_call_id, |held| {
            held.content(vec![v2::ToolCallContent::from(v2::ContentBlock::from(
                text,
            ))])
        })
        .await;
    }
}

fn skill_path(meta: &Meta) -> Option<PathBuf> {
    let path = AirName::Skill.read(meta)?.get("path")?.as_str()?;
    let path = Path::new(path);
    (path.is_absolute() && path.file_name()? == "SKILL.md").then(|| path.to_path_buf())
}

async fn skill_text(path: &Path) -> Option<String> {
    let size = tokio::fs::metadata(path).await.ok()?.len();
    if size > LONGEST_SKILL_BYTES {
        tracing::debug!(path = %path.display(), size, "a skill too long to show");
        return None;
    }
    let text = tokio::fs::read_to_string(path).await.ok()?;
    let body = without_frontmatter(&text);
    (!body.is_empty()).then(|| body.to_string())
}

fn without_frontmatter(text: &str) -> &str {
    text.strip_prefix("---\n")
        .and_then(|rest| rest.split_once("\n---\n"))
        .map_or(text, |(_, body)| body.trim_start())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn meta(path: &str) -> Meta {
        json!({"jetbrains": {"air": {"version": 1, "skill": {"name": "proofread", "path": path}}}})
            .as_object()
            .cloned()
            .unwrap_or_default()
    }

    #[test]
    fn only_an_absolute_skill_md_is_read() {
        assert_eq!(
            skill_path(&meta("/home/a/skills/proofread/SKILL.md")),
            Some(PathBuf::from("/home/a/skills/proofread/SKILL.md"))
        );
        assert_eq!(skill_path(&meta("skills/proofread/SKILL.md")), None);
        assert_eq!(skill_path(&meta("/home/a/.ssh/id_ed25519")), None);
    }

    #[test]
    fn the_frontmatter_the_agent_never_reads_is_left_out() {
        assert_eq!(
            without_frontmatter("---\nname: proofread\n---\n\n# Proofread\n"),
            "# Proofread\n"
        );
        assert_eq!(without_frontmatter("# Proofread\n"), "# Proofread\n");
        assert_eq!(without_frontmatter("---\nunclosed\n"), "---\nunclosed\n");
    }

    #[tokio::test]
    async fn a_skill_too_long_to_show_or_missing_has_no_text() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let path = dir.path().join("SKILL.md");
        assert_eq!(skill_text(&path).await, None);
        let too_long = usize::try_from(LONGEST_SKILL_BYTES + 1).expect("fits");
        std::fs::write(&path, "x".repeat(too_long)).expect("writes");
        assert_eq!(skill_text(&path).await, None);
    }
}
