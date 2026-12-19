//! The capabilities the daemon declares to an adapter at `initialize`.

use agent_client_protocol::v1::schema::{
    BooleanConfigOptionCapabilities, ClientCapabilities, ClientSessionCapabilities,
    CompactionCapabilities, ElicitationCapabilities, ElicitationFormCapabilities,
    ElicitationUrlCapabilities, NoticeCapabilities, PlanCapabilities,
    SessionConfigOptionsCapabilities, SessionCursorsCapabilities, SessionRewindCapabilities,
};

/// What the daemon tells an adapter it can handle.
///
/// The boolean config option, and it has to be said out loud: ACP makes
/// `session.configOptions.boolean` an opt-in, so an agent talking to a client
/// that stays silent **must omit** its boolean options entirely. Declaring
/// support is therefore not a courtesy — without it, half the option
/// vocabulary the daemon carries would never arrive to be carried.
///
/// Compaction is declared too: without it claude-agent-acp reports a
/// compaction as a `think` tool call titled "Compact conversation" rather than
/// as ACP's `compaction_update`, which the daemon already folds.
///
/// Notices are declared too: without it claude-agent-acp writes each one into the
/// transcript as an agent message (`**Fast mode turned off:** …`), which also
/// feeds recaps and headlines, and codex-acp sends none.
///
/// Plans are declared too: with it claude-agent-acp sends an approved
/// `ExitPlanMode` and codex-acp every plan as a markdown `plan_update`, and
/// without it codex-acp's plan is message text. The wire carries markdown
/// plans before this says so.
///
/// Beyond that, form and URL elicitation. The daemon serves no filesystem or terminal
/// methods, and claiming a capability it does not implement invites requests it would
/// then have to refuse.
///
/// And claude-agent-acp's AIR capabilities, under `JetBrains` AIR's `_meta`:
/// `recommendedValue` names the model and level a `default` choice stands for,
/// and `backgroundSubagents` ends a turn at its result while its background
/// sub-agents still run. `nativeSubagentSessions` reports each sub-agent as a
/// child session and drops its Agent call, which `air_subagents` rebuilds.
/// `sessionFailure` sends a failure typed, and takes the raw detail off the
/// internal errors it replaces, so `air_failure` reads it in the same change.
///
/// `parameterizedModelPicker` asks Cursor for one row per model. Without it
/// the same agent sends a bracketed id per combination and rejects any other.
pub(crate) fn client_capabilities(command: Option<&str>) -> ClientCapabilities {
    let mut meta = uniji_server::air::declaration(command);
    meta.insert(
        "parameterizedModelPicker".to_string(),
        serde_json::json!(true),
    );
    ClientCapabilities::new()
        .session(
            ClientSessionCapabilities::new()
                .config_options(
                    SessionConfigOptionsCapabilities::new()
                        .boolean(BooleanConfigOptionCapabilities::new()),
                )
                .compaction(CompactionCapabilities::new())
                .notices(NoticeCapabilities::new())
                .cursors(SessionCursorsCapabilities::new())
                .rewind(SessionRewindCapabilities::new()),
        )
        .plan(PlanCapabilities::new())
        .elicitation(
            ElicitationCapabilities::new()
                .form(ElicitationFormCapabilities::new())
                .url(ElicitationUrlCapabilities::new()),
        )
        .meta(meta)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_agent_is_told_its_cursors_and_rewinds_are_read() {
        let declared = serde_json::to_value(client_capabilities(None)).expect("serializes");
        for member in ["cursors", "rewind"] {
            assert_eq!(
                declared["session"][member],
                serde_json::json!({}),
                "{member}"
            );
        }
    }
}
