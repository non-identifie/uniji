//! Where each server names the session of a tool call, held to the translator crates, which
//! `uniji` does not link.

use uniji_daemon::relay_callers::ToolCaller;

fn session_tools(name: &str) -> Option<ToolCaller> {
    uniji_cli::translated::kinds()
        .into_iter()
        .find(|kind| kind.name == name)
        .and_then(|kind| kind.session_tools)
}

#[test]
fn an_opencode_server_s_agents_name_their_caller_where_its_known_version_does() {
    assert_eq!(
        uniji_opencode::KNOWN_VERSION,
        "2.6.3",
        "re-read where OpenCode names a tool call's session \
         (packages/core/src/mcp/client.ts) before moving the pin"
    );
    assert_eq!(uniji_opencode::SESSION_ID_META, "ai.opencode/sessionID");
    assert_eq!(
        session_tools("opencode"),
        Some(ToolCaller::Named(uniji_opencode::SESSION_ID_META))
    );
}

#[test]
fn a_hydra_server_s_agents_name_their_caller_through_the_extension() {
    assert_eq!(
        uniji_hydra_acp::extension::READ_ON,
        "0.1.235",
        "re-read hydra-acp/mcp_tools/register and invoke (src/daemon/acp-ws.ts, \
         src/daemon/mcp/build-extension-server.ts) before moving the pin"
    );
    assert_eq!(
        session_tools("hydra-acp"),
        Some(ToolCaller::Named(
            uniji_hydra_acp::extension::SESSION_ID_META
        ))
    );
}

#[test]
fn an_orca_server_s_agents_get_no_session_tools_as_no_call_names_its_chat() {
    assert_eq!(session_tools("orca"), None);
}
