//! A relayed server's agent and account names, as the client reads them behind the hub:
//! `<server>/<name>`. The core's stay bare.

use serde_json::Value;

use uniji_config::SERVER_NAME_SEPARATOR;
use uniji_protocol::meta::key;
use uniji_protocol::session::SessionInfo;

use crate::merge::BackendId;

pub(super) fn prefixed(server: &BackendId, name: &str) -> String {
    format!("{server}{SERVER_NAME_SEPARATOR}{name}")
}

/// The relayed server whose id prefixes `name`, and the name it knows.
pub(super) fn split<'a>(
    relayed: impl IntoIterator<Item = (usize, &'a BackendId)>,
    name: &str,
) -> Option<(usize, String)> {
    relayed.into_iter().find_map(|(index, server)| {
        name.strip_prefix(server.0.as_str())
            .and_then(|rest| rest.strip_prefix(SERVER_NAME_SEPARATOR))
            .map(|bare| (index, bare.to_string()))
    })
}

fn prefix_string(server: &BackendId, value: Option<&mut Value>) {
    if let Some(value) = value
        && let Some(name) = value.as_str()
    {
        *value = Value::String(prefixed(server, name));
    }
}

/// An array of advertised agents, each `{name, …}`: renamed, and on the backend `backend_of`
/// reads from the one it named. One with no `label` is shown by its own name, not the prefixed
/// one.
pub(super) fn prefix_agents(
    server: &BackendId,
    backend_of: impl Fn(Option<&str>) -> String,
    agents: &mut Value,
) {
    for agent in agents.as_array_mut().into_iter().flatten() {
        let name = agent.get("name").cloned();
        prefix_string(server, agent.get_mut("name"));
        let backend = backend_of(agent.get("backend").and_then(Value::as_str));
        if let Some(agent) = agent.as_object_mut() {
            agent.insert("backend".to_string(), backend.into());
            if let Some(name) = name {
                agent.entry("label").or_insert(name);
            }
        }
    }
}

pub(super) fn prefix_account(server: &BackendId, account: &mut Value) {
    prefix_string(server, account.get_mut("accountId"));
    for agent in account
        .get_mut("agents")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        prefix_string(server, Some(agent));
    }
}

pub(super) fn prefix_accounts(server: &BackendId, accounts: &mut Value) {
    for account in accounts.as_array_mut().into_iter().flatten() {
        prefix_account(server, account);
    }
}

/// A session row's agent and account.
pub(super) fn prefix_row(server: &BackendId, row: &mut Value) {
    let Some(meta) = row
        .get_mut("_meta")
        .and_then(|meta| meta.get_mut(key::SESSION))
    else {
        return;
    };
    prefix_string(server, meta.get_mut("agent"));
    prefix_string(server, meta.get_mut("account"));
}

/// `row`, listed by the relayed `server`, with its agent and account as a client of the hub
/// reads them.
#[must_use]
pub fn relayed_row(server: &BackendId, mut row: SessionInfo) -> SessionInfo {
    row.uniji.adapter = prefixed(server, &row.uniji.adapter);
    row.uniji.account = row.uniji.account.map(|account| prefixed(server, &account));
    row
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn beta() -> BackendId {
        BackendId::from("beta")
    }

    #[test]
    fn a_name_is_split_only_by_a_relayed_servers_id() {
        let beta = beta();
        assert_eq!(prefixed(&beta, "claude"), "beta/claude");
        assert_eq!(
            split([(1, &beta)], "beta/claude"),
            Some((1, "claude".to_string()))
        );
        assert_eq!(split([(1, &beta)], "gamma/claude"), None);
        assert_eq!(split([(1, &beta)], "claude"), None);
        assert_eq!(split([(1, &beta)], "betamax/claude"), None);
    }

    #[test]
    fn a_row_names_its_servers_agent_and_leaves_an_unresolved_account() {
        let mut row = json!({"sessionId": "s",
            "_meta": {"sh.uniji/session": {"agent": "claude", "account": null}}});
        prefix_row(&beta(), &mut row);
        assert_eq!(row["_meta"]["sh.uniji/session"]["agent"], "beta/claude");
        assert_eq!(row["_meta"]["sh.uniji/session"]["account"], Value::Null);
    }

    #[test]
    fn a_typed_row_reads_as_the_hub_sends_it() {
        for account in [json!("a1"), Value::Null] {
            let mut sent = json!({"sessionId": "s", "title": "s", "cwd": null, "_meta": {
                "sh.uniji/session": {"agent": "claude", "createdAt": 1, "capabilities": {},
                    "promptCapabilities": {}, "lastError": null, "account": account}}});
            let row = serde_json::from_value::<SessionInfo>(sent.clone()).expect("a row");
            prefix_row(&beta(), &mut sent);
            let sent = serde_json::from_value::<SessionInfo>(sent).expect("a row");
            assert_eq!(relayed_row(&beta(), row), sent);
        }
    }

    #[test]
    fn an_account_names_its_server_in_its_id_and_its_agents() {
        let mut accounts = json!([{"accountId": "a1", "agents": ["claude"]}]);
        prefix_accounts(&beta(), &mut accounts);
        assert_eq!(
            accounts,
            json!([{"accountId": "beta/a1", "agents": ["beta/claude"]}])
        );
    }

    #[test]
    fn advertised_agents_name_their_server() {
        let mut agents = json!([{"name": "claude", "command": "c", "backend": "uniji-beta"}]);
        prefix_agents(&beta(), |_| "beta".to_string(), &mut agents);
        assert_eq!(agents[0]["name"], "beta/claude");
        assert_eq!(agents[0]["backend"], "beta");
    }

    #[test]
    fn a_relayed_daemons_agents_carry_both_prefixes_and_name_the_nested_server() {
        let mut agents = json!([
            {"name": "claude", "command": "c", "backend": "far"},
            {"name": "bld/build", "command": "b", "backend": "bld"},
        ]);
        prefix_agents(
            &beta(),
            |theirs| match theirs {
                Some("bld") => "beta/bld".to_string(),
                _ => "beta".to_string(),
            },
            &mut agents,
        );
        assert_eq!(
            (&agents[0]["name"], &agents[0]["backend"]),
            (&json!("beta/claude"), &json!("beta"))
        );
        assert_eq!(
            (&agents[1]["name"], &agents[1]["backend"]),
            (&json!("beta/bld/build"), &json!("beta/bld"))
        );
    }

    #[test]
    fn a_relayed_agent_is_shown_by_its_label_or_its_own_name() {
        let mut agents = json!([{"name": "example"}, {"name": "claude", "label": "Claude Code"}]);
        prefix_agents(&beta(), |_| "beta".to_string(), &mut agents);
        assert_eq!(agents[0]["label"], "example");
        assert_eq!(agents[1]["label"], "Claude Code");
    }
}
