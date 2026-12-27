//! What the daemon declares to its adapters and the AIR names it uses, as JSON
//! for `scripts/adapter-check.ts`.

use serde_json::{Value, json};
use uniji_server::air::{AirName, AirRole, CLAUDE, CODEX, ENVELOPE};

fn main() {
    let used = AirName::ALL.iter().map(|name| {
        let roles: Vec<&str> = name
            .roles()
            .iter()
            .map(|role| AirRole::as_str(*role))
            .collect();
        json!({"name": name.as_str(), "roles": roles, "adapters": name.adapters()})
    });
    let wrapped = ENVELOPE
        .iter()
        .map(|name| json!({"name": name, "roles": ["envelope"], "adapters": [CLAUDE, CODEX]}));
    println!(
        "{}",
        json!({
            "clientCapabilities": uniji_daemon::testing::client_capabilities(),
            "names": used.chain(wrapped).collect::<Vec<Value>>(),
        })
    );
}
