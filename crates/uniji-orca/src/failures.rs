//! A `status` item's `failure`, typed. The Orca backend page § Transcript

use serde_json::Value;
use uniji_protocol::entry::SessionFailure;

/// The category and actions of each kind of `AgentSessionFailureKind`; a kind not listed is
/// `unknown` and offers nothing. `agent-session-failure.ts`
fn read(kind: &str) -> (&'static str, &'static [&'static str]) {
    match kind {
        "notSignedIn" => ("access", &["login"]),
        "antigravityAuthUnreachable" | "accountSwitchInProgress" => ("access", &["retry"]),
        "historyInOtherAccount" => ("access", &[]),
        "usageLimitReached" => ("limit", &[]),
        "contextFull" | "historyTooLarge" => ("limit", &["new_session"]),
        "queueFull" => ("limit", &["retry"]),
        "providerUnavailable" | "providerResponseFailed" => ("service", &["retry"]),
        "providerRejected" | "providerSafetyStopped" | "permissionCheckUnavailable" => {
            ("service", &[])
        }
        "claudeEffortInvalid" | "emptyMessage" | "pluginInputRequired" => ("request", &[]),
        "providerStartFailed"
        | "startFailed"
        | "providerExited"
        | "restartFailed"
        | "notDelivered"
        | "writeFailed" => ("connection", &["retry"]),
        "savedConversationMissing" => ("unknown", &["new_session"]),
        _ if kind.starts_with("managedAccount") || kind.starts_with("claudeAccount") => {
            ("access", &[])
        }
        _ if ["model", "attachment", "command"]
            .iter()
            .any(|prefix| kind.starts_with(prefix)) =>
        {
            ("request", &[])
        }
        _ => ("unknown", &[]),
    }
}

pub(crate) fn typed(failure: &Value) -> SessionFailure {
    let kind = failure["kind"].as_str();
    let (category, actions) = read(kind.unwrap_or_default());
    let detail = &failure["detail"];
    SessionFailure {
        category: category.to_string(),
        reason: kind.map(ToString::to_string),
        details: (detail["audience"] == "person")
            .then(|| detail["text"].as_str().map(ToString::to_string))
            .flatten(),
        actions: actions.iter().map(ToString::to_string).collect(),
        resets_at: failure["usageLimit"]["resetsAt"].as_u64(),
    }
}
