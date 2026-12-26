//! A session's context reading and its cost.

use ahp_types::common::JsonObject;
use ahp_types::state::UsageInfo;
use uniji_protocol::session::SessionCost;

/// VS Code's key for a session's context window, which other hosts write too.
const USAGE_INFO: &str = "copilot.usageInfo";

/// The tokens in context and the window's size, from a session's `_meta`.
pub(crate) fn context(meta: Option<&JsonObject>) -> Option<(u64, u64)> {
    let info = meta?.get(USAGE_INFO)?;
    Some((
        info["currentTokens"].as_u64()?,
        info["tokenLimit"].as_u64()?,
    ))
}

/// The session's cost so far, which a host may carry in a `chat/usage` report's `_meta`.
pub(crate) fn cost(usage: &UsageInfo) -> Option<SessionCost> {
    let cost = usage.meta.as_ref()?.get("cost")?;
    Some(SessionCost {
        amount: cost["amount"].as_f64()?,
        currency: cost["currency"].as_str()?.to_string(),
    })
}
