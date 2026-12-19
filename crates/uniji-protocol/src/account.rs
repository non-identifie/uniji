//! The login an agent runs under, and its plan's usage. The protocol
//! specification's *Accounts* page states the rules.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::sequence::Seq;

/// One account's whole state. A later one with the same
/// `accountId` replaces it whole.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Account {
    /// Opaque, and stable for as long as the login stays the same.
    pub account_id: String,
    /// The id of the provider whose plan this is.
    pub provider: String,
    /// The provider's display name.
    pub provider_name: String,
    /// The agents whose sessions draw on this account, each spelled as a
    /// session row's `agent`. Empty when the server cannot say.
    #[serde(rename = "agents")]
    pub adapters: Vec<String>,
    /// Who the account is, as the provider names it, whole or masked. Can be a
    /// person's email address, so a server may leave it out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub login: Option<String>,
    /// The plan's display name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    /// Unix epoch milliseconds of the server's last read from its source.
    pub observed_at: u64,
    /// What the last read found.
    pub report: AccountReport,
}

/// What a read of an account found, keyed on `status`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "status", rename_all = "camelCase")]
#[non_exhaustive]
pub enum AccountReport {
    /// The account was read.
    Available {
        /// The shares of an allowance that reset; may be empty.
        windows: Vec<UsageWindow>,
        /// The quantities; may be empty.
        balances: Vec<UsageBalance>,
    },
    /// A login that still exists but cannot be read.
    Unavailable {
        /// Why it cannot be read.
        reason: UnavailableReason,
    },
    /// The read itself failed.
    Error {
        /// What failed, for a developer.
        message: String,
    },
    /// A status this build does not know. Decoded, never sent.
    #[serde(other)]
    #[schemars(skip)]
    Unknown,
}

/// Why an account that exists cannot be read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum UnavailableReason {
    /// The login needs renewing.
    Expired,
    /// The source refused the credentials.
    Rejected,
    /// The account has no plan limits to report.
    NoQuota,
    /// A reason this build does not know.
    #[serde(untagged)]
    Other(String),
}

/// A share of an allowance that resets.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct UsageWindow {
    /// Stable within the account.
    pub id: String,
    /// The window's name.
    pub label: String,
    /// A few characters for a compact surface. Empty means *show the value
    /// alone*.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub short_label: Option<String>,
    /// Whether this is one of the account's main limits.
    pub primary: bool,
    /// How much of the allowance is used, from 0 to 100.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_pct: Option<f64>,
    /// The window's length, in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration: Option<u64>,
    /// When the window refills, in Unix epoch milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<u64>,
    /// When the source forecasts the allowance running out at the current
    /// rate, in Unix epoch milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runs_out_at: Option<u64>,
    /// The source's reading of how tight the window is.
    pub level: UsageLevel,
}

/// A quantity rather than a share.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct UsageBalance {
    /// Stable within the account.
    pub id: String,
    /// The balance's name.
    pub label: String,
    /// What the amounts count.
    pub unit: BalanceUnit,
    /// The amount used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used: Option<f64>,
    /// The amount left.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remaining: Option<f64>,
    /// The amount allowed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<f64>,
    /// When the balance refills, in Unix epoch milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<u64>,
    /// The source's reading of how tight the balance is.
    pub level: UsageLevel,
}

/// The source's reading; thresholds differ per provider, so it is never derived
/// from `used_pct`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum UsageLevel {
    /// Nothing to warn of.
    Normal,
    /// Getting tight.
    Warning,
    /// About to run out, or out.
    Critical,
    /// The source cannot say, or a level this build does not know.
    #[serde(other)]
    Unknown,
}

/// What a balance's amounts count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum BalanceUnit {
    /// US dollars.
    Usd,
    /// The provider's credits.
    Credits,
    /// Requests.
    Requests,
    /// Tokens.
    Tokens,
    /// A unit this build does not know.
    #[serde(untagged)]
    Other(String),
}

/// `_sh.uniji/account/list`: every account the server knows.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AccountListResponse {
    /// The accounts, whole; empty when the server knows none.
    pub accounts: Vec<Account>,
    /// The place on the `accounts` topic the list reflects.
    pub seq: Seq,
}

/// `_sh.uniji/account/changed`: an account, as it now stands.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AccountChangedNotification {
    /// The account's whole current state.
    pub account: Account,
}

/// A login that is gone, unlike an `unavailable` report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AccountRemovedNotification {
    /// The account that is gone.
    pub account_id: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn round_trips<T>(wire: &Value) -> T
    where
        T: serde::de::DeserializeOwned + Serialize,
    {
        let decoded: T = serde_json::from_value(wire.clone()).expect("decodes");
        let encoded = serde_json::to_value(&decoded).expect("encodes");
        assert_eq!(&encoded, wire);
        decoded
    }

    #[test]
    fn values_a_newer_source_adds_decode_rather_than_fail() {
        let report: AccountReport =
            serde_json::from_value(json!({"status": "throttled"})).expect("an unknown status");
        assert_eq!(report, AccountReport::Unknown);

        let report: AccountReport =
            round_trips(&json!({"status": "unavailable", "reason": "suspended"}));
        assert_eq!(
            report,
            AccountReport::Unavailable {
                reason: UnavailableReason::Other("suspended".to_string())
            }
        );

        let level: UsageLevel = serde_json::from_value(json!("severe")).expect("an unknown level");
        assert_eq!(level, UsageLevel::Unknown);

        let unit: BalanceUnit = round_trips(&json!("minutes"));
        assert_eq!(unit, BalanceUnit::Other("minutes".to_string()));
    }

    #[test]
    fn an_available_report_round_trips() {
        let wire = json!({
            "accountId": "acct_1",
            "provider": "example",
            "providerName": "Example",
            "agents": ["example-agent"],
            "login": "someone@example.com",
            "plan": "Pro",
            "observedAt": 1_759_740_000_000_u64,
            "report": {
                "status": "available",
                "windows": [
                    { "id": "weekly", "label": "Weekly", "shortLabel": "wk", "primary": true,
                      "usedPct": 78.0, "duration": 604_800_000, "resetsAt": 1_760_054_400_000_u64,
                      "runsOutAt": 1_759_990_000_000_u64, "level": "warning" }
                ],
                "balances": [
                    { "id": "extra_usage", "label": "Extra usage", "unit": "usd",
                      "used": 3.2, "remaining": 46.8, "limit": 50.0, "level": "normal" }
                ]
            }
        });
        let account: Account = round_trips(&wire);
        assert_eq!(account.provider_name, "Example");
        assert_eq!(account.adapters, ["example-agent"]);
        let AccountReport::Available { windows, balances } = account.report else {
            panic!("an available report");
        };
        assert_eq!(windows[0].level, UsageLevel::Warning);
        assert_eq!(balances[0].unit, BalanceUnit::Usd);
    }

    #[test]
    fn a_report_naming_source_does_not_decode() {
        let wire = json!({
            "accountId": "acct_1", "provider": "example", "source": "Example", "agents": [],
            "observedAt": 1, "report": {"status": "error", "message": "x"}
        });
        assert!(serde_json::from_value::<Account>(wire).is_err());
    }

    #[test]
    fn each_unavailable_reason_round_trips() {
        for (wire, reason) in [
            ("expired", UnavailableReason::Expired),
            ("rejected", UnavailableReason::Rejected),
            ("noQuota", UnavailableReason::NoQuota),
        ] {
            let report: AccountReport =
                round_trips(&json!({"status": "unavailable", "reason": wire}));
            assert_eq!(report, AccountReport::Unavailable { reason });
        }
    }

    #[test]
    fn an_error_report_round_trips() {
        let report: AccountReport =
            round_trips(&json!({"status": "error", "message": "timed out"}));
        assert_eq!(
            report,
            AccountReport::Error {
                message: "timed out".to_string()
            }
        );
    }

    #[test]
    fn unknown_members_are_left_out() {
        let window = json!({
            "id": "5h", "label": "Session", "primary": false, "level": "unknown"
        });
        let decoded: UsageWindow = round_trips(&window);
        assert_eq!(decoded.duration, None);
        round_trips::<UsageBalance>(&json!({
            "id": "extra", "label": "Extra", "unit": "usd", "level": "normal"
        }));
        let account: Account = round_trips(&json!({
            "accountId": "acct_1", "provider": "example", "providerName": "Example", "agents": [],
            "observedAt": 1, "report": {"status": "error", "message": "x"}
        }));
        assert_eq!((account.login, account.plan), (None, None));
    }
}
