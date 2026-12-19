//! Paseo's usage reports as Uniji accounts.

use uniji_protocol::account::{
    Account, AccountReport, BalanceUnit, UnavailableReason, UsageBalance, UsageLevel, UsageWindow,
};

use crate::fold::millis;
use crate::wire;

pub(crate) fn account(entry: &wire::UsageReportEntry) -> Account {
    let (plan, report) = match &entry.report {
        wire::UsageReport::Available {
            plan_label,
            windows,
            balances,
        } => (
            plan_label.clone(),
            AccountReport::Available {
                windows: windows.iter().map(window).collect(),
                balances: balances.iter().map(balance).collect(),
            },
        ),
        wire::UsageReport::Unavailable { problem } => (
            None,
            AccountReport::Unavailable {
                reason: reason(&problem.kind),
            },
        ),
        wire::UsageReport::Error { error } => (
            None,
            AccountReport::Error {
                message: error.clone(),
            },
        ),
    };
    Account {
        account_id: entry.id.clone(),
        provider: entry.source_id.clone(),
        provider_name: entry.source_label.clone(),
        adapters: vec![entry.source_id.clone()],
        login: entry.account.label.clone(),
        plan,
        observed_at: millis(&entry.fetched_at),
        report,
    }
}

const FIVE_HOURS_MS: u64 = 5 * 3_600_000;
const WEEK_MS: u64 = 7 * 86_400_000;

/// Paseo's window carries no duration, so the length is read from the window ids
/// Claude and Codex use; any other id gets none, and no pace is drawn for it.
fn duration(id: &str) -> Option<u64> {
    let words: Vec<&str> = id.split(|c: char| !c.is_ascii_alphanumeric()).collect();
    if words.contains(&"weekly") {
        Some(WEEK_MS)
    } else if words.windows(2).any(|pair| pair == ["five", "hour"]) {
        Some(FIVE_HOURS_MS)
    } else {
        None
    }
}

fn window(window: &wire::UsageWindow) -> UsageWindow {
    UsageWindow {
        id: window.id.clone(),
        label: window.label.clone(),
        short_label: window.short_label.clone(),
        primary: window.summary.unwrap_or(false),
        used_pct: window
            .used_pct
            .or(window.remaining_pct.map(|remaining| 100.0 - remaining)),
        duration: duration(&window.id),
        resets_at: instant(window.resets_at.as_deref()),
        runs_out_at: instant(window.runs_out_at.as_deref()),
        level: level(window.tone.as_deref()),
    }
}

fn balance(balance: &wire::UsageBalance) -> UsageBalance {
    UsageBalance {
        id: balance.id.clone(),
        label: balance.label.clone(),
        unit: serde_json::from_value(balance.unit.clone().into())
            .unwrap_or_else(|_| BalanceUnit::Other(balance.unit.clone())),
        used: balance.used,
        remaining: balance.remaining,
        limit: balance.limit,
        resets_at: instant(balance.resets_at.as_deref()),
        level: level(balance.tone.as_deref()),
    }
}

fn level(tone: Option<&str>) -> UsageLevel {
    match tone {
        Some("ok") => UsageLevel::Normal,
        Some("warning") => UsageLevel::Warning,
        Some("danger") => UsageLevel::Critical,
        _ => UsageLevel::Unknown,
    }
}

fn reason(kind: &str) -> UnavailableReason {
    match kind {
        "expired" => UnavailableReason::Expired,
        "rejected" => UnavailableReason::Rejected,
        "no_quota" => UnavailableReason::NoQuota,
        other => UnavailableReason::Other(other.to_string()),
    }
}

fn instant(timestamp: Option<&str>) -> Option<u64> {
    timestamp.map(millis).filter(|at| *at > 0)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    fn entry(wire: Value) -> wire::UsageReportEntry {
        serde_json::from_value(wire).expect("a usage report entry")
    }

    fn claude(report: &Value) -> Value {
        json!({
            "id": "claude:3f1c2e7a",
            "account": {"label": "someone@example.com"},
            "fetchedAt": "2025-10-06T08:40:00.000Z",
            "sourceId": "claude",
            "sourceLabel": "Claude",
            "icon": "icon.svg",
            "report": report,
        })
    }

    #[test]
    fn an_available_report_maps_tones_and_lengths() {
        let mapped = account(&entry(claude(&json!({
            "status": "available",
            "planLabel": "Tier 3",
            "windows": [
                {"id": "five-hour", "label": "Session", "shortLabel": "5h", "summary": true,
                 "usedPct": 31, "resetsAt": "2025-10-06T10:00:00.000Z", "tone": "ok"},
                {"id": "weekly", "label": "Weekly", "remainingPct": 22,
                 "runsOutAt": "2025-10-08T16:00:00.000Z", "tone": "danger"},
                {"id": "weekly-fable", "label": "Weekly · Fable", "tone": "default"},
            ],
            "balances": [
                {"id": "extra", "label": "Extra usage", "unit": "usd", "used": 3.2,
                 "limit": 50, "tone": "warning"},
            ],
            "details": [{"id": "x", "label": "X", "value": "y"}],
        }))));

        assert_eq!(mapped.account_id, "claude:3f1c2e7a");
        assert_eq!(mapped.provider, "claude");
        assert_eq!(mapped.provider_name, "Claude");
        assert_eq!(mapped.login.as_deref(), Some("someone@example.com"));
        assert_eq!(mapped.plan.as_deref(), Some("Tier 3"));
        assert_eq!(mapped.observed_at, 1_759_740_000_000);
        let AccountReport::Available { windows, balances } = mapped.report else {
            panic!("available");
        };
        assert_eq!(
            windows
                .iter()
                .map(|w| (w.id.as_str(), w.primary, w.used_pct, w.level, w.duration))
                .collect::<Vec<_>>(),
            [
                (
                    "five-hour",
                    true,
                    Some(31.0),
                    UsageLevel::Normal,
                    Some(FIVE_HOURS_MS)
                ),
                (
                    "weekly",
                    false,
                    Some(78.0),
                    UsageLevel::Critical,
                    Some(WEEK_MS)
                ),
                (
                    "weekly-fable",
                    false,
                    None,
                    UsageLevel::Unknown,
                    Some(WEEK_MS)
                ),
            ]
        );
        assert_eq!(windows[0].resets_at, Some(1_759_744_800_000));
        assert_eq!(windows[1].runs_out_at, Some(1_759_939_200_000));
        assert_eq!(balances[0].unit, BalanceUnit::Usd);
        assert_eq!(balances[0].level, UsageLevel::Warning);
        assert_eq!(balances[0].remaining, None);
    }

    #[test]
    fn a_window_id_naming_a_known_length_carries_it() {
        let lengths: Vec<(&str, Option<u64>)> = [
            "five-hour",
            "five_hour",
            "weekly",
            "weekly_model_fable",
            "limit:base_model_inference:weekly",
            "daily",
            "monthly-credits",
        ]
        .into_iter()
        .map(|id| (id, duration(id)))
        .collect();
        assert_eq!(
            lengths,
            [
                ("five-hour", Some(FIVE_HOURS_MS)),
                ("five_hour", Some(FIVE_HOURS_MS)),
                ("weekly", Some(WEEK_MS)),
                ("weekly_model_fable", Some(WEEK_MS)),
                ("limit:base_model_inference:weekly", Some(WEEK_MS)),
                ("daily", None),
                ("monthly-credits", None),
            ]
        );
    }

    #[test]
    fn each_problem_kind_maps_to_its_reason() {
        let reasons: Vec<AccountReport> = ["expired", "rejected", "no_quota", "suspended"]
            .into_iter()
            .map(|kind| {
                account(&entry(claude(&json!({
                    "status": "unavailable",
                    "problem": {"kind": kind, "expiresAt": "2025-10-06T08:00:00.000Z",
                                "status": 401, "detail": "free plan"},
                }))))
                .report
            })
            .collect();
        assert_eq!(
            reasons,
            [
                UnavailableReason::Expired,
                UnavailableReason::Rejected,
                UnavailableReason::NoQuota,
                UnavailableReason::Other("suspended".into()),
            ]
            .map(|reason| AccountReport::Unavailable { reason })
        );

        let failed = account(&entry(claude(
            &json!({"status": "error", "error": "Usage fetch timed out"}),
        )));
        assert_eq!(
            failed.report,
            AccountReport::Error {
                message: "Usage fetch timed out".into()
            }
        );
    }
}
