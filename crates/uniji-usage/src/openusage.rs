//! `OpenUsage`'s command-line reading as Uniji accounts.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use futures::future::BoxFuture;
use serde::Deserialize;
use serde_json::Value;
use tokio::process::Command;
use uniji_protocol::account::{
    Account, AccountReport, BalanceUnit, UsageBalance, UsageLevel, UsageWindow,
};

use crate::source::AccountSource;
use uniji_protocol::time::{millis, now_ms};

/// Where the `OpenUsage` app bundles its command on macOS.
pub const BUNDLED_COMMAND: &str = "/Applications/OpenUsage.app/Contents/Helpers/openusage";
/// 0.7.x prints v1, 0.8 and later v2, which only drops `errors`.
const SCHEMAS: [&str; 2] = ["openusage.limits.v1", "openusage.limits.v2"];
const ID_SUFFIX: &str = ":openusage";
/// 0.7.x's command refreshes a cold cache itself, which takes seconds.
const RUN_TIMEOUT: Duration = Duration::from_secs(60);
/// 0.8's "nothing fetched yet", which still prints an empty reading.
const NOTHING_FETCHED: i32 = 4;

#[derive(Deserialize)]
struct Limits {
    schema: String,
    providers: BTreeMap<String, Provider>,
    #[serde(default)]
    errors: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Provider {
    display_name: Option<String>,
    plan: Option<String>,
    #[serde(default, deserialize_with = "present")]
    fetched_at: Option<Value>,
    #[serde(default)]
    resources: BTreeMap<String, Resource>,
}

/// Keeps an explicit `null` as `Some(Value::Null)`, apart from an absent field.
fn present<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Resource {
    kind: String,
    unit: String,
    used: Option<f64>,
    available: Option<f64>,
    limit: Option<f64>,
    remaining: Option<f64>,
    resets_at: Option<String>,
    window_seconds: Option<f64>,
}

/// `now` stamps an account whose reading carries no readable `fetchedAt`.
fn accounts(body: &[u8], now: u64) -> Result<Vec<Account>> {
    let limits: Limits = serde_json::from_slice(body).context("an OpenUsage limits body")?;
    if !SCHEMAS.contains(&limits.schema.as_str()) {
        bail!(
            "OpenUsage answered schema {:?}, not one of {SCHEMAS:?}",
            limits.schema
        );
    }
    let mut accounts: BTreeMap<String, Account> = limits
        .providers
        .iter()
        .map(|(key, provider)| (key.clone(), account(key, provider, now)))
        .collect();
    for (key, message) in limits.errors.iter().filter_map(named_error) {
        let report = AccountReport::Error { message };
        accounts
            .entry(key.clone())
            .and_modify(|account| account.report = report.clone())
            .or_insert_with(|| Account {
                account_id: format!("{key}{ID_SUFFIX}"),
                provider: provider_of(&key).to_string(),
                provider_name: key.clone(),
                adapters: adapters_of(&key),
                login: None,
                plan: None,
                observed_at: now,
                report,
            });
    }
    Ok(accounts.into_values().collect())
}

/// Later `OpenUsage` builds key a provider by account, as `codex@1a2b3c4d`.
/// robinebers/openusage@cdea8a1
fn provider_of(key: &str) -> &str {
    key.split('@').next().unwrap_or(key)
}

/// `OpenUsage` names no adapter, so a provider covers the one spelled as it is.
fn adapters_of(key: &str) -> Vec<String> {
    vec![provider_of(key).to_string()]
}

fn named_error(entry: &Value) -> Option<(String, String)> {
    match entry {
        Value::String(text) => {
            let (key, message) = text.split_once(':')?;
            let key = key.trim();
            (!key.is_empty() && !key.contains(char::is_whitespace))
                .then(|| (key.to_string(), message.trim().to_string()))
        }
        Value::Object(fields) => {
            let key = fields.get("provider")?.as_str()?;
            let message = ["message", "error"]
                .iter()
                .find_map(|field| fields.get(*field).and_then(Value::as_str))
                .unwrap_or("OpenUsage could not read this provider");
            Some((key.to_string(), message.to_string()))
        }
        _ => None,
    }
}

fn account(key: &str, provider: &Provider, now: u64) -> Account {
    let mut windows = Vec::new();
    let mut balances = Vec::new();
    for (id, resource) in &provider.resources {
        match (resource.kind.as_str(), resource.unit.as_str()) {
            ("consumption", "percent") => windows.push(window(id, resource)),
            ("consumption" | "balance", unit) => {
                if let Some(balance) = balance(id, unit, resource) {
                    balances.push(balance);
                }
            }
            _ => {}
        }
    }
    mark_primary(&mut windows);
    let (provider_name, login) =
        split_display_name(provider.display_name.as_deref().unwrap_or(key));
    let observed_at = match &provider.fetched_at {
        None => Some(now),
        Some(fetched_at) => fetched_at.as_str().and_then(millis),
    };
    let (observed_at, report) = match observed_at {
        Some(at) => (at, AccountReport::Available { windows, balances }),
        None => (
            now,
            AccountReport::Error {
                message: format!(
                    "OpenUsage sent an unreadable fetchedAt {}",
                    provider.fetched_at.as_ref().unwrap_or(&Value::Null)
                ),
            },
        ),
    };
    Account {
        account_id: format!("{key}{ID_SUFFIX}"),
        provider: provider_of(key).to_string(),
        provider_name,
        adapters: adapters_of(key),
        login,
        plan: provider.plan.clone(),
        observed_at,
        report,
    }
}

/// 0.8 sends `<provider> · <account name>`; the separator is undocumented.
/// An account name of `<provider> Account` is a placeholder (`OpenRouter`'s), naming no one.
fn split_display_name(display_name: &str) -> (String, Option<String>) {
    let whole = || (display_name.to_string(), None);
    let Some((name, account)) = display_name.split_once(" · ") else {
        return whole();
    };
    let (name, account) = (name.trim(), account.trim());
    if name.is_empty() || account.is_empty() {
        return whole();
    }
    let placeholder = format!("{name} Account");
    let login = (account != placeholder).then(|| account.to_string());
    (name.to_string(), login)
}

fn window(id: &str, resource: &Resource) -> UsageWindow {
    UsageWindow {
        id: id.to_string(),
        label: label(id),
        short_label: None,
        primary: false,
        used_pct: resource.used,
        duration: resource
            .window_seconds
            .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
            .filter(|length| !length.is_zero())
            .and_then(|length| u64::try_from(length.as_millis()).ok()),
        resets_at: resource.resets_at.as_deref().and_then(millis),
        runs_out_at: None,
        level: UsageLevel::Unknown,
    }
}

fn balance(id: &str, unit: &str, resource: &Resource) -> Option<UsageBalance> {
    let unit = match serde_json::from_value(Value::String(unit.to_string())).ok()? {
        BalanceUnit::Other(_) => return None,
        unit => unit,
    };
    let (used, remaining) = if resource.kind == "balance" {
        (None, resource.available)
    } else {
        (resource.used, resource.remaining)
    };
    Some(UsageBalance {
        id: id.to_string(),
        label: label(id),
        unit,
        used,
        remaining,
        limit: resource.limit,
        resets_at: resource.resets_at.as_deref().and_then(millis),
        level: UsageLevel::Unknown,
    })
}

/// `OpenUsage` marks no window to show compactly, so the shortest ones are, and any at its
/// limit, since only a primary window makes an account full.
fn mark_primary(windows: &mut [UsageWindow]) {
    let length = |window: &UsageWindow| window.duration.unwrap_or(u64::MAX);
    let Some(shortest) = windows.iter().map(length).min() else {
        return;
    };
    for window in windows.iter_mut() {
        let full = window.used_pct.is_some_and(|used| used >= 100.0);
        window.primary = full || length(window) == shortest;
    }
}

/// `rateLimitResets` reads as "Rate limit resets".
fn label(id: &str) -> String {
    let mut label = String::with_capacity(id.len() + 4);
    for (at, c) in id.chars().enumerate() {
        if at == 0 {
            label.extend(c.to_uppercase());
        } else if c.is_ascii_uppercase() {
            label.push(' ');
            label.push(c.to_ascii_lowercase());
        } else if c == '_' || c == '-' {
            label.push(' ');
        } else {
            label.push(c);
        }
    }
    label
}

/// Runs `OpenUsage`'s command, which prints the app's last reading and exits.
#[derive(Debug)]
pub struct OpenUsage {
    program: PathBuf,
}

impl OpenUsage {
    /// A source that runs `program`, the `OpenUsage` command, on each read.
    pub fn new(program: impl Into<PathBuf>) -> Self {
        Self {
            program: program.into(),
        }
    }

    async fn run(&self) -> Result<Vec<u8>> {
        let program = self.program.display();
        let output = Command::new(&self.program)
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output()
            .await
            .with_context(|| format!("running {program}"))?;
        match output.status.code() {
            Some(0 | NOTHING_FETCHED) => Ok(output.stdout),
            _ => bail!(
                "{program} exited {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr).trim()
            ),
        }
    }
}

impl AccountSource for OpenUsage {
    fn read(&self) -> BoxFuture<'_, Result<Vec<Account>>> {
        Box::pin(async move {
            let body = tokio::time::timeout(RUN_TIMEOUT, self.run())
                .await
                .map_err(|_| anyhow!("OpenUsage did not answer within {RUN_TIMEOUT:?}"))??;
            accounts(&body, now_ms())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Shaped as an `OpenUsage` v1 reading, with invented plans, usage and times.
    const RECORDED: &[u8] = include_bytes!("../fixtures/openusage-limits.json");

    fn recorded() -> BTreeMap<String, Account> {
        accounts(RECORDED, 7)
            .expect("the recorded body maps")
            .into_iter()
            .map(|account| (account.account_id.clone(), account))
            .collect()
    }

    fn report(account: &Account) -> (&[UsageWindow], &[UsageBalance]) {
        match &account.report {
            AccountReport::Available { windows, balances } => (windows, balances),
            other => panic!("{} is {other:?}", account.account_id),
        }
    }

    #[test]
    fn each_provider_is_an_account_named_by_its_key() {
        let held = recorded();
        assert_eq!(
            held.keys().collect::<Vec<_>>(),
            [
                "claude:openusage",
                "codex:openusage",
                "cursor:openusage",
                "gemini:openusage",
                "openrouter:openusage",
            ]
        );
        let claude = &held["claude:openusage"];
        assert_eq!(claude.provider, "claude");
        assert_eq!(claude.provider_name, "Claude");
        assert_eq!(claude.plan.as_deref(), Some("Tier 3"));
        assert_eq!(claude.login, None);
        assert_eq!(Some(claude.observed_at), millis("2030-01-01T07:35:38.956Z"));
    }

    #[test]
    fn a_percent_window_carries_its_duration_and_the_shortest_is_primary() {
        let held = recorded();
        let (windows, _) = report(&held["codex:openusage"]);
        let read: Vec<_> = windows
            .iter()
            .map(|w| {
                (
                    w.id.as_str(),
                    w.label.as_str(),
                    w.primary,
                    w.used_pct,
                    w.duration,
                )
            })
            .collect();
        assert_eq!(
            read,
            [
                ("session", "Session", true, Some(12.0), Some(18_000_000)),
                ("weekly", "Weekly", false, Some(46.0), Some(604_800_000)),
            ]
        );
        assert!(
            windows
                .iter()
                .all(|w| w.level == UsageLevel::Unknown && w.runs_out_at.is_none())
        );
        assert_eq!(windows[0].resets_at, millis("2030-01-01T09:03:26.000Z"));
    }

    #[test]
    fn windows_tied_for_shortest_are_all_primary() {
        let held = recorded();
        let (windows, _) = report(&held["claude:openusage"]);
        let read: Vec<_> = windows.iter().map(|w| (w.id.as_str(), w.primary)).collect();
        assert_eq!(read, [("fable", true), ("weekly", true)]);
    }

    #[test]
    fn a_window_at_its_limit_is_primary_beside_the_shortest() {
        let percent = |used: f64, seconds: u32| {
            serde_json::json!({
                "kind": "consumption", "unit": "percent", "used": used, "windowSeconds": seconds,
            })
        };
        let body = serde_json::json!({
            "schema": "openusage.limits.v2",
            "providers": { "codex": { "resources": {
                "session": percent(29.0, 18_000),
                "weekly": percent(100.0, 604_800),
            }}},
        });
        let read = accounts(body.to_string().as_bytes(), 7).expect("maps");
        let (windows, _) = report(&read[0]);
        let marked: Vec<_> = windows.iter().map(|w| (w.id.as_str(), w.primary)).collect();
        assert_eq!(marked, [("session", true), ("weekly", true)]);
    }

    #[test]
    fn a_usd_consumption_is_a_balance_and_resets_are_dropped() {
        let held = recorded();
        let (windows, balances) = report(&held["openrouter:openusage"]);
        assert_eq!(windows, []);
        let read: Vec<_> = balances
            .iter()
            .map(|b| (b.id.as_str(), b.unit.clone(), b.used, b.limit))
            .collect();
        assert_eq!(
            read,
            [
                ("balance", BalanceUnit::Usd, None, None),
                ("credits", BalanceUnit::Usd, Some(8.16), Some(10.0)),
            ]
        );
        assert!(balances.iter().all(|b| b.remaining == Some(1.84)));

        let (_, balances) = report(&held["codex:openusage"]);
        assert_eq!(
            balances.iter().map(|b| b.id.as_str()).collect::<Vec<_>>(),
            ["creditValue", "credits"],
            "rateLimitResets counts resets, a unit the protocol does not carry"
        );
        let (_, claude) = report(&held["claude:openusage"]);
        assert_eq!(claude, []);
    }

    #[test]
    fn an_error_naming_a_provider_is_its_error_report() {
        let held = recorded();
        let gemini = &held["gemini:openusage"];
        assert_eq!(gemini.provider, "gemini");
        assert_eq!(gemini.observed_at, 7);
        assert_eq!(
            gemini.report,
            AccountReport::Error {
                message: "Session expired".into()
            }
        );

        let body = br#"{"schema": "openusage.limits.v1",
            "providers": {"codex@1a2b": {"displayName": "Codex", "resources": {}}},
            "errors": [{"provider": "codex@1a2b", "message": "timed out"}, "unparseable", 3]}"#;
        let read = accounts(body, 7).expect("maps");
        assert_eq!(read.len(), 1);
        assert_eq!(read[0].account_id, "codex@1a2b:openusage");
        assert_eq!(read[0].provider, "codex");
        assert_eq!(
            read[0].report,
            AccountReport::Error {
                message: "timed out".into()
            }
        );
    }

    /// Shaped as the v2 example in `OpenUsage`'s command-line documentation (robinebers/openusage v0.8.0).
    const V2: &[u8] = include_bytes!("../fixtures/openusage-limits-v2.json");

    #[test]
    fn a_v2_reading_is_one_account_per_login() {
        let read = accounts(V2, 7).expect("maps");
        assert_eq!(read.len(), 1);
        let codex = &read[0];
        assert_eq!(codex.account_id, "codex@1a2b3c4d:openusage");
        assert_eq!(codex.provider, "codex");
        assert_eq!(codex.provider_name, "ChatGPT");
        assert_eq!(codex.login.as_deref(), Some("Lab"));
        assert_eq!(codex.plan.as_deref(), Some("Tier 4"));
        assert_eq!(Some(codex.observed_at), millis("2030-01-02T22:56:30.000Z"));
        let (windows, balances) = report(codex);
        let windows: Vec<_> = windows
            .iter()
            .map(|w| (w.id.as_str(), w.primary, w.used_pct, w.duration))
            .collect();
        assert_eq!(windows, [("session", true, Some(23.0), Some(18_000_000))]);
        let balances: Vec<_> = balances
            .iter()
            .map(|b| (b.id.as_str(), b.unit.clone(), b.remaining))
            .collect();
        assert_eq!(balances, [("credits", BalanceUnit::Credits, Some(350.0))]);
    }

    fn names(display_name: &str) -> (String, Option<String>) {
        let body = serde_json::json!({
            "schema": "openusage.limits.v2",
            "providers": {"x@1": {"displayName": display_name, "resources": {}}},
        });
        let read = accounts(body.to_string().as_bytes(), 7).expect("maps");
        (read[0].provider_name.clone(), read[0].login.clone())
    }

    #[test]
    fn a_display_name_splits_into_provider_name_and_login_at_its_separator() {
        assert_eq!(
            names("Claude · someone@example.com"),
            ("Claude".into(), Some("someone@example.com".into()))
        );
        assert_eq!(names("Claude"), ("Claude".into(), None));
        assert_eq!(names(" · Work"), (" · Work".into(), None));
        assert_eq!(names("ChatGPT · "), ("ChatGPT · ".into(), None));
    }

    #[test]
    fn a_placeholder_account_name_is_no_login() {
        assert_eq!(
            names("OpenRouter · OpenRouter Account"),
            ("OpenRouter".into(), None)
        );
    }

    #[test]
    fn a_reading_without_providers_is_refused() {
        let error = accounts(br#"{"schema": "openusage.limits.v2"}"#, 0).expect_err("refused");
        assert!(format!("{error:#}").contains("providers"), "{error:#}");
    }

    #[test]
    fn an_unreadable_fetched_at_is_an_error_report_beside_readable_accounts() {
        for (fetched_at, shown) in [
            (serde_json::json!("yesterday"), r#""yesterday""#),
            (serde_json::json!(null), "null"),
            (serde_json::json!(1_700_000_000), "1700000000"),
            (serde_json::json!({"at": "now"}), r#"{"at":"now"}"#),
        ] {
            let body = serde_json::json!({
                "schema": "openusage.limits.v2",
                "providers": {
                    "codex@1": {"fetchedAt": fetched_at, "resources": {
                        "session": {"kind": "consumption", "unit": "percent", "used": 12}}},
                    "claude@2": {"resources": {}},
                },
            });
            let read = accounts(body.to_string().as_bytes(), 7).expect("maps");
            assert_eq!(read[0].account_id, "claude@2:openusage");
            assert_eq!(
                read[0].observed_at, 7,
                "an absent fetchedAt is the read's time"
            );
            assert!(matches!(read[0].report, AccountReport::Available { .. }));
            assert_eq!(read[1].account_id, "codex@1:openusage");
            assert_eq!(
                read[1].report,
                AccountReport::Error {
                    message: format!("OpenUsage sent an unreadable fetchedAt {shown}")
                }
            );
        }
    }

    #[test]
    fn another_schema_is_refused() {
        let error = accounts(br#"{"schema": "openusage.limits.v3", "providers": {}}"#, 0)
            .expect_err("refused");
        assert!(error.to_string().contains("v3"), "{error}");
    }

    fn command(dir: &tempfile::TempDir, script: &str) -> OpenUsage {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.path().join("openusage");
        std::fs::write(&path, format!("#!/bin/sh\n{script}\n")).expect("write");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        OpenUsage::new(path)
    }

    #[tokio::test]
    async fn the_source_reads_what_the_command_prints() {
        let dir = tempfile::tempdir().expect("dir");
        let fixture = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/fixtures/openusage-limits.json"
        );
        let read = command(&dir, &format!("cat '{fixture}'"))
            .read()
            .await
            .expect("answered");
        assert_eq!(read.len(), 5);
    }

    #[tokio::test]
    async fn nothing_fetched_yet_is_no_account() {
        let dir = tempfile::tempdir().expect("dir");
        let source = command(
            &dir,
            r#"echo '{"schema":"openusage.limits.v2","providers":{}}'; exit 4"#,
        );
        assert_eq!(source.read().await.expect("answered"), []);
    }

    #[tokio::test]
    async fn a_failing_command_is_no_answer_naming_its_reason() {
        let dir = tempfile::tempdir().expect("dir");
        let source = command(&dir, "echo 'Unknown provider: x' >&2; exit 2");
        let error = source.read().await.expect_err("no answer");
        assert!(
            format!("{error:#}").contains("Unknown provider"),
            "{error:#}"
        );
    }

    #[tokio::test]
    async fn a_missing_command_is_no_answer() {
        let dir = tempfile::tempdir().expect("dir");
        let source = OpenUsage::new(dir.path().join("absent"));
        assert!(source.read().await.is_err());
    }
}
