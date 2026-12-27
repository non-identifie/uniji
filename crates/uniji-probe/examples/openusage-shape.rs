//! The shape of what `OpenUsage`'s command reads as, per provider, as JSON for
//! `scripts/openusage-check.ts`: window ids and balance units, no values.

use std::collections::BTreeMap;

use serde_json::json;
use uniji_protocol::account::AccountReport;
use uniji_usage::{AccountSource, OpenUsage, openusage::BUNDLED_COMMAND};

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let program = std::env::args()
        .nth(1)
        .unwrap_or_else(|| BUNDLED_COMMAND.to_owned());
    let accounts = OpenUsage::new(program).read().await?;
    let mut shape: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for account in &accounts {
        let mut lines: Vec<String> = match &account.report {
            AccountReport::Available { windows, balances } => windows
                .iter()
                .map(|window| format!("window {}", window.id))
                .chain(balances.iter().map(|balance| {
                    let unit = serde_json::to_value(&balance.unit).unwrap_or_default();
                    format!("balance {}:{}", balance.id, unit.as_str().unwrap_or("?"))
                }))
                .collect(),
            AccountReport::Unavailable { .. } => vec!["unavailable".to_owned()],
            AccountReport::Error { .. } => vec!["error".to_owned()],
            _ => vec!["unknown".to_owned()],
        };
        let held = shape.entry(account.provider.clone()).or_default();
        held.append(&mut lines);
        held.sort();
        held.dedup();
    }
    println!("{}", json!({ "providers": shape }));
    Ok(())
}
