//! How full a chat's context window is, from the facts Orca states beside its transcript.
//! The Orca backend page § Usage

use std::collections::HashMap;

use serde_json::Value;

/// The newest `used` and `window` facts of the journal and the options, and the live reading
/// over them. Each is an `AgentSessionContextUsage` part, stamped `capturedAt`.
#[derive(Debug, Default)]
pub(crate) struct Facts {
    used: Option<Value>,
    window: Option<Value>,
    live: Option<Value>,
    /// What each turn row since the clear stated, by its item, which a cut rebuilds from.
    rows: HashMap<String, (u64, Value)>,
    /// Whether a cut took facts away, so that no reading left means none stands.
    cut: bool,
    /// The journal sequence of the newest context clear, which earlier facts do not survive.
    floor: u64,
}

impl Facts {
    /// Drops the facts from before a context clear at `sequence`.
    pub(crate) fn clear(&mut self, sequence: u64) {
        if sequence > self.floor {
            *self = Self {
                floor: sequence,
                ..Self::default()
            };
        }
    }

    /// Goes back to what the rows a rewind kept stated, keeping the floor.
    pub(crate) fn cut(&mut self, removed: &[&str]) {
        let mut rows = std::mem::take(&mut self.rows);
        rows.retain(|item_id, _| !removed.contains(&item_id.as_str()));
        *self = Self {
            floor: self.floor,
            cut: true,
            ..Self::default()
        };
        let mut kept: Vec<&(u64, Value)> = rows.values().collect();
        kept.sort_by_key(|(sequence, _)| *sequence);
        for (_, usage) in kept {
            self.merge(usage);
        }
        self.rows = rows;
    }

    /// Whether facts were cut since this was last asked.
    pub(crate) fn take_cut(&mut self) -> bool {
        std::mem::take(&mut self.cut)
    }

    pub(crate) fn is_since_clear(&self, sequence: u64) -> bool {
        sequence > self.floor
    }

    /// The facts of the turn row `item_id` at `sequence`.
    pub(crate) fn merge_row(&mut self, item_id: &str, sequence: u64, usage: &Value) {
        if sequence > self.floor && usage.is_object() {
            self.merge(usage);
            let row = (sequence, usage.clone());
            self.rows.insert(item_id.to_string(), row);
        }
    }

    /// `agentSession.options`' whole-journal answer, unless it predates a clear read here.
    pub(crate) fn merge_answer(&mut self, usage: &Value, floor: u64) {
        self.clear(floor);
        if floor >= self.floor {
            self.merge(usage);
        }
    }

    fn merge(&mut self, usage: &Value) {
        for (held, part) in [(&mut self.used, "used"), (&mut self.window, "window")] {
            let stated = &usage[part];
            if stated.is_object() && held.as_ref().is_none_or(|held| !newer(held, stated)) {
                *held = Some(stated.clone());
            }
        }
    }

    /// A frame's `contextUsage`, which `null` clears.
    pub(crate) fn set_live(&mut self, usage: &Value) {
        self.live = usage.is_object().then(|| usage.clone());
    }

    /// Tokens used, the window's size and when that was measured; `None` while unknown.
    pub(crate) fn reading(&self) -> Option<(u64, u64, u64)> {
        let over = |held: &Option<Value>, part: &str| {
            let live = self.live.as_ref().map(|live| &live[part]);
            match (held, live.filter(|live| live.is_object())) {
                (Some(held), Some(live)) if newer(held, live) => Some(held.clone()),
                (held, live) => live.cloned().or_else(|| held.clone()),
            }
        };
        let used = over(&self.used, "used")?;
        let window = over(&self.window, "window").and_then(|window| window["tokens"].as_u64());
        let (tokens, size) = match used["kind"].as_str()? {
            "report" => (used["usedTokens"].as_u64()?, used["windowTokens"].as_u64()?),
            "estimate" => (input_tokens(&used["usage"]), window?),
            "percentage" => (share(window?, used["percentage"].as_f64()?), window?),
            _ => return None,
        };
        Some((
            tokens,
            size,
            used["capturedAt"].as_u64().unwrap_or_default(),
        ))
    }
}

fn newer(held: &Value, than: &Value) -> bool {
    held["capturedAt"].as_u64() > than["capturedAt"].as_u64()
}

/// What Orca counts as in the window: a response's input, cached or not.
fn input_tokens(usage: &Value) -> u64 {
    [
        "inputTokens",
        "cacheCreationInputTokens",
        "cacheReadInputTokens",
    ]
    .iter()
    .filter_map(|count| usage[count].as_u64())
    .sum()
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss,
    reason = "a share of a token window, which fits f64 and u64"
)]
fn share(window: u64, percentage: f64) -> u64 {
    (window as f64 * percentage.max(0.0) / 100.0).round() as u64
}
