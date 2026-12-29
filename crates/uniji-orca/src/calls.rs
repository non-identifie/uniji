//! What the fold holds of tool calls across items: the `diff` items folded into the call they
//! repeat, and the one plan each plan call revises.

use std::collections::{BTreeMap, HashMap};

use uniji_protocol::entry::{EntryBody, EntryId, v2};
use uniji_server::fold::amend_held_call;
use uniji_server::sink::TranscriptSink as _;
use uniji_server::transcript::Sink;

use crate::follow::{Fold, put};
use crate::tools::{Call, Plan};

#[derive(Debug, Default)]
pub(crate) struct Calls {
    held: HashMap<String, Held>,
    companions: HashMap<String, BTreeMap<String, v2::ToolCallContent>>,
    plans: HashMap<String, HeldPlan>,
}

#[derive(Debug)]
struct Held {
    item_id: String,
    takes_companions: bool,
}

#[derive(Debug, Default)]
struct HeldPlan {
    entry: Option<EntryId>,
    /// Keyed by journal position, so the last written list shows whatever order items fold in.
    states: BTreeMap<(u64, u64), (String, Vec<v2::PlanEntry>)>,
}

impl HeldPlan {
    fn latest(&self, plan_id: &str) -> Option<EntryBody> {
        let (_, entries) = self.states.values().next_back()?;
        Some(EntryBody::PlanUpdate(v2::PlanUpdate::new(
            v2::PlanUpdateContent::Items(v2::PlanItems::new(plan_id.to_string(), entries.clone())),
        )))
    }
}

pub(crate) async fn fold_call(sink: &Sink<'_, Fold>, item_id: &str, call: Call) {
    let takes_companions = !call.own_diff && !call.failed;
    let mut update = call.update;
    {
        let mut transcript = sink.transcript.lock().await;
        let calls = &mut transcript.own.calls;
        let held = Held {
            item_id: item_id.to_string(),
            takes_companions,
        };
        calls.held.insert(call.id.clone(), held);
        if takes_companions && let Some(diffs) = calls.companions.get(&call.id) {
            update = with_companions(update, diffs.values().cloned().collect());
        }
    }
    let bodies = call
        .terminal
        .map(EntryBody::TerminalUpdate)
        .into_iter()
        .chain([EntryBody::ToolCallUpdate(update)])
        .collect();
    put(sink, item_id, bodies).await;
}

/// A `diff` item: folded into the call it repeats when that call is held, else its own edit.
pub(crate) async fn fold_diff(
    sink: &Sink<'_, Fold>,
    item_id: &str,
    owner: Option<String>,
    mut edit: v2::ToolCallUpdate,
) {
    let owner = {
        let mut transcript = sink.transcript.lock().await;
        let drawn_alone = transcript.own.holds(item_id);
        let calls = &mut transcript.own.calls;
        // Codex revises a call into its diff, and a patch never changes an entry's call id.
        if let Some(call_id) = calls.revised_into_diff(item_id) {
            edit.tool_call_id = call_id.into();
        }
        owner.filter(|owner| !drawn_alone && calls.held.contains_key(owner))
    };
    let Some(owner) = owner else {
        put(sink, item_id, vec![EntryBody::ToolCallUpdate(edit)]).await;
        return;
    };
    let Some(diff) = edit
        .content
        .take()
        .and_then(|diffs| diffs.into_iter().next())
    else {
        return;
    };
    sink.transcript
        .lock()
        .await
        .own
        .calls
        .companions
        .entry(owner.clone())
        .or_default()
        .insert(item_id.to_string(), diff);
    show_companions(sink, &owner).await;
}

pub(crate) async fn fold_plan(
    sink: &Sink<'_, Fold>,
    item_id: &str,
    position: (u64, u64),
    plan: Plan,
) {
    let (held, body) = {
        let mut transcript = sink.transcript.lock().await;
        let plans = &mut transcript.own.calls.plans;
        let held = plans.entry(plan.plan_id.clone()).or_default();
        held.states
            .insert(position, (item_id.to_string(), plan.entries));
        (held.entry, held.latest(&plan.plan_id))
    };
    let Some(body) = body else {
        return;
    };
    if let Some(entry_id) = held {
        sink.update(entry_id, body).await;
        return;
    }
    let entry_id = sink.record(move |_| body).await;
    let mut transcript = sink.transcript.lock().await;
    if let Some(held) = transcript.own.calls.plans.get_mut(&plan.plan_id) {
        held.entry = Some(entry_id);
    }
}

/// Forgets what `item_id` gave calls and plans, and says whether an entry left with it.
pub(crate) async fn forget(sink: &Sink<'_, Fold>, item_id: &str) -> bool {
    let (owners, plans) = {
        let mut transcript = sink.transcript.lock().await;
        let calls = &mut transcript.own.calls;
        calls.held.retain(|_, held| held.item_id != item_id);
        let owners: Vec<String> = calls
            .companions
            .iter_mut()
            .filter_map(|(owner, diffs)| diffs.remove(item_id).map(|_| owner.clone()))
            .collect();
        let mut plans = Vec::new();
        calls.plans.retain(|plan_id, held| {
            let listed = held.states.len();
            held.states.retain(|_, (item, _)| item != item_id);
            if held.states.len() == listed {
                return true;
            }
            let body = held.latest(plan_id);
            let kept = body.is_some();
            if let Some(entry_id) = held.entry {
                plans.push((entry_id, body));
            }
            kept
        });
        (owners, plans)
    };
    for owner in owners {
        show_companions(sink, &owner).await;
    }
    let mut gone = false;
    for (entry_id, body) in plans {
        match body {
            Some(body) => sink.update(entry_id, body).await,
            None => gone |= sink.transcript.lock().await.remove(entry_id),
        }
    }
    gone
}

impl Calls {
    /// The call `item_id` held before its diff, still held so a later revision finds it again.
    fn revised_into_diff(&mut self, item_id: &str) -> Option<String> {
        let (call_id, held) = self
            .held
            .iter_mut()
            .find(|(_, held)| held.item_id == item_id)?;
        held.takes_companions = false;
        Some(call_id.clone())
    }
}

async fn show_companions(sink: &Sink<'_, Fold>, owner: &str) {
    let diffs: Vec<v2::ToolCallContent> = {
        let transcript = sink.transcript.lock().await;
        let calls = &transcript.own.calls;
        if !calls
            .held
            .get(owner)
            .is_some_and(|held| held.takes_companions)
        {
            return;
        }
        calls
            .companions
            .get(owner)
            .map(|diffs| diffs.values().cloned().collect())
            .unwrap_or_default()
    };
    amend_held_call(sink, owner, |held| with_companions(held, diffs)).await;
}

/// `held` with `diffs` in place of the diffs it showed.
fn with_companions(
    held: v2::ToolCallUpdate,
    diffs: Vec<v2::ToolCallContent>,
) -> v2::ToolCallUpdate {
    let mut content = held.content.clone().take().unwrap_or_default();
    content.retain(|item| !matches!(item, v2::ToolCallContent::Diff(_)));
    content.extend(diffs);
    held.content(content)
}
