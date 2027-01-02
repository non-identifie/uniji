//! Push for the sessions of the servers the daemon relays, read off one watch link per server.
//! The protocol's push page, § "A hub".

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use uniji_client::hub::Attentions as _;
use uniji_client::merge::{BackendId, ListState, Merge};
use uniji_protocol::initialize::AgentCapabilitiesExt as _;
use uniji_protocol::session::{SessionId, SessionInfo, SessionMark, SessionState};

use super::{Observation, Said, Waiting, waits_on};
use crate::relayed_attention::RelayedAttention;
use crate::state::SharedState;

/// Opens the watch links once the daemon relays a server, and pushes for their sessions for the
/// daemon's life. A daemon that relays nothing opens none.
pub fn follow_relays(state: &Arc<SharedState>) {
    let Some(merge) = state.relays.watched(&state.product_version.to_string()) else {
        return;
    };
    tokio::spawn(follow(merge, Arc::clone(state)));
}

async fn follow(merge: Arc<Merge>, state: Arc<SharedState>) {
    let mut observed = Observed::default();
    let mut changes = merge.changes();
    let mut asked = state.relays.attention().changes();
    loop {
        tokio::select! {
            () = changes.changed() => {}
            Some(_) = asked.recv() => {}
            () = state.shutdown.wait() => return,
        }
        let core: HashSet<SessionId> = state.sessions.lock().await.keys().cloned().collect();
        observed.sync(
            &read(&merge, &core, state.relays.attention()),
            &core,
            &state,
        );
    }
}

/// A server whose list is live, and the rows the hub lists as its own.
struct Listed {
    backend: BackendId,
    pushes_itself: bool,
    rows: Vec<Row>,
}

/// A session's row as the hub's clients read it, with what the daemon alone knows of it.
#[derive(Clone, PartialEq)]
struct Row {
    info: SessionInfo,
    silenced: bool,
    /// Whether what it asks still stands is being read, so what it reads is no news yet.
    unsettled: bool,
}

/// The hub lists a live server before a down one, and leaves out a row whose id the core or an
/// earlier server holds, so its phone never hears of it.
fn read(merge: &Merge, core: &HashSet<SessionId>, attention: &RelayedAttention) -> Vec<Listed> {
    let mut claimed = HashSet::new();
    merge
        .backends()
        .into_iter()
        .filter_map(|backend| {
            let ListState::Loaded(rows) = merge.list_on(&backend) else {
                return None;
            };
            if rows.iter().any(|row| row.last_known) {
                return None;
            }
            let pushes_itself = merge
                .initialized(&backend)
                .is_some_and(|greeting| greeting.capabilities.push().is_some());
            let rows = rows
                .into_iter()
                .map(|row| row.info)
                .filter(|info| !core.contains(&info.id) && claimed.insert(info.id.clone()))
                .map(|info| asked_on(attention, &backend, info))
                .collect();
            Some(Listed {
                backend,
                pushes_itself,
                rows,
            })
        })
        .collect()
}

fn asked_on(attention: &RelayedAttention, server: &BackendId, mut info: SessionInfo) -> Row {
    attention.mark(server, &mut info);
    // Several servers' rows carry no prompt time, by which a reason said again is told again.
    let prompted_at = attention.prompted_at(server, &info.id);
    info.uniji.last_prompt_at = info.uniji.last_prompt_at.max(prompted_at);
    Row {
        silenced: attention.is_silenced(server, &info.id),
        unsettled: attention.is_unsettled(server, &info),
        info,
    }
}

/// The row each relayed session was last observed with, by server.
#[derive(Default)]
struct Observed(HashMap<BackendId, HashMap<SessionId, Row>>);

impl Observed {
    /// Forgets before it observes: a session another server or the core now holds keeps the
    /// tracker's entry its new owner feeds.
    fn sync(&mut self, listed: &[Listed], core: &HashSet<SessionId>, state: &SharedState) {
        let owned: HashSet<&SessionId> = listed
            .iter()
            .filter(|server| !server.pushes_itself)
            .flat_map(|server| server.rows.iter().map(|row| &row.info.id))
            .collect();
        for server in listed {
            let Some(seen) = self.0.get_mut(&server.backend) else {
                continue;
            };
            let kept: HashSet<&SessionId> = if server.pushes_itself {
                HashSet::new()
            } else {
                server.rows.iter().map(|row| &row.info.id).collect()
            };
            seen.retain(|id, _| {
                let keep = kept.contains(id);
                if !keep && !owned.contains(id) && !core.contains(id) {
                    state.push.forget(id.clone());
                }
                keep
            });
            if server.pushes_itself {
                self.0.remove(&server.backend);
            }
        }
        for server in listed.iter().filter(|server| !server.pushes_itself) {
            let baseline = !self.0.contains_key(&server.backend);
            let seen = self.0.entry(server.backend.clone()).or_default();
            for row in &server.rows {
                if row.unsettled || seen.get(&row.info.id) == Some(row) {
                    continue;
                }
                if baseline {
                    state.push.restored(row.info.id.clone(), waiting(&row.info));
                    state.push.observe(Observation {
                        notify: false,
                        ..relayed(row)
                    });
                } else {
                    state.push.observe(relayed(row));
                }
                seen.insert(row.info.id.clone(), row.clone());
            }
        }
    }
}

/// What a session already waits on when its server is first read, so a phone is not told it as
/// news.
fn waiting(row: &SessionInfo) -> Waiting {
    Waiting {
        needs_user: row.uniji.needs_user.clone(),
        asking: *row.status() == SessionState::RequiresAction,
    }
}

/// A relayed session pushes with the defaults, and is set aside as its server says.
fn relayed(row: &Row) -> Observation {
    let Row {
        info: row,
        silenced,
        ..
    } = row;
    Observation {
        session_id: row.id.clone(),
        status: row.status().clone(),
        upkeep: false,
        background_open: row.uniji.background.is_some_and(|live| live > 0),
        failed: row.uniji.last_error.is_some(),
        set_aside: row.uniji.mark == SessionMark::SetAside,
        notify: true,
        unattended: false,
        needs_user: row.uniji.needs_user.clone(),
        silenced: *silenced,
        last_prompt_at: row.uniji.last_prompt_at,
        oldest_ask: None,
        said: Said {
            title: row.title.clone(),
            headline: row.uniji.headline.clone(),
            last_error: row.uniji.last_error.clone(),
            ask: waits_on(row, None),
        },
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use uniji_protocol::push::PushEvent;

    use super::*;
    use crate::push::detail::Detail;

    fn sent(state: &str, needs_user: &str, attention: bool) -> serde_json::Value {
        let mut session = json!({
            "capabilities": {}, "promptCapabilities": {}, "agent": "stub", "createdAt": 0,
            "state": state, "lastError": null, "needsUser": needs_user,
        });
        if attention {
            session["attention"] = json!({});
        }
        let info = serde_json::from_value(json!({
            "sessionId": "s", "title": "t", "_meta": {"sh.uniji/session": session},
        }))
        .expect("a row");
        let row = Row {
            info,
            silenced: false,
            unsettled: false,
        };
        let detail = Detail::of(&PushEvent::NeedsUser, &relayed(&row));
        serde_json::from_slice(&detail.plaintext().expect("fits")).expect("JSON")
    }

    #[test]
    fn a_row_waiting_on_an_ask_sends_an_empty_one() {
        for (state, needs_user) in [
            ("requires_action", "Blocked"),
            ("idle", uniji_server::state::BACKGROUND_ASK),
        ] {
            let detail = sent(state, needs_user, false);
            assert_eq!(detail["ask"], json!({}), "{detail}");
            assert!(detail.get("takesPrompt").is_none(), "{detail}");
        }
        assert_eq!(sent("requires_action", "Look", true)["ask"], json!({}));
    }

    #[test]
    fn a_row_carrying_attention_takes_a_prompt() {
        let detail = sent("idle", "PR #57 is green", true);
        assert_eq!(detail["takesPrompt"], true);
        assert!(detail.get("ask").is_none(), "{detail}");
        assert_eq!(detail["body"], "PR #57 is green");
    }
}
