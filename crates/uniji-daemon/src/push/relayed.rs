//! Push for the sessions of the servers the daemon relays, read off one watch link per server.
//! The protocol's push page, § "A hub".

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use uniji_client::merge::{BackendId, ListState, Merge};
use uniji_protocol::initialize::{AgentCapabilitiesExt as _, Implementation};
use uniji_protocol::session::{SessionId, SessionInfo, SessionMark, SessionState};

use super::{Observation, Said, Waiting};
use crate::state::SharedState;

/// Opens the watch links once the daemon relays a server, and pushes for their sessions for the
/// daemon's life. A daemon that relays nothing opens none.
pub fn follow_relays(state: &Arc<SharedState>) {
    let Some(relays) = state.relays.get() else {
        return;
    };
    let client = Implementation::new("uniji-daemon", state.product_version.to_string());
    let merge = relays.watch(&client);
    tokio::spawn(follow(merge, Arc::clone(state)));
}

async fn follow(mut merge: Merge, state: Arc<SharedState>) {
    let mut observed = Observed::default();
    loop {
        tokio::select! {
            () = merge.changed() => {}
            () = state.shutdown.wait() => return,
        }
        let core: HashSet<SessionId> = state.sessions.lock().await.keys().cloned().collect();
        observed.sync(&read(&merge, &core), &core, &state);
    }
}

/// A server whose list is live, and the rows the hub lists as its own.
struct Listed {
    backend: BackendId,
    pushes_itself: bool,
    rows: Vec<SessionInfo>,
}

/// The hub lists a live server before a down one, and leaves out a row whose id the core or an
/// earlier server holds, so its phone never hears of it.
fn read(merge: &Merge, core: &HashSet<SessionId>) -> Vec<Listed> {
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
                .collect();
            Some(Listed {
                backend,
                pushes_itself,
                rows,
            })
        })
        .collect()
}

/// The row each relayed session was last observed with, by server.
#[derive(Default)]
struct Observed(HashMap<BackendId, HashMap<SessionId, SessionInfo>>);

impl Observed {
    /// Forgets before it observes: a session another server or the core now holds keeps the
    /// tracker's entry its new owner feeds.
    fn sync(&mut self, listed: &[Listed], core: &HashSet<SessionId>, state: &SharedState) {
        let owned: HashSet<&SessionId> = listed
            .iter()
            .filter(|server| !server.pushes_itself)
            .flat_map(|server| server.rows.iter().map(|row| &row.id))
            .collect();
        for server in listed {
            let Some(seen) = self.0.get_mut(&server.backend) else {
                continue;
            };
            let kept: HashSet<&SessionId> = if server.pushes_itself {
                HashSet::new()
            } else {
                server.rows.iter().map(|row| &row.id).collect()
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
                if seen.get(&row.id) == Some(row) {
                    continue;
                }
                if baseline {
                    state.push.restored(row.id.clone(), waiting(row));
                    state.push.observe(Observation {
                        notify: false,
                        ..relayed(row)
                    });
                } else {
                    state.push.observe(relayed(row));
                }
                seen.insert(row.id.clone(), row.clone());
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

/// A relayed session pushes with the defaults, and is parked as its server says.
fn relayed(row: &SessionInfo) -> Observation {
    Observation {
        session_id: row.id.clone(),
        status: row.status().clone(),
        upkeep: false,
        background_open: row.uniji.background.is_some_and(|live| live > 0),
        failed: row.uniji.last_error.is_some(),
        parked: row.uniji.mark == SessionMark::Parked,
        notify: true,
        unattended: false,
        needs_user: row.uniji.needs_user.clone(),
        last_prompt_at: row.uniji.last_prompt_at,
        said: Said {
            title: row.title.clone(),
            headline: row.uniji.headline.clone(),
            last_error: row.uniji.last_error.clone(),
            permission: None,
        },
    }
}
