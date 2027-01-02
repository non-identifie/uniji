//! Sessions another client archived or deleted, which Hermes only leaves out of its list.

use std::collections::{HashMap, HashSet};

use serde_json::Value;
use uniji_server::list_feed::{Listed, ReadOrder, Rows};

use super::{DashboardRows, Hub, LISTED, RouteAnswer, locked, row_path};
use crate::{bots, list, profiles};

impl DashboardRows {
    /// Whether `row`, were it still listed, would be among these: its profile was read, and it
    /// worked since the oldest row read when the profile has more than are read.
    fn reach(&self, row: &Value) -> bool {
        let profile = profiles::row_profile(row);
        if self
            .unread
            .iter()
            .any(|unread| unread.as_deref() == profile)
        {
            return false;
        }
        let worked: Vec<f64> = self
            .rows
            .values()
            .filter(|stored| profiles::row_profile(stored) == profile)
            .map(|stored| stored["last_active"].as_f64().unwrap_or_default())
            .collect();
        worked.len() < LISTED
            || row["last_active"]
                .as_f64()
                .is_none_or(|last| worked.iter().any(|oldest| *oldest < last))
    }
}

/// Why a session left Hermes' list for good.
enum Departure {
    Archived,
    Deleted,
}

impl Hub {
    /// The rows of `held` that `page`, a whole list, does not have. A bot's chat leaves with the
    /// roster, and a draft is not Hermes' to list yet.
    pub(super) fn left_out_of(
        &self,
        page: &[(String, Value)],
        held: &HashMap<String, Value>,
        stored: &DashboardRows,
    ) -> Vec<(String, Value)> {
        let listed: HashSet<&str> = page.iter().map(|(id, _)| id.as_str()).collect();
        let drafts = locked(&self.drafts);
        held.iter()
            .filter(|(id, row)| {
                !listed.contains(id.as_str())
                    && !bots::is_bot(row)
                    && !drafts.contains_key(*id)
                    && stored.reach(row)
            })
            .map(|(id, row)| (id.clone(), row.clone()))
            .collect()
    }

    /// Publishes each of `left` that Hermes archived or deleted, by another client's hand: it
    /// announces neither, and may leave out of its list a session it still has. The caller took
    /// them out of the list, so that one found there again came back meanwhile, and no other
    /// read of the list asks about it too.
    pub(super) async fn publish_departed(&self, order: ReadOrder, left: Vec<(String, Value)>) {
        for (id, row) in left {
            let departure = self.departure(&id, profiles::row_profile(&row)).await;
            if departure.is_some() && !self.list.lock().contains_key(&id) {
                self.release_held(&id).await;
            }
            let mut listed = self.list.lock();
            if listed.contains_key(&id) {
                continue;
            }
            match departure {
                Some(Departure::Archived) => send_archived(&mut listed, &row),
                Some(Departure::Deleted) => {
                    drop(listed);
                    self.forget_deleted(&id, true);
                }
                None => listed.put_read(order, &id, row),
            }
        }
    }

    /// Lets go of the runtime held of `id`, so that an unarchive clears its archive first.
    async fn release_held(&self, id: &str) {
        let held = self.sessions.lock().await.get(id).cloned();
        let gateway = self.link.lock().await.clone();
        if let (Some(live), Some(gateway)) = (held, gateway) {
            self.release(&gateway, id, &live).await;
        }
    }

    /// `None` for a session Hermes still has, or could not be asked about.
    async fn departure(&self, id: &str, profile: Option<&str>) -> Option<Departure> {
        let answered = self
            .signed_in(hyper::Method::GET, &row_path(id, profile), None)
            .await;
        match answered {
            Ok(RouteAnswer::Done(row)) => list::is_archived(&row).then_some(Departure::Archived),
            Ok(RouteAnswer::Failed(hyper::StatusCode::NOT_FOUND, _)) => Some(Departure::Deleted),
            Ok(_) => None,
            Err(error) => {
                tracing::warn!("asking Hermes why {id} left its list: {}", error.message);
                None
            }
        }
    }
}

pub(super) fn send_archived(listed: &mut Listed<'_, Rows<Value>>, row: &Value) {
    if let Some(mut session) = list::summary(row, None) {
        session.uniji.archived_at = Some(uniji_server::time::now_ms());
        session.archived = Some(true);
        listed.send_changed(session);
    }
}
