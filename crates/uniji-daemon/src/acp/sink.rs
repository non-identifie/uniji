//! The daemon's transcript sink: one session's transcript, persisted and broadcast.

use std::sync::Arc;

use uniji_protocol::entry::{self, TranscriptEntry, v2};
use uniji_protocol::{entry::EntryId, event::Event, prompt::SessionNoticeNotification};
use uniji_server::sink::{SessionChange, TranscriptSink};

use super::driver::{publish_commands, publish_config, publish_usage};
use super::titles::adopt_agent_title;
use crate::session_file::{Transcript, append_entry, record_entry, update_entry};
use crate::state::SharedState;

/// The daemon's [`TranscriptSink`]: one session's transcript, persisted and
/// broadcast through the shared state.
pub(crate) struct DaemonSink<'a> {
    pub(crate) session_id: &'a str,
    pub(crate) transcript: &'a Arc<Transcript>,
    pub(crate) state: &'a Arc<SharedState>,
}

impl TranscriptSink for DaemonSink<'_> {
    fn session_id(&self) -> &str {
        self.session_id
    }

    async fn find_held<T: Send>(
        &self,
        pick: impl FnMut(&TranscriptEntry) -> Option<T> + Send,
    ) -> Option<T> {
        self.transcript.lock().await.iter().rev().find_map(pick)
    }

    async fn record(&self, body: impl FnOnce(EntryId) -> entry::EntryBody + Send) -> EntryId {
        let (state, session_id) = (self.state, self.session_id);
        record_entry(
            self.state,
            self.session_id,
            self.transcript,
            move |entry_id| {
                let mut body = body(entry_id);
                state.extensions.annotate(session_id, &mut body);
                body
            },
        )
        .await
    }

    async fn append(&self, entry_id: EntryId, chunk: serde_json::Value) {
        append_entry(
            self.state,
            self.session_id,
            self.transcript,
            entry_id,
            chunk,
        )
        .await;
    }

    async fn update(&self, entry_id: EntryId, mut body: entry::EntryBody) {
        self.state.extensions.annotate(self.session_id, &mut body);
        update_entry(self.state, self.session_id, self.transcript, entry_id, body).await;
    }

    async fn change_session(&self, change: SessionChange) {
        let (session_id, state) = (self.session_id, self.state);
        match change {
            SessionChange::Mode(mode_id) => {
                publish_config(session_id, state, |config| {
                    config.set_current_mode(&mode_id);
                })
                .await;
            }
            SessionChange::ConfigOptions(options) => {
                let values = options
                    .iter()
                    .filter_map(|option| serde_json::to_value(option).ok())
                    .collect::<Vec<_>>();
                publish_config(session_id, state, |config| {
                    let restated = config.restated(&values);
                    config.replace_from_acp(restated);
                })
                .await;
            }
            SessionChange::Usage { used, size, cost } => {
                publish_usage(session_id, state, used, size, cost).await;
            }
            SessionChange::Commands(update) => publish_commands(session_id, state, update).await,
            SessionChange::AgentTitle(title) => {
                adopt_agent_title(session_id, &title, state).await;
            }
            SessionChange::Notice(notice) => {
                state.publish(Event::SessionNotice(SessionNoticeNotification {
                    session_id: session_id.to_string(),
                    notice,
                }));
            }
            SessionChange::PlanRemoved(plan_id) => {
                state.publish(Event::PlanRemoved(entry::PlanRemovedNotification {
                    session_id: session_id.to_string(),
                    removed: v2::PlanRemoved::new(plan_id),
                }));
            }
        }
    }
}
